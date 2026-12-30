//! `tickbrew guard`: keeps one `tickbrew serve` running (`docs/gateway-recovery.md` § The guard).
//!
//! What to do is decided by [`Decision`], which reads no clock and does no I/O. [`supervise`] carries it out,
//! attending at once the end of the server, a health question in course, the timers and the stop signals, so
//! none waits for another.

use std::{
    collections::VecDeque,
    ffi::OsString,
    future::Future,
    io::Write,
    os::unix::{
        ffi::OsStrExt,
        net::SocketAddr,
        process::{CommandExt, ExitStatusExt},
    },
    path::{Path, PathBuf},
    pin::Pin,
    process::{Child, Command, ExitStatus, Stdio},
    time::{Duration, Instant},
};

use anyhow::anyhow;
use rustix::{
    io::Errno,
    process::{Pid, Signal, WaitId, WaitIdOptions, WaitOptions, kill_process, waitid, waitpid},
};
use tickbrew::{
    engine_supervisor::{DEFAULT_POLICY, counts_within, wait_after_end},
    health::{
        DEFAULT_HEALTH_SOCKET_NAME, HEALTH_QUERY_TIMEOUT, HealthState, QueryOutcome,
        check_existing_socket_type, default_runtime_dir, lock_file, lock_path_for, query,
        split_option,
    },
    process::{Delivery, ForeignProcess},
};

use crate::serve::{
    ShutdownSignals, classify_permanent_or_io, classify_transient_or_permanent_io, private_dir,
    program_path,
};

const USAGE: &str =
    "usage: tickbrew guard [--runtime-dir <dir>] [--health-socket <path>] [-- <arguments of serve>]

Keep one `tickbrew serve` running: start it again after 1, 5 and 30 s and then every 60 s. A server that already
answers is watched and not duplicated. One that does not answer is told at 30 s; at 60 s it is killed and
started again when its engine goes on without it, and otherwise it is not killed. As the first process of a
container it collects the ended processes that it did not start.

options:
  --runtime-dir <dir>     runtime directory, passed to serve (default $XDG_RUNTIME_DIR/tickbrew or
                          /tmp/tickbrew-<uid>)
  --health-socket <path>  health socket, passed to serve (default <runtime-dir>/health.sock)
  -h, --help              show this help

The arguments after `--` go to serve (see `tickbrew serve --help`), except the two options above.

exit codes:
  0 asked to stop, or the server ended with 0
  1 another guard watches the health socket, the server did not end in time and is left running, or a stop may
    have left an engine (`tickbrew engine-stop` ends it)
  2 the server, or the guard, cannot work until a person changes something";

/// The options of `serve` whose value is the next argument, which is therefore not an option.
const SERVE_VALUE_OPTIONS: [&str; 7] = [
    "--listen",
    "--static-dir",
    "--config",
    "--engine-arg",
    "--state-dir",
    "--engine-log",
    "--engine-socket",
];

#[derive(Debug, Clone, Copy)]
struct Timings {
    /// The waits before a start and the window in which ends count, as the engine's.
    waits: &'static [Duration],
    window: Duration,
    /// How often the health is asked after a start of its own until the first `ready` line of that server.
    ask_first: Duration,
    /// How often the health is asked, from the start of a question, and the limit of the whole question.
    ask_every: Duration,
    ask_limit: Duration,
    /// How long without an answer before it is told.
    silence: Duration,
    /// How much silence, counted by questions that ran into their limit, ends a server whose engine outlives it.
    kill: Duration,
    /// How long a server asked to stop is waited for.
    stop_limit: Duration,
}

/// The only timings of the program; tests use shorter ones.
const TIMINGS: Timings = Timings {
    waits: DEFAULT_POLICY.waits,
    window: DEFAULT_POLICY.window,
    ask_first: Duration::from_millis(500),
    ask_every: Duration::from_secs(5),
    ask_limit: HEALTH_QUERY_TIMEOUT,
    silence: Duration::from_secs(30),
    kill: Duration::from_secs(60),
    stop_limit: Duration::from_secs(30),
};

/// How the server ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum End {
    Status(i32),
    Signal(i32),
}

impl From<ExitStatus> for End {
    fn from(status: ExitStatus) -> Self {
        match status.code() {
            Some(code) => Self::Status(code),
            None => Self::Signal(status.signal().unwrap_or_default()),
        }
    }
}

/// What a health question said of who listens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Answer {
    /// Refused or no socket: nobody listens.
    Nobody,
    /// The question ran into its time limit: a connection taken and not answered, or a full queue.
    Unanswered,
    /// Somebody listens, or may, and no health line came for another reason.
    Silent,
    Health {
        state: HealthState,
        pid: u32,
        outlives: bool,
    },
}

impl From<QueryOutcome> for Answer {
    fn from(outcome: QueryOutcome) -> Self {
        match outcome {
            QueryOutcome::NoListener => Self::Nobody,
            QueryOutcome::Valid(line) => Self::Health {
                state: line.state,
                pid: line.pid,
                outlives: line.engine_outlives,
            },
            QueryOutcome::Timeout => Self::Unanswered,
            QueryOutcome::InvalidResponse(_) | QueryOutcome::ConnectError(_) => Self::Silent,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Event {
    Started(u32),
    NotStarted(String),
    Ended(End),
    Answer(Answer),
    /// The number of the process this guard holds a handle of, if any.
    Held(Option<u32>),
    /// What became of [`Action::Kill`].
    Killed(Delivery),
    /// [`Decision::deadline`] was reached.
    Tick,
    /// SIGTERM or SIGINT.
    Stop,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Action {
    /// Ask who listens on the health socket, dropping any earlier question.
    Ask,
    /// The question in course no longer says anything.
    Forget,
    /// Start the server, and report [`Event::Started`] or [`Event::NotStarted`].
    Start,
    /// SIGTERM to the server that was started.
    Terminate,
    /// SIGKILL to the server, and report [`Event::Killed`].
    Kill(Target),
    Tell(String),
    Exit(i32),
}

/// How the server that is killed is known.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Target {
    /// The one this guard started and has not collected.
    Child,
    /// The one it only watches and holds a handle of.
    Held,
}

#[derive(Debug, Clone, Copy)]
enum Phase {
    /// A question before a start is in course.
    Asking,
    /// Our own server is alive; `ready` once its first `ready` health line has been read.
    Running { pid: u32, ready: bool },
    /// The wait before the next question and start.
    Waiting { until: Instant },
    /// Somebody else's server, or one of a guard that died, holds the health socket.
    Watching { pid: Option<u32> },
    /// Our own server was sent SIGTERM.
    Stopping { pid: u32, until: Instant },
}

/// What the last health line of the present server said of it.
#[derive(Debug, Clone, Copy)]
struct Line {
    pid: u32,
    state: HealthState,
    outlives: bool,
}

/// Said when the guard ends and an engine may go on without any server.
const ENGINE_LEFT: &str = "an engine may be left: `tickbrew engine-stop` ends it";

/// The whole memory of the guard.
struct Decision {
    timings: Timings,
    socket: PathBuf,
    phase: Phase,
    /// When the ends that still count were seen.
    ends: Vec<Instant>,
    /// Start of the question in course.
    asked_at: Option<Instant>,
    next_ask: Option<Instant>,
    /// While no health line comes from the server, the moment up to which that silence is counted: at first
    /// its start, then the asking of the last question that brought none.
    silent_to: Option<Instant>,
    /// How much of that silence is counted up to `silent_to`: what tells it.
    silent: Duration,
    told_silent: bool,
    /// How much of that silence ended questions of this guard cover: what may end the server.
    counted: Duration,
    /// The kill of this silence was asked for.
    kill_tried: bool,
    /// The watched server was killed in this silence.
    killed: bool,
    line: Option<Line>,
    /// The process this guard holds a handle of.
    held: Option<u32>,
    /// The engine of the last server that spoke of it goes on without that server, and no stop ended it.
    engine_left: bool,
    /// Somebody has listened on the socket since our server was created.
    opened: bool,
    /// The last end told; `quiet` while ends repeat it, so their starts are not told either.
    last_end: Option<String>,
    quiet: bool,
}

impl Decision {
    fn new(timings: Timings, socket: &Path) -> Self {
        Self {
            timings,
            socket: socket.to_path_buf(),
            phase: Phase::Asking,
            ends: Vec::new(),
            asked_at: None,
            next_ask: None,
            silent_to: None,
            silent: Duration::ZERO,
            told_silent: false,
            counted: Duration::ZERO,
            kill_tried: false,
            killed: false,
            line: None,
            held: None,
            engine_left: false,
            opened: false,
            last_end: None,
            quiet: false,
        }
    }

    /// Before every start, this first one included, it asks who listens.
    fn begin(&mut self, now: Instant) -> Vec<Action> {
        let mut out = Vec::new();
        self.ask(now, &mut out);
        out
    }

    /// When [`Event::Tick`] is wanted.
    fn deadline(&self) -> Option<Instant> {
        match self.phase {
            Phase::Asking => None,
            Phase::Waiting { until } | Phase::Stopping { until, .. } => Some(until),
            Phase::Running { .. } | Phase::Watching { .. } => self.next_ask,
        }
    }

    fn step(&mut self, event: Event, now: Instant) -> Vec<Action> {
        let mut out = Vec::new();
        match event {
            Event::Started(pid) => self.started(pid, now, &mut out),
            Event::NotStarted(error) => {
                let line = format!("cannot start the server ({error}); trying again");
                self.again(now, |_| line, &mut out);
                // Told once by itself; the start that works at last is told too.
                self.quiet = false;
                return out;
            }
            Event::Ended(end) => self.ended(end, now, &mut out),
            Event::Answer(answer) => self.answered(answer, now, &mut out),
            Event::Held(pid) => self.held = pid,
            Event::Killed(delivery) => self.killed(delivery, &mut out),
            Event::Tick => self.tick(now, &mut out),
            Event::Stop => self.stop(now, &mut out),
        }
        out
    }

    fn started(&mut self, pid: u32, now: Instant, out: &mut Vec<Action>) {
        if !self.quiet {
            out.push(Action::Tell(format!("started the server (process {pid})")));
        }
        self.phase = Phase::Running { pid, ready: false };
        self.heard();
        self.line = None;
        self.silent_to = Some(now);
        self.opened = false;
        self.next_ask = Some(now + self.timings.ask_first);
    }

    fn ask(&mut self, now: Instant, out: &mut Vec<Action>) {
        self.asked_at = Some(now);
        self.next_ask = None;
        out.push(Action::Ask);
    }

    fn forget(&mut self, out: &mut Vec<Action>) {
        self.asked_at = None;
        self.next_ask = None;
        out.push(Action::Forget);
    }

    /// Ends the count of a silence.
    fn heard(&mut self) {
        self.silent_to = None;
        self.silent = Duration::ZERO;
        self.told_silent = false;
        self.counted = Duration::ZERO;
        self.kill_tried = false;
        self.killed = false;
    }

    /// Keeps what a health line said.
    fn read(&mut self, pid: u32, state: HealthState, outlives: bool) {
        self.line = Some(Line {
            pid,
            state,
            outlives,
        });
        if let Phase::Running { pid: own, ready } = &mut self.phase
            && *own == pid
            && state == HealthState::Ready
        {
            *ready = true;
        }
        // Only a server that is ready and says nothing of it has no engine that goes on: one that starts has
        // not said yet, and one that stops may still leave it.
        if outlives {
            self.engine_left = true;
        } else if state == HealthState::Ready {
            self.engine_left = false;
        }
    }

    /// How long after the start of a question before the next one.
    fn ask_interval(&self, answer: Answer) -> Duration {
        match self.phase {
            Phase::Running { ready: false, .. } if answer != Answer::Unanswered => {
                self.timings.ask_first
            }
            _ => self.timings.ask_every,
        }
    }

    /// One question ran into its limit. It counts for no longer than the time between two, so what a
    /// suspended guard or machine slept is not counted.
    fn count(&mut self, asked: Instant, now: Instant) {
        self.counted += now
            .saturating_duration_since(asked)
            .min(self.timings.ask_every);
    }

    /// How the present server would be killed, when it may be at all: its last line said that its engine
    /// goes on without it and not that it is stopping, and the process of that line is one that can be told
    /// apart.
    fn target(&self) -> Option<Target> {
        let line = self.line?;
        if !line.outlives || line.state == HealthState::Stopping {
            return None;
        }
        match self.phase {
            Phase::Running { pid, .. } if line.pid == pid => Some(Target::Child),
            Phase::Watching { .. } if self.held == Some(line.pid) => Some(Target::Held),
            _ => None,
        }
    }

    fn killed(&mut self, delivery: Delivery, out: &mut Vec<Action>) {
        let who = self.who();
        let silence = seconds(self.timings.kill);
        out.push(Action::Tell(match delivery {
            Delivery::Sent => {
                self.killed = matches!(self.phase, Phase::Watching { .. });
                format!("killed {who} after {silence} without an answer; its engine goes on")
            }
            Delivery::Ended => format!(
                "{who} had ended before it could be killed after {silence} without an answer"
            ),
            Delivery::NotProven => format!(
                "{who} is not killed after {silence} without an answer: nothing proves which process that \
                 would reach"
            ),
        }));
    }

    /// The server that is being asked, for a message.
    fn who(&self) -> String {
        match self.phase {
            Phase::Running { pid, .. } | Phase::Watching { pid: Some(pid) } => {
                format!("the server (process {pid})")
            }
            _ => format!("the server on {}", self.socket.display()),
        }
    }

    fn answered(&mut self, answer: Answer, now: Instant, out: &mut Vec<Action>) {
        let asked = self.asked_at.take().unwrap_or(now);
        match (self.phase, answer) {
            (Phase::Asking, Answer::Nobody) => {
                self.next_ask = None;
                out.push(Action::Start);
            }
            (Phase::Asking, _) => {
                self.heard();
                let listens = format!("a server already listens on {}", self.socket.display());
                self.line = None;
                let pid = match answer {
                    Answer::Health {
                        pid,
                        state,
                        outlives,
                    } => {
                        self.read(pid, state, outlives);
                        out.push(Action::Tell(format!(
                            "{listens} (process {pid}); watching it, starting nothing"
                        )));
                        Some(pid)
                    }
                    _ => {
                        self.silent_to = Some(asked);
                        if answer == Answer::Unanswered {
                            self.count(asked, now);
                        }
                        out.push(Action::Tell(format!(
                            "{listens} and does not answer; watching it, starting nothing"
                        )));
                        None
                    }
                };
                self.phase = Phase::Watching { pid };
                self.next_ask = Some(asked + self.timings.ask_every);
            }
            (
                Phase::Running { .. } | Phase::Watching { .. },
                Answer::Health {
                    state,
                    pid,
                    outlives,
                },
            ) => {
                let ready = state == HealthState::Ready;
                self.read(pid, state, outlives);
                if let Phase::Watching { pid: watched } = &mut self.phase {
                    *watched = Some(pid);
                }
                if self.told_silent {
                    out.push(Action::Tell(format!("{} answers again", self.who())));
                }
                self.heard();
                self.opened = true;
                if ready && let Phase::Running { pid, .. } = self.phase {
                    if self.quiet {
                        out.push(Action::Tell(format!("the server is ready (process {pid})")));
                    }
                    // It worked: the next end is news again.
                    self.quiet = false;
                    self.last_end = None;
                }
                self.next_ask = Some(asked + self.ask_interval(answer));
            }
            (Phase::Watching { .. }, Answer::Nobody) if self.killed => {
                // One that this guard killed is one more end.
                self.heard();
                self.line = None;
                self.next_ask = None;
                self.again(
                    now,
                    |wait| {
                        format!(
                            "the watched server is gone; starting one in {}",
                            seconds(wait)
                        )
                    },
                    out,
                );
            }
            (Phase::Watching { .. }, Answer::Nobody) => {
                // Start our own at once, with the count of ends as it was.
                if self
                    .line
                    .is_some_and(|line| line.state == HealthState::Stopping)
                {
                    // It was asked to stop, and took its engine with it.
                    self.engine_left = false;
                }
                self.line = None;
                self.heard();
                self.quiet = false;
                self.last_end = None;
                self.next_ask = None;
                self.phase = Phase::Asking;
                out.push(Action::Tell(
                    "the watched server is gone; starting one".into(),
                ));
                out.push(Action::Start);
            }
            (Phase::Running { .. } | Phase::Watching { .. }, _) => {
                self.opened |= answer != Answer::Nobody;
                // As for the kill, no step counts for longer than the time between two questions: a
                // suspended guard or machine slept no silence.
                let every = self.timings.ask_every;
                let from = self.silent_to.replace(asked).unwrap_or(asked);
                self.silent += asked.saturating_duration_since(from).min(every);
                let present = now.saturating_duration_since(asked).min(every);
                if answer == Answer::Unanswered {
                    self.count(asked, now);
                }
                // Judged only when an outcome arrives: a server that recovered since the last question
                // is never told.
                if !self.told_silent && self.silent + present >= self.timings.silence {
                    self.tell_silence(out);
                }
                if answer == Answer::Unanswered
                    && !self.kill_tried
                    && self.counted >= self.timings.kill
                    && let Some(target) = self.target()
                {
                    self.kill_tried = true;
                    out.push(Action::Kill(target));
                }
                self.next_ask = Some(asked + self.ask_interval(answer));
            }
            (Phase::Waiting { .. } | Phase::Stopping { .. }, _) => self.next_ask = None,
        }
    }

    fn tell_silence(&mut self, out: &mut Vec<Action>) {
        let what = if matches!(self.phase, Phase::Running { .. }) && !self.opened {
            "has not opened its health socket after"
        } else {
            "has not answered for"
        };
        self.told_silent = true;
        // Only questions that run into their limit end in a kill.
        let end = if !self.counted.is_zero() && self.target().is_some() {
            format!(
                "it is killed after {} without an answer",
                seconds(self.timings.kill)
            )
        } else {
            "it is not killed".into()
        };
        out.push(Action::Tell(format!(
            "{} {what} {}; {end}",
            self.who(),
            seconds(self.timings.silence)
        )));
    }

    fn tick(&mut self, now: Instant, out: &mut Vec<Action>) {
        match self.phase {
            Phase::Waiting { until } if now >= until => {
                self.phase = Phase::Asking;
                self.ask(now, out);
            }
            Phase::Stopping { pid, until } if now >= until => {
                out.push(Action::Tell(format!(
                    "no end after {}; the server (process {pid}) is left running",
                    seconds(self.timings.stop_limit)
                )));
                out.push(Action::Exit(1));
            }
            Phase::Running { .. } | Phase::Watching { .. }
                if self.next_ask.is_some_and(|due| now >= due) =>
            {
                self.ask(now, out);
            }
            _ => {}
        }
    }

    fn ended(&mut self, end: End, now: Instant, out: &mut Vec<Action>) {
        match self.phase {
            Phase::Stopping { .. } => {
                if end == End::Status(0) {
                    out.push(Action::Exit(0));
                } else {
                    out.push(Action::Tell(format!(
                        "the server ended {}; {ENGINE_LEFT}",
                        how(end)
                    )));
                    out.push(Action::Exit(1));
                }
            }
            Phase::Running { .. } => {
                self.forget(out);
                self.heard();
                let how = how(end);
                match end {
                    End::Status(0) => {
                        out.push(Action::Tell(format!("the server ended {how}; stopping")));
                        out.push(Action::Exit(0));
                    }
                    End::Status(2) => {
                        out.push(Action::Tell(format!(
                            "the server ended {how}: it cannot work until a person changes \
                             something (see its message above); stopping"
                        )));
                        out.push(Action::Exit(2));
                    }
                    _ => self.again(
                        now,
                        |wait| {
                            format!(
                                "the server ended {how}; starting it again in {}",
                                seconds(wait)
                            )
                        },
                        out,
                    ),
                }
            }
            _ => {}
        }
    }

    /// One more end that another try may get past.
    fn again(
        &mut self,
        now: Instant,
        line: impl FnOnce(Duration) -> String,
        out: &mut Vec<Action>,
    ) {
        self.ends.push(now);
        let window = self.timings.window;
        self.ends.retain(|at| counts_within(window, *at, now));
        let wait = wait_after_end(self.timings.waits, self.ends.len());
        self.phase = Phase::Waiting { until: now + wait };
        let line = line(wait);
        self.quiet = self.last_end.as_ref() == Some(&line);
        if !self.quiet {
            out.push(Action::Tell(line.clone()));
            self.last_end = Some(line);
        }
    }

    fn stop(&mut self, now: Instant, out: &mut Vec<Action>) {
        match self.phase {
            Phase::Running { pid, .. } => {
                self.forget(out);
                self.phase = Phase::Stopping {
                    pid,
                    until: now + self.timings.stop_limit,
                };
                out.push(Action::Tell(format!("stopping the server (process {pid})")));
                out.push(Action::Terminate);
            }
            Phase::Stopping { pid, .. } => {
                out.push(Action::Tell(format!(
                    "second stop signal; the server (process {pid}) is left running"
                )));
                out.push(Action::Exit(1));
            }
            // One that this guard killed is not there to be left.
            Phase::Watching { .. } if !self.killed => {
                out.push(Action::Tell(
                    "stopping; the server that was only watched is left running".into(),
                ));
                out.push(Action::Exit(0));
            }
            Phase::Asking | Phase::Waiting { .. } | Phase::Watching { .. } if self.engine_left => {
                out.push(Action::Tell(format!("stopping; {ENGINE_LEFT}")));
                out.push(Action::Exit(1));
            }
            Phase::Asking | Phase::Waiting { .. } | Phase::Watching { .. } => {
                out.push(Action::Tell("stopping".into()));
                out.push(Action::Exit(0));
            }
        }
    }
}

fn how(end: End) -> String {
    match end {
        End::Status(code) => format!("with status {code}"),
        End::Signal(signal) => format!("by signal {signal}"),
    }
}

fn seconds(duration: Duration) -> String {
    if duration.subsec_nanos() == 0 {
        format!("{}s", duration.as_secs())
    } else {
        format!("{}ms", duration.as_millis())
    }
}

/// Where the stop requests come from.
trait Stops {
    async fn next(&mut self);
}

impl Stops for ShutdownSignals {
    async fn next(&mut self) {
        ShutdownSignals::next(self).await;
    }
}

/// The longest a handle of a watched server is tried for. It is not part of the question.
const HOLD_LIMIT: Duration = Duration::from_secs(2);

/// Asks for the health. `hold` is given for a server that is not a child of this guard, with the process
/// already held: when the line names another one, a handle of the listener is taken then, while it answers.
/// Failing to take it changes nothing of the answer.
async fn ask(
    socket: PathBuf,
    limit: Duration,
    hold: Option<Option<u32>>,
) -> (QueryOutcome, Option<ForeignProcess>) {
    let outcome = query(&socket, limit).await;
    let taken = match (&outcome, hold) {
        (QueryOutcome::Valid(line), Some(held)) if held != Some(line.pid) => {
            tokio::time::timeout(HOLD_LIMIT, take_handle(&socket))
                .await
                .ok()
                .flatten()
                .filter(|process| process.pid() == line.pid)
        }
        _ => None,
    };
    (outcome, taken)
}

/// The listener of `socket`, when it is held so that it can be killed: with a handle.
async fn take_handle(socket: &Path) -> Option<ForeignProcess> {
    let stream = tokio::net::UnixStream::connect(socket).await.ok()?;
    let process = ForeignProcess::of_listener(socket, &stream).await.ok()?;
    (process.has_ended() == Some(false)).then_some(process)
}

/// SIGKILL to the server that was started and is not collected, so its number is still its own. Its end is
/// looked at first and not taken: that is for `try_wait`.
fn kill_child(child: &Child) -> Delivery {
    let pid = Pid::from_child(child);
    let look = WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT;
    if matches!(waitid(WaitId::Pid(pid), look), Ok(Some(_))) {
        return Delivery::Ended;
    }
    match kill_process(pid, Signal::KILL) {
        Ok(()) => Delivery::Sent,
        Err(Errno::SRCH) => Delivery::Ended,
        Err(_) => Delivery::NotProven,
    }
}

/// Collects every child that has ended but `own`, whose end is taken by `try_wait` alone. For the first
/// process of a container, which is given the processes whose parent ended and, unless it collects them, keeps
/// them forever.
fn collect_others(own: Option<u32>) {
    let Ok(processes) = std::fs::read_dir("/proc") else {
        return;
    };
    for entry in processes.flatten() {
        let pid = entry
            .file_name()
            .to_str()
            .and_then(|n| n.parse::<u32>().ok());
        if pid != own
            && let Some(pid) = pid.and_then(|pid| Pid::from_raw(i32::try_from(pid).ok()?))
        {
            // Only one of its own children that has ended is taken by this.
            let _ = waitpid(Some(pid), WaitOptions::NOHANG);
        }
    }
}

/// The server's end if it has ended, reaping it.
fn reap(child: &mut Option<Child>) -> Option<End> {
    let status = child.as_mut()?.try_wait().ok()??;
    *child = None;
    Some(status.into())
}

/// A health question in course: what it found, and the handle it took.
type Question = dyn Future<Output = (QueryOutcome, Option<ForeignProcess>)>;

/// Carries out what `decision` says until it says to exit, and returns that status.
async fn supervise(
    mut decision: Decision,
    socket: PathBuf,
    mut command: impl FnMut() -> std::io::Result<Command>,
    stops: &mut impl Stops,
    mut tell: impl FnMut(&str),
) -> std::io::Result<i32> {
    use tokio::signal::unix::{SignalKind, signal};
    // Installed before the first start, so no end is missed.
    let mut children = signal(SignalKind::child())?;
    let first_process = std::process::id() == 1;
    if first_process {
        collect_others(None);
    }
    let limit = decision.timings.ask_limit;
    let mut child: Option<Child> = None;
    let mut question: Option<Pin<Box<Question>>> = None;
    // A watched server, held since it answered.
    let mut held: Option<ForeignProcess> = None;
    let mut actions = VecDeque::from(decision.begin(Instant::now()));
    loop {
        while let Some(action) = actions.pop_front() {
            match action {
                Action::Ask => {
                    let watched = !matches!(decision.phase, Phase::Running { .. });
                    let hold = watched.then(|| {
                        held.as_ref()
                            .filter(|process| process.has_ended() != Some(true))
                            .map(ForeignProcess::pid)
                    });
                    question = Some(Box::pin(ask(socket.clone(), limit, hold)));
                }
                Action::Forget => question = None,
                Action::Start => {
                    let event = match command().and_then(|mut c| c.spawn()) {
                        Ok(spawned) => {
                            let pid = spawned.id();
                            child = Some(spawned);
                            // A server of its own: there is no other one to hold.
                            held = None;
                            actions.extend(decision.step(Event::Held(None), Instant::now()));
                            Event::Started(pid)
                        }
                        Err(e) => Event::NotStarted(e.to_string()),
                    };
                    actions.extend(decision.step(event, Instant::now()));
                }
                // Not reaped yet, so the process id is still its own.
                Action::Terminate => {
                    if let Some(child) = &child {
                        let _ = kill_process(Pid::from_child(child), Signal::TERM);
                    }
                }
                Action::Kill(target) => {
                    let delivery = match target {
                        Target::Child => child.as_ref().map_or(Delivery::Ended, kill_child),
                        Target::Held => held
                            .as_ref()
                            .map_or(Delivery::NotProven, ForeignProcess::kill),
                    };
                    actions.extend(decision.step(Event::Killed(delivery), Instant::now()));
                }
                Action::Tell(line) => tell(&line),
                Action::Exit(code) => return Ok(code),
            }
        }
        let due = decision.deadline();
        let event = tokio::select! {
            biased;
            () = stops.next() => Event::Stop,
            _ = children.recv() => {
                let end = reap(&mut child);
                if first_process {
                    collect_others(child.as_ref().map(Child::id));
                }
                match end {
                    Some(end) => Event::Ended(end),
                    None => continue,
                }
            }
            (outcome, taken) = async { question.as_mut().expect("guarded").await },
                if question.is_some() =>
            {
                question = None;
                if taken.is_some() {
                    held = taken;
                }
                match &outcome {
                    // The handle of a process that the line no longer names, or that has ended, says nothing:
                    // another process can have that number.
                    QueryOutcome::Valid(line) => {
                        held.take_if(|process| {
                            process.pid() != line.pid || process.has_ended() == Some(true)
                        });
                    }
                    QueryOutcome::NoListener => held = None,
                    _ => {}
                }
                let holds = Event::Held(held.as_ref().map(ForeignProcess::pid));
                actions.extend(decision.step(holds, Instant::now()));
                Event::Answer(outcome.into())
            }
            () = async { tokio::time::sleep_until(due.expect("guarded").into()).await },
                if due.is_some() => Event::Tick,
        };
        actions.extend(decision.step(event, Instant::now()));
    }
}

#[derive(Debug, Default)]
struct Options {
    runtime_dir: Option<PathBuf>,
    health_socket: Option<PathBuf>,
    serve_args: Vec<OsString>,
}

enum Parsed {
    Help,
    Run(Options),
}

fn parse(args: Vec<OsString>) -> Result<Parsed, String> {
    let mut out = Options::default();
    let mut it = args.into_iter();
    while let Some(arg) = it.next() {
        if arg == "--" {
            out.serve_args = it.collect();
            refuse_own_options(&out.serve_args)?;
            break;
        }
        let (flag, inline) = split_option(&arg);
        let name = flag.to_string_lossy().into_owned();
        let target = match name.as_str() {
            "-h" | "--help" if inline.is_none() => return Ok(Parsed::Help),
            "--runtime-dir" => &mut out.runtime_dir,
            "--health-socket" => &mut out.health_socket,
            _ => return Err(format!("unknown argument {:?}", arg.to_string_lossy())),
        };
        let value = inline
            .or_else(|| it.next())
            .ok_or_else(|| format!("{name} needs a value"))?;
        *target = Some(value.into());
    }
    Ok(Parsed::Run(out))
}

/// The guard and the server must look at the same socket, so its two options are never among serve's.
fn refuse_own_options(serve_args: &[OsString]) -> Result<(), String> {
    let mut it = serve_args.iter();
    while let Some(arg) = it.next() {
        let name = split_option(arg).0;
        if name == "--runtime-dir" || name == "--health-socket" {
            return Err(format!(
                "{} goes before `--`, as an option of the guard",
                name.to_string_lossy()
            ));
        }
        if SERVE_VALUE_OPTIONS.iter().any(|option| arg == option) {
            it.next();
        }
    }
    Ok(())
}

/// `tickbrew serve`, writing on the guard's own standard output and error, in a session and therefore a
/// process group of its own.
///
/// The group keeps Ctrl-C in the terminal to the guard. The session keeps the server alive when the guard is
/// gone while the server is stopped: a group that is orphaned then, with a stopped process, is sent SIGHUP by
/// the kernel, and a group alone in its session was never tied to the guard.
fn server_command(
    runtime_dir: &Path,
    socket: &Path,
    serve_args: &[OsString],
) -> std::io::Result<Command> {
    let mut command = Command::new(program_path(std::env::current_exe()?));
    command
        .arg("serve")
        .arg("--runtime-dir")
        .arg(runtime_dir)
        .arg("--health-socket")
        .arg(socket)
        .args(serve_args)
        .stdin(Stdio::null());
    // SAFETY: the closure runs between fork and exec and only makes the async-signal-safe setsid system call;
    // it allocates nothing.
    unsafe {
        command.pre_exec(|| {
            rustix::process::setsid()
                .map(drop)
                .map_err(std::io::Error::from)
        });
    }
    Ok(command)
}

fn say(line: &str) {
    // A closed standard error must not stop the guard.
    let _ = writeln!(std::io::stderr(), "tickbrew guard: {line}");
}

/// Whether `path` can name a Unix socket. A question on one that cannot would never say "nobody listens".
fn can_be_socket(path: &Path) -> bool {
    let bytes = path.as_os_str().as_bytes();
    !bytes.is_empty()
        && !bytes.ends_with(b"/")
        && path.file_name().is_some()
        && SocketAddr::from_pathname(path).is_ok()
}

async fn run(options: Options) -> Result<i32, (i32, anyhow::Error)> {
    let failed = |e: crate::serve::ServeError| (e.code(), anyhow!("{:#}", e.error()));
    // Installed first, so a stop during the startup is not lost.
    let mut signals = ShutdownSignals::new().map_err(|e| (1, e))?;
    let runtime_dir = match options.runtime_dir {
        Some(dir) => dir,
        None => default_runtime_dir().map_err(|e| (2, e))?,
    };
    let socket = match options.health_socket {
        Some(path) => path,
        None => {
            private_dir(&runtime_dir).map_err(|e| failed(classify_permanent_or_io(e)))?;
            runtime_dir.join(DEFAULT_HEALTH_SOCKET_NAME)
        }
    };
    if !can_be_socket(&socket) {
        return Err((2, anyhow!("invalid health socket path {:?}", socket)));
    }
    // As `serve` refuses it, and before the lock file is made: another `serve` could otherwise answer 1 first.
    check_existing_socket_type(&socket).map_err(|e| failed(e.into()))?;
    let mut guarded = socket.clone().into_os_string();
    guarded.push(".guard");
    // Held for the whole life of the guard.
    let _lock = lock_file(&lock_path_for(Path::new(&guarded)), || {
        format!(
            "another tickbrew guard already watches {}",
            socket.display()
        )
    })
    .map_err(|e| failed(classify_transient_or_permanent_io(e)))?;
    let command = || server_command(&runtime_dir, &socket, &options.serve_args);
    supervise(
        Decision::new(TIMINGS, &socket),
        socket.clone(),
        command,
        &mut signals,
        say,
    )
    .await
    .map_err(|e| (1, e.into()))
}

/// Entry point for `tickbrew guard`.
pub fn main(args: Vec<OsString>) -> i32 {
    let options = match parse(args) {
        Ok(Parsed::Run(options)) => options,
        // A closed stdout (`| head -0`) ends quietly; `println!` would panic.
        Ok(Parsed::Help) => return crate::client::out_line(USAGE).err().unwrap_or(0),
        Err(e) => {
            say(&format!("{e}\n{USAGE}"));
            return 2;
        }
    };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => {
            say(&e.to_string());
            return 1;
        }
    };
    match runtime.block_on(run(options)) {
        Ok(code) => code,
        Err((code, e)) => {
            say(&format!("{e:#}"));
            code
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        cell::RefCell,
        os::unix::net::UnixListener,
        rc::Rc,
        sync::atomic::{AtomicUsize, Ordering},
    };

    use super::*;

    const SOCKET: &str = "/nowhere/health.sock";

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    /// A decision driven with a clock of the test's own.
    struct Run {
        decision: Decision,
        start: Instant,
        now: Instant,
    }

    impl Run {
        fn new() -> Self {
            let start = Instant::now();
            Self {
                decision: Decision::new(TIMINGS, Path::new(SOCKET)),
                start,
                now: start,
            }
        }

        fn begin(&mut self) -> Vec<Action> {
            self.decision.begin(self.now)
        }

        fn on(&mut self, event: Event) -> Vec<Action> {
            self.decision.step(event, self.now)
        }

        /// Moves the clock to the next deadline and reports it.
        fn tick(&mut self) -> Vec<Action> {
            let due = self.decision.deadline().expect("a deadline");
            self.now = self.now.max(due);
            self.on(Event::Tick)
        }

        fn at(&self) -> Duration {
            self.now - self.start
        }

        /// From the question before a start, nobody listens and the server is created.
        fn started(&mut self, pid: u32) -> Vec<Action> {
            assert_eq!(self.on(Event::Answer(Answer::Nobody)), [Action::Start]);
            self.on(Event::Started(pid))
        }

        /// The end of the running server, the wait and the next question; returns what was told and the wait.
        fn ended(&mut self, end: End) -> (Vec<String>, Duration) {
            let told = told(&self.on(Event::Ended(end)));
            let at = self.at();
            assert_eq!(self.tick(), [Action::Ask]);
            (told, self.at() - at)
        }
    }

    fn told(actions: &[Action]) -> Vec<String> {
        actions
            .iter()
            .filter_map(|a| match a {
                Action::Tell(line) => Some(line.clone()),
                _ => None,
            })
            .collect()
    }

    fn does(actions: &[Action]) -> Vec<Action> {
        actions
            .iter()
            .filter(|a| !matches!(a, Action::Tell(_)))
            .cloned()
            .collect()
    }

    const UP: Answer = Answer::Health {
        state: HealthState::Ready,
        pid: 7,
        outlives: false,
    };

    #[test]
    fn it_asks_before_the_first_start_and_starts_only_when_nobody_listens() {
        let mut run = Run::new();
        assert_eq!(run.begin(), [Action::Ask]);
        assert_eq!(
            run.decision.deadline(),
            None,
            "the question has its own limit"
        );
        let start = run.on(Event::Answer(Answer::Nobody));
        assert_eq!(start, [Action::Start]);
        let started = run.on(Event::Started(7));
        assert_eq!(told(&started), ["started the server (process 7)"]);
        assert_eq!(does(&started), []);
        assert_eq!(run.tick(), [Action::Ask]);
        assert_eq!(run.at(), ms(500));
    }

    #[test]
    fn a_server_already_there_is_watched_and_one_is_started_at_once_when_it_is_gone() {
        for (answer, told_as) in [
            (
                UP,
                "a server already listens on /nowhere/health.sock (process 7); watching it, starting nothing",
            ),
            (
                Answer::Silent,
                "a server already listens on /nowhere/health.sock and does not answer; watching it, starting nothing",
            ),
        ] {
            let mut run = Run::new();
            run.begin();
            let watching = run.on(Event::Answer(answer));
            assert_eq!(told(&watching), [told_as]);
            assert_eq!(does(&watching), []);
            assert_eq!(run.tick(), [Action::Ask]);
            assert_eq!(run.at(), secs(5), "counted from the start of the question");
            let gone = run.on(Event::Answer(Answer::Nobody));
            assert_eq!(told(&gone), ["the watched server is gone; starting one"]);
            assert_eq!(does(&gone), [Action::Start]);
            // The count of ends is as it was: the first end of our own waits 1 s.
            run.on(Event::Started(8));
            assert_eq!(run.ended(End::Status(1)).1, secs(1));
        }
    }

    #[test]
    fn it_waits_1_5_30_and_then_60_seconds_and_ends_older_than_10_minutes_do_not_count() {
        let mut run = Run::new();
        run.begin();
        let mut waits = Vec::new();
        for pid in 1..=6 {
            run.started(pid);
            waits.push(run.ended(End::Signal(9)).1.as_secs());
        }
        assert_eq!(waits, [1, 5, 30, 60, 60, 60]);
        run.started(7);
        run.now += secs(11 * 60);
        assert_eq!(run.ended(End::Status(1)).1, secs(1));
    }

    #[test]
    fn a_server_that_is_gone_after_being_watched_leaves_the_count_of_ends() {
        let mut run = Run::new();
        run.begin();
        run.started(1);
        assert_eq!(run.ended(End::Status(1)).1, secs(1));
        run.on(Event::Answer(UP));
        run.tick();
        run.on(Event::Answer(Answer::Nobody));
        run.on(Event::Started(2));
        assert_eq!(run.ended(End::Status(1)).1, secs(5));
    }

    #[test]
    fn statuses_0_and_2_end_the_guard_and_anything_else_does_not() {
        for (status, line) in [
            (0, "the server ended with status 0; stopping"),
            (
                2,
                "the server ended with status 2: it cannot work until a person changes something (see its message above); stopping",
            ),
        ] {
            let mut run = Run::new();
            run.begin();
            run.started(1);
            let actions = run.on(Event::Ended(End::Status(status)));
            assert_eq!(told(&actions), [line]);
            assert_eq!(does(&actions), [Action::Forget, Action::Exit(status)]);
        }
        let mut run = Run::new();
        run.begin();
        run.started(1);
        assert_eq!(
            run.ended(End::Status(70)).0,
            ["the server ended with status 70; starting it again in 1s"]
        );
    }

    #[test]
    fn the_same_end_is_not_told_again_and_again() {
        let mut run = Run::new();
        run.begin();
        let mut lines = Vec::new();
        for pid in 1..=8 {
            lines.extend(told(&run.started(pid)));
            lines.extend(run.ended(End::Status(1)).0);
        }
        let end = |wait| format!("the server ended with status 1; starting it again in {wait}s");
        let start = |pid| format!("started the server (process {pid})");
        assert_eq!(
            lines,
            [
                start(1),
                end(1),
                start(2),
                end(5),
                start(3),
                end(30),
                start(4),
                end(60),
                start(5),
            ]
        );
        // It works after all: that is told, and so is the next end.
        assert!(told(&run.started(9)).is_empty());
        assert_eq!(
            told(&run.on(Event::Answer(UP))),
            ["the server is ready (process 9)"]
        );
        assert_eq!(run.ended(End::Status(1)).0, [end(60)]);
        // Another cause is another line.
        run.started(10);
        assert_eq!(
            run.ended(End::Signal(9)).0,
            ["the server ended by signal 9; starting it again in 60s"]
        );
    }

    #[test]
    fn a_server_that_cannot_be_created_is_one_more_end_and_is_told_once() {
        let mut run = Run::new();
        run.begin();
        let mut lines = Vec::new();
        let mut waits = Vec::new();
        for _ in 0..5 {
            assert_eq!(run.on(Event::Answer(Answer::Nobody)), [Action::Start]);
            lines.extend(told(&run.on(Event::NotStarted("No such file".into()))));
            let at = run.at();
            assert_eq!(run.tick(), [Action::Ask]);
            waits.push((run.at() - at).as_secs());
        }
        assert_eq!(
            lines,
            ["cannot start the server (No such file); trying again"]
        );
        assert_eq!(waits, [1, 5, 30, 60, 60]);
        assert_eq!(told(&run.started(3)), ["started the server (process 3)"]);
    }

    /// Ticks until `for_`, answering every question with `answer`; returns what was told and when.
    fn keep_asking(run: &mut Run, answer: Answer, for_: Duration) -> Vec<(u64, String)> {
        let end = run.now + for_;
        let mut lines = Vec::new();
        while run.decision.deadline().is_some_and(|due| due <= end) {
            let actions = run.tick();
            let at = run.at().as_secs();
            lines.extend(told(&actions).into_iter().map(|l| (at, l)));
            if does(&actions) == [Action::Ask] {
                let answered = told(&run.on(Event::Answer(answer)));
                lines.extend(answered.into_iter().map(|l| (at, l)));
            }
        }
        run.now = end;
        lines
    }

    #[test]
    fn no_answer_for_30_seconds_is_told_once_and_so_is_the_return_and_nothing_is_killed() {
        let mut run = Run::new();
        run.begin();
        run.started(7);
        assert!(keep_asking(&mut run, UP, secs(60)).is_empty());
        // Frozen: the question at 60.5 s is the first one without an answer.
        let lines = keep_asking(&mut run, Answer::Silent, secs(120));
        assert_eq!(
            lines,
            [(
                90,
                "the server (process 7) has not answered for 30s; it is not killed".into()
            )]
        );
        let back = keep_asking(&mut run, UP, secs(10));
        assert_eq!(back.len(), 1, "{back:?}");
        assert_eq!(back[0].1, "the server (process 7) answers again");
        // A shorter silence is not told.
        assert!(keep_asking(&mut run, Answer::Silent, secs(20)).is_empty());
        assert!(keep_asking(&mut run, UP, secs(20)).is_empty());
    }

    #[test]
    fn a_server_of_its_own_that_has_not_opened_its_socket_after_30_seconds_is_told() {
        let mut run = Run::new();
        run.begin();
        run.started(7);
        let lines = keep_asking(&mut run, Answer::Nobody, secs(90));
        assert_eq!(
            lines,
            [(30, "the server (process 7) has not opened its health socket after 30s; it is not killed".into())]
        );
        assert_eq!(
            told(&run.on(Event::Answer(UP))),
            ["the server (process 7) answers again"]
        );
    }

    #[test]
    fn a_watched_server_that_does_not_answer_is_told_and_not_replaced() {
        let mut run = Run::new();
        run.begin();
        run.on(Event::Answer(Answer::Silent));
        let lines = keep_asking(&mut run, Answer::Silent, secs(90));
        assert_eq!(
            lines,
            [(
                30,
                "the server on /nowhere/health.sock has not answered for 30s; it is not killed"
                    .into()
            )]
        );
    }

    #[test]
    fn a_socket_opened_between_the_poll_at_25_s_and_the_one_at_30_s_is_no_silence() {
        let mut run = Run::new();
        run.begin();
        run.started(7);
        assert!(keep_asking(&mut run, Answer::Nobody, ms(29_500)).is_empty());
        // The server opens its socket before 30 s: the poll at 30 s is the first to find it.
        assert_eq!(run.tick(), [Action::Ask]);
        assert_eq!(run.at(), secs(30));
        assert_eq!(told(&run.on(Event::Answer(UP))), Vec::<String>::new());
        // The same for a failure: first seen at 35 s, gone before the poll at 65 s, 30 s later.
        assert!(keep_asking(&mut run, Answer::Silent, secs(30)).is_empty());
        assert_eq!(run.tick(), [Action::Ask]);
        assert_eq!(run.at(), secs(65));
        assert_eq!(told(&run.on(Event::Answer(UP))), Vec::<String>::new());
    }

    #[test]
    fn questions_that_run_into_their_limit_tell_the_silence_once_at_30_seconds() {
        let mut run = Run::new();
        run.begin();
        run.on(Event::Answer(UP));
        let mut lines = Vec::new();
        for _ in 0..12 {
            let asked = run.tick();
            assert_eq!(does(&asked), [Action::Ask]);
            lines.extend(told(&asked).into_iter().map(|l| (run.at().as_secs(), l)));
            run.now += TIMINGS.ask_limit;
            let answered = run.on(Event::Answer(Answer::Silent));
            lines.extend(told(&answered).into_iter().map(|l| (run.at().as_secs(), l)));
        }
        // The first question without an answer was asked at 5 s.
        assert_eq!(
            lines,
            [(
                35,
                "the server (process 7) has not answered for 30s; it is not killed".into()
            )]
        );
    }

    #[test]
    fn the_first_end_after_a_watched_server_is_told_even_if_it_repeats_the_line() {
        let line = ["the server ended with status 1; starting it again in 1s"];
        let mut run = Run::new();
        run.begin();
        run.started(1);
        assert_eq!(run.ended(End::Status(1)).0, line);
        run.on(Event::Answer(UP));
        run.tick();
        run.now += secs(11 * 60);
        run.on(Event::Answer(Answer::Nobody));
        run.on(Event::Started(2));
        assert_eq!(run.ended(End::Status(1)).0, line);
    }

    #[test]
    fn the_end_is_attended_while_a_question_is_open() {
        let mut run = Run::new();
        run.begin();
        run.started(1);
        assert_eq!(run.tick(), [Action::Ask]);
        let actions = run.on(Event::Ended(End::Status(1)));
        assert_eq!(does(&actions), [Action::Forget]);
        assert_eq!(run.decision.deadline(), Some(run.now + secs(1)));
    }

    #[test]
    fn a_stop_is_passed_to_the_server_and_its_end_is_waited_for() {
        let mut run = Run::new();
        run.begin();
        run.started(7);
        let actions = run.on(Event::Stop);
        assert_eq!(told(&actions), ["stopping the server (process 7)"]);
        assert_eq!(does(&actions), [Action::Forget, Action::Terminate]);
        assert_eq!(run.decision.deadline(), Some(run.now + secs(30)));
        assert_eq!(run.on(Event::Ended(End::Status(0))), [Action::Exit(0)]);
    }

    #[test]
    fn a_server_that_does_not_end_is_left_running_after_30_seconds_or_a_second_signal() {
        let left = "the server (process 7) is left running";
        for second_signal in [false, true] {
            let mut run = Run::new();
            run.begin();
            run.started(7);
            run.on(Event::Stop);
            let actions = if second_signal {
                run.on(Event::Stop)
            } else {
                let actions = run.tick();
                assert_eq!(run.at(), secs(30));
                actions
            };
            assert!(told(&actions)[0].ends_with(left), "{actions:?}");
            assert_eq!(does(&actions), [Action::Exit(1)]);
        }
    }

    #[test]
    fn a_stop_with_no_server_of_its_own_ends_with_0_at_once() {
        // During the first question.
        let mut run = Run::new();
        run.begin();
        assert_eq!(does(&run.on(Event::Stop)), [Action::Exit(0)]);
        // During a wait.
        let mut run = Run::new();
        run.begin();
        run.started(1);
        run.on(Event::Ended(End::Status(1)));
        assert_eq!(does(&run.on(Event::Stop)), [Action::Exit(0)]);
        // Watching.
        let mut run = Run::new();
        run.begin();
        run.on(Event::Answer(UP));
        let actions = run.on(Event::Stop);
        assert_eq!(
            told(&actions),
            ["stopping; the server that was only watched is left running"]
        );
        assert_eq!(does(&actions), [Action::Exit(0)]);
    }

    // A frozen server.

    /// The health line of a server whose engine goes on without it.
    fn line(pid: u32, state: HealthState, outlives: bool) -> Answer {
        Answer::Health {
            state,
            pid,
            outlives,
        }
    }

    const OUTLIVES: Answer = Answer::Health {
        state: HealthState::Ready,
        pid: 7,
        outlives: true,
    };

    const KILLED: &str =
        "killed the server (process 7) after 60s without an answer; its engine goes on";

    const LEFT: &str = "an engine may be left: `tickbrew engine-stop` ends it";

    impl Run {
        /// Our own server (process 7) that answered `answer` once.
        fn running(answer: Answer) -> Self {
            let mut run = Self::new();
            run.begin();
            run.started(7);
            run.asked(answer);
            run
        }

        /// A server already there that answered `answer`, and the handle this guard holds.
        fn watching(answer: Answer, held: Option<u32>) -> Self {
            let mut run = Self::new();
            run.begin();
            run.on(Event::Held(held));
            run.on(Event::Answer(answer));
            run
        }

        /// The next question, answered at once.
        fn asked(&mut self, answer: Answer) -> Vec<Action> {
            assert_eq!(does(&self.tick()), [Action::Ask]);
            self.on(Event::Answer(answer))
        }

        /// The next question, which runs into its limit.
        fn unanswered(&mut self) -> Vec<Action> {
            assert_eq!(does(&self.tick()), [Action::Ask]);
            self.now += TIMINGS.ask_limit;
            self.on(Event::Answer(Answer::Unanswered))
        }

        /// `count` questions that run into their limit; what was done and told, the questions aside.
        fn frozen(&mut self, count: usize) -> Vec<Action> {
            (0..count).flat_map(|_| self.unanswered()).collect()
        }
    }

    #[test]
    fn after_a_start_it_asks_every_500_ms_until_ready_and_every_5_s_after() {
        let mut run = Run::new();
        run.begin();
        run.started(7);
        assert_eq!(run.asked(Answer::Nobody), []);
        assert_eq!(run.at(), ms(500));
        assert_eq!(run.asked(Answer::Nobody), []);
        assert_eq!(run.at(), ms(1000));
        let starting = line(7, HealthState::Starting, false);
        assert_eq!(run.asked(starting), []);
        assert_eq!(run.at(), ms(1500));
        assert_eq!(run.asked(starting), []);
        assert_eq!(run.at(), ms(2000));
        // A `ready` line naming another process does not end the 500 ms interval for this server.
        assert_eq!(run.asked(line(8, HealthState::Ready, true)), []);
        assert_eq!(run.at(), ms(2500));
        assert_eq!(run.asked(OUTLIVES), []);
        assert_eq!(run.at(), ms(3000));
        // After the first `ready` line of this server, every 5 s, even if a later line says `stopping`.
        assert_eq!(run.asked(OUTLIVES), []);
        assert_eq!(run.at(), ms(8000));
        assert_eq!(run.asked(line(7, HealthState::Stopping, false)), []);
        assert_eq!(run.at(), ms(13000));
        assert_eq!(run.tick(), [Action::Ask]);
        assert_eq!(run.at(), ms(18000));
    }

    #[test]
    fn a_server_that_answered_ready_with_engine_outlives_at_500_ms_and_freezes_is_told_and_killed()
    {
        let mut run = Run::new();
        run.begin();
        run.started(7);
        assert_eq!(run.asked(OUTLIVES), []);
        assert_eq!(run.at(), ms(500));
        let mut told_at = Vec::new();
        let mut killed_at = Vec::new();
        for _ in 0..12 {
            let actions = run.unanswered();
            for line in told(&actions) {
                told_at.push((run.at(), line));
            }
            if does(&actions) == [Action::Kill(Target::Child)] {
                killed_at.push(run.at());
            }
        }
        assert_eq!(
            told_at,
            [(
                ms(35_500),
                "the server (process 7) has not answered for 30s; it is killed after 60s without an answer"
                    .into()
            )]
        );
        assert_eq!(killed_at, [ms(65_500)]);
    }

    #[test]
    fn a_server_that_never_opens_its_socket_is_asked_every_500_ms_told_once_at_30_s_and_not_killed()
    {
        let mut run = Run::new();
        run.begin();
        run.started(7);
        let mut told_at = Vec::new();
        for step in 1..=180_u64 {
            assert_eq!(run.tick(), [Action::Ask]);
            assert_eq!(run.at(), ms(step * 500));
            let actions = run.on(Event::Answer(Answer::Nobody));
            assert_eq!(does(&actions), [], "no kill at {:?}", run.at());
            for line in told(&actions) {
                told_at.push((run.at(), line));
            }
        }
        assert_eq!(
            told_at,
            [(
                secs(30),
                "the server (process 7) has not opened its health socket after 30s; it is not killed"
                    .into()
            )]
        );
    }

    #[test]
    fn an_unanswered_question_before_ready_is_followed_at_ask_every_not_ask_first() {
        let mut run = Run::new();
        run.begin();
        run.started(7);
        assert_eq!(run.tick(), [Action::Ask]);
        let asked = run.now;
        assert_eq!(run.at(), ms(500));
        // Even if the outcome arrived early, the next ask is `asked + ask_every`, not `asked + ask_first`.
        run.now += ms(100);
        assert_eq!(run.on(Event::Answer(Answer::Unanswered)), []);
        assert_eq!(run.decision.deadline(), Some(asked + TIMINGS.ask_every));
        assert_eq!(run.tick(), [Action::Ask]);
        assert_eq!(run.at(), ms(5500));
        // Still before `ready`: a `starting` line returns to `ask_first`, and a full timeout follows at `ask_every`.
        assert_eq!(
            run.on(Event::Answer(line(7, HealthState::Starting, false))),
            []
        );
        assert_eq!(run.tick(), [Action::Ask]);
        assert_eq!(run.at(), ms(6000));
        let asked = run.now;
        run.now += TIMINGS.ask_limit;
        assert_eq!(run.on(Event::Answer(Answer::Unanswered)), []);
        assert_eq!(run.decision.deadline(), Some(asked + TIMINGS.ask_every));
        assert_eq!(run.tick(), [Action::Ask]);
        assert_eq!(run.at(), ms(11000));
    }

    #[test]
    fn a_server_whose_engine_outlives_it_is_killed_at_60_seconds_of_silence_once() {
        let mut run = Run::running(OUTLIVES);
        let before = run.frozen(11);
        assert_eq!(does(&before), [], "not before: {before:?}");
        let at_60 = run.unanswered();
        assert_eq!(does(&at_60), [Action::Kill(Target::Child)]);
        // The first question without an answer was asked at 5.5 s.
        assert_eq!(run.at(), ms(65_500));
        assert_eq!(told(&run.on(Event::Killed(Delivery::Sent))), [KILLED]);
        let after = run.frozen(40);
        assert_eq!(after, [], "once for each silence");
    }

    #[test]
    fn a_valid_line_starts_the_count_of_the_silence_again() {
        let mut run = Run::running(OUTLIVES);
        assert_eq!(does(&run.frozen(11)), []);
        run.asked(OUTLIVES);
        assert_eq!(does(&run.frozen(11)), []);
        assert_eq!(does(&run.unanswered()), [Action::Kill(Target::Child)]);
        // Another silence, another kill.
        run.asked(OUTLIVES);
        assert_eq!(does(&run.frozen(12)), [Action::Kill(Target::Child)]);
    }

    #[test]
    fn a_server_is_never_killed_without_engine_outlives_or_while_stopping() {
        for answer in [
            UP,
            line(7, HealthState::Starting, false),
            line(7, HealthState::Stopping, false),
            line(7, HealthState::Stopping, true),
        ] {
            let mut run = Run::running(answer);
            let done = run.frozen(40);
            assert_eq!(does(&done), [], "{answer:?}");
            assert_eq!(
                told(&done),
                ["the server (process 7) has not answered for 30s; it is not killed"],
                "{answer:?}"
            );
        }
    }

    #[test]
    fn a_server_is_never_killed_when_the_last_line_named_another_process() {
        let mut run = Run::running(line(8, HealthState::Ready, true));
        assert_eq!(does(&run.frozen(40)), []);
    }

    #[test]
    fn a_question_whose_limit_was_seen_minutes_later_counts_as_one() {
        let mut run = Run::running(OUTLIVES);
        // The guard, or the machine, was suspended with the first question of the silence in course: nothing
        // is told of it and nothing is killed.
        assert_eq!(run.tick(), [Action::Ask]);
        run.now += secs(5 * 60);
        assert_eq!(run.on(Event::Answer(Answer::Unanswered)), []);
        assert_eq!(run.frozen(4), []);
        assert_eq!(
            told(&run.unanswered()),
            [
                "the server (process 7) has not answered for 30s; it is killed after 60s without an answer"
            ]
        );
        assert_eq!(run.frozen(3), []);
        // With a later one.
        assert_eq!(run.tick(), [Action::Ask]);
        run.now += secs(5 * 60);
        assert_eq!(run.on(Event::Answer(Answer::Unanswered)), []);
        assert_eq!(run.unanswered(), []);
        assert_eq!(does(&run.unanswered()), [Action::Kill(Target::Child)]);
    }

    #[test]
    fn invalid_lines_errors_and_nobody_listening_never_count_towards_the_kill() {
        for other in [Answer::Silent, Answer::Nobody] {
            let mut run = Run::running(OUTLIVES);
            for _ in 0..60 {
                assert_eq!(does(&run.asked(other)), [], "{other:?}");
            }
            // Nor do they end a count.
            assert_eq!(does(&run.frozen(11)), []);
            assert_eq!(does(&run.asked(other)), []);
            assert_eq!(does(&run.unanswered()), [Action::Kill(Target::Child)]);
        }
    }

    #[test]
    fn the_line_of_30_seconds_says_whether_the_server_is_killed() {
        let mut run = Run::running(OUTLIVES);
        let done = run.frozen(12);
        assert_eq!(
            told(&done),
            [
                "the server (process 7) has not answered for 30s; it is killed after 60s without an answer"
            ]
        );
        // Lines that cannot be read kill nothing.
        let mut run = Run::running(OUTLIVES);
        let lines: Vec<String> = (0..20)
            .flat_map(|_| told(&run.asked(Answer::Silent)))
            .collect();
        assert_eq!(
            lines,
            ["the server (process 7) has not answered for 30s; it is not killed"]
        );
    }

    #[test]
    fn a_kill_that_could_not_be_made_is_told_and_not_tried_again() {
        for (delivery, said) in [
            (
                Delivery::Ended,
                "the server (process 7) had ended before it could be killed after 60s without an answer",
            ),
            (
                Delivery::NotProven,
                "the server (process 7) is not killed after 60s without an answer: nothing proves which process that would reach",
            ),
        ] {
            let mut run = Run::watching(OUTLIVES, Some(7));
            assert_eq!(does(&run.frozen(12)), [Action::Kill(Target::Held)]);
            assert_eq!(told(&run.on(Event::Killed(delivery))), [said]);
            assert_eq!(run.frozen(30), []);
            // It was not killed by this guard: its end is followed by a start at once.
            assert_eq!(does(&run.asked(Answer::Nobody)), [Action::Start]);
        }
    }

    #[test]
    fn after_the_kill_of_its_own_server_the_usual_waits_follow() {
        let mut run = Run::running(OUTLIVES);
        run.frozen(12);
        run.on(Event::Killed(Delivery::Sent));
        let (told, wait) = run.ended(End::Signal(9));
        assert_eq!(
            told,
            ["the server ended by signal 9; starting it again in 1s"]
        );
        assert_eq!(wait, secs(1));
        run.started(7);
        run.asked(OUTLIVES);
        assert_eq!(does(&run.frozen(12)), [Action::Kill(Target::Child)]);
        run.on(Event::Killed(Delivery::Sent));
        assert_eq!(run.ended(End::Signal(9)).1, secs(5));
    }

    #[test]
    fn a_watched_server_it_killed_is_followed_by_the_usual_waits_and_counts_as_an_end() {
        let mut run = Run::watching(OUTLIVES, Some(7));
        let done = run.frozen(12);
        assert_eq!(does(&done), [Action::Kill(Target::Held)]);
        assert_eq!(told(&run.on(Event::Killed(Delivery::Sent))), [KILLED]);
        let gone = run.asked(Answer::Nobody);
        assert_eq!(
            told(&gone),
            ["the watched server is gone; starting one in 1s"]
        );
        assert_eq!(does(&gone), [], "not at once");
        assert_eq!(run.decision.deadline(), Some(run.now + secs(1)));
        assert_eq!(run.tick(), [Action::Ask]);
        assert_eq!(run.on(Event::Answer(Answer::Nobody)), [Action::Start]);
        run.on(Event::Started(8));
        assert_eq!(run.ended(End::Status(1)).1, secs(5), "the kill counts");
    }

    #[test]
    fn a_watched_server_is_killed_only_through_a_handle_of_the_process_of_its_line() {
        for held in [None, Some(8)] {
            let mut run = Run::watching(OUTLIVES, held);
            let done = run.frozen(40);
            assert_eq!(does(&done), [], "{held:?}");
            assert_eq!(
                told(&done),
                ["the server (process 7) has not answered for 30s; it is not killed"]
            );
        }
        // The handle may be had by a later question.
        let mut run = Run::watching(OUTLIVES, None);
        run.on(Event::Held(Some(7)));
        run.asked(OUTLIVES);
        assert_eq!(does(&run.frozen(12)), [Action::Kill(Target::Held)]);
    }

    #[test]
    fn a_server_that_was_frozen_before_this_guard_began_is_never_killed() {
        let mut run = Run::watching(Answer::Unanswered, None);
        assert_eq!(does(&run.frozen(60)), []);
    }

    #[test]
    fn the_line_of_an_earlier_server_kills_nothing() {
        let mut run = Run::running(OUTLIVES);
        run.on(Event::Held(Some(7)));
        run.ended(End::Signal(9));
        // Another server is there now and does not answer.
        assert_eq!(does(&run.on(Event::Answer(Answer::Unanswered))), []);
        assert_eq!(does(&run.frozen(60)), []);
    }

    #[test]
    fn a_stop_ends_with_1_when_the_server_did_not_end_with_0() {
        for (end, how) in [
            (End::Status(1), "with status 1"),
            (End::Status(2), "with status 2"),
            (End::Signal(15), "by signal 15"),
        ] {
            let mut run = Run::running(UP);
            run.on(Event::Stop);
            let actions = run.on(Event::Ended(end));
            assert_eq!(told(&actions), [format!("the server ended {how}; {LEFT}")]);
            assert_eq!(does(&actions), [Action::Exit(1)]);
        }
    }

    /// A server that said its engine outlives it and ended by a signal; the guard is in the wait.
    fn left_an_engine() -> Run {
        let mut run = Run::running(OUTLIVES);
        run.on(Event::Ended(End::Signal(9)));
        run
    }

    fn assert_stops_leaving_an_engine(mut run: Run) {
        let actions = run.on(Event::Stop);
        assert_eq!(told(&actions), [format!("stopping; {LEFT}")]);
        assert_eq!(does(&actions), [Action::Exit(1)]);
    }

    fn assert_stops_with_0(mut run: Run) {
        let actions = run.on(Event::Stop);
        assert_eq!(told(&actions), ["stopping"]);
        assert_eq!(does(&actions), [Action::Exit(0)]);
    }

    #[test]
    fn a_stop_with_no_server_ends_with_1_when_the_engine_of_the_last_one_is_alive() {
        // During the wait.
        assert_stops_leaving_an_engine(left_an_engine());
        // During the question before a start.
        let mut run = left_an_engine();
        assert_eq!(run.tick(), [Action::Ask]);
        assert_stops_leaving_an_engine(run);
        // A server that ended before it said anything changes nothing.
        let mut run = left_an_engine();
        run.tick();
        run.started(8);
        run.asked(line(8, HealthState::Starting, false));
        run.on(Event::Ended(End::Status(1)));
        assert_stops_leaving_an_engine(run);
        // Nor does a start that failed.
        let mut run = left_an_engine();
        run.tick();
        run.on(Event::Answer(Answer::Nobody));
        run.on(Event::NotStarted("gone".into()));
        assert_stops_leaving_an_engine(run);
        // The watched one that it killed left its engine.
        let mut run = Run::watching(OUTLIVES, Some(7));
        run.frozen(12);
        run.on(Event::Killed(Delivery::Sent));
        run.asked(Answer::Nobody);
        assert_stops_leaving_an_engine(run);
    }

    #[test]
    fn a_stop_right_after_the_kill_of_a_watched_server_ends_as_one_with_no_server() {
        let mut run = Run::watching(OUTLIVES, Some(7));
        run.frozen(12);
        run.on(Event::Killed(Delivery::Sent));
        assert_stops_leaving_an_engine(run);
    }

    #[test]
    fn a_stop_with_no_server_ends_with_0_when_no_engine_was_left() {
        // A ready server that says nothing of an engine that goes on.
        let mut run = left_an_engine();
        run.tick();
        run.started(8);
        run.asked(line(8, HealthState::Ready, false));
        run.on(Event::Ended(End::Status(1)));
        assert_stops_with_0(run);
        // A watched server that was stopping took its engine with it.
        let mut run = Run::watching(OUTLIVES, Some(7));
        run.asked(line(7, HealthState::Stopping, false));
        run.asked(Answer::Nobody);
        run.on(Event::Started(8));
        run.on(Event::Ended(End::Status(1)));
        assert_stops_with_0(run);
    }

    #[test]
    fn a_frozen_server_is_not_killed_while_the_guard_is_stopping() {
        let mut run = Run::running(OUTLIVES);
        run.frozen(11);
        assert_eq!(run.tick(), [Action::Ask]);
        run.on(Event::Stop);
        run.now += TIMINGS.ask_limit;
        assert_eq!(run.on(Event::Answer(Answer::Unanswered)), []);
        let actions = run.tick();
        assert_eq!(does(&actions), [Action::Exit(1)]);
    }

    #[test]
    fn a_question_that_ran_into_its_limit_is_told_apart_from_the_other_failures() {
        assert_eq!(Answer::from(QueryOutcome::Timeout), Answer::Unanswered);
        assert_eq!(
            Answer::from(QueryOutcome::InvalidResponse("x".into())),
            Answer::Silent
        );
        assert_eq!(
            Answer::from(QueryOutcome::ConnectError("x".into())),
            Answer::Silent
        );
    }

    fn parsed(args: &[&str]) -> Result<Parsed, String> {
        parse(args.iter().map(OsString::from).collect())
    }

    #[test]
    fn arguments_of_the_guard_and_of_serve() {
        let Ok(Parsed::Run(o)) = parsed(&[
            "--runtime-dir=/r",
            "--health-socket",
            "/h",
            "--",
            "--engine-arg",
            "--runtime-dir",
            "--engine-arg",
            "--health-socket=/x",
            "--listen",
            "--help",
            "--",
        ]) else {
            panic!("not parsed");
        };
        assert_eq!(o.runtime_dir, Some(PathBuf::from("/r")));
        assert_eq!(o.health_socket, Some(PathBuf::from("/h")));
        assert_eq!(
            o.serve_args,
            [
                "--engine-arg",
                "--runtime-dir",
                "--engine-arg",
                "--health-socket=/x",
                "--listen",
                "--help",
                "--"
            ]
        );
        assert!(matches!(parsed(&["-h"]), Ok(Parsed::Help)));
        for bad in [
            &["x"][..],
            &["--listen", "a"],
            &["--runtime-dir"],
            &["--help=1"],
        ] {
            assert!(parsed(bad).is_err(), "{bad:?}");
        }
        for option in ["--runtime-dir", "--health-socket"] {
            for form in [
                vec![option.to_owned(), "/x".to_owned()],
                vec![format!("{option}=/x")],
            ] {
                let mut args = vec!["--".to_owned(), "--no-spawn-engine".to_owned()];
                args.extend(form);
                let args: Vec<&str> = args.iter().map(String::as_str).collect();
                let Err(error) = parsed(&args) else {
                    panic!("{args:?} was taken");
                };
                assert_eq!(
                    error,
                    format!("{option} goes before `--`, as an option of the guard")
                );
            }
        }
    }

    #[test]
    fn after_an_update_the_program_is_the_new_file_at_the_same_path() {
        let dir = tempfile::tempdir().unwrap();
        let program = dir.path().join("tickbrew");
        let marked = dir.path().join("tickbrew (deleted)");
        assert_eq!(program_path(marked.clone()), program);
        assert_eq!(program_path(program.clone()), program);
        std::fs::write(&marked, "").unwrap();
        assert_eq!(
            program_path(marked.clone()),
            marked,
            "a file with that very name"
        );
    }

    // The loop, with real processes and sockets and short timings.

    const SHORT: Timings = Timings {
        waits: &[Duration::from_millis(20), Duration::from_millis(40)],
        window: Duration::from_secs(60),
        ask_first: Duration::from_millis(20),
        ask_every: Duration::from_millis(40),
        ask_limit: Duration::from_millis(40),
        silence: Duration::from_millis(200),
        kill: Duration::from_millis(400),
        stop_limit: Duration::from_millis(300),
    };

    impl Stops for tokio::sync::mpsc::Receiver<()> {
        async fn next(&mut self) {
            self.recv().await;
        }
    }

    fn shell(script: &str) -> std::io::Result<Command> {
        let mut command = Command::new("/bin/sh");
        command.args(["-c", script]).stdin(Stdio::null());
        Ok(command)
    }

    /// Runs the loop with `timings`, calling `tell` with every line and the sender of stop requests.
    fn looped_with(
        timings: Timings,
        socket: &Path,
        command: impl FnMut() -> std::io::Result<Command>,
        mut tell: impl FnMut(&str, &tokio::sync::mpsc::Sender<()>),
    ) -> (i32, Vec<String>) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let lines = Rc::new(RefCell::new(Vec::new()));
        let sink = Rc::clone(&lines);
        let code = runtime.block_on(async {
            let (stop, mut stops) = tokio::sync::mpsc::channel(4);
            let decision = Decision::new(timings, socket);
            let run = supervise(
                decision,
                socket.to_path_buf(),
                command,
                &mut stops,
                |line| {
                    sink.borrow_mut().push(line.to_owned());
                    tell(line, &stop);
                },
            );
            tokio::time::timeout(secs(20), run)
                .await
                .expect("the loop ends")
                .unwrap()
        });
        let lines = lines.borrow().clone();
        (code, lines)
    }

    /// Runs the loop, calling `tell` with every line and the sender of stop requests.
    fn looped(
        socket: &Path,
        command: impl FnMut() -> std::io::Result<Command>,
        tell: impl FnMut(&str, &tokio::sync::mpsc::Sender<()>),
    ) -> (i32, Vec<String>) {
        looped_with(SHORT, socket, command, tell)
    }

    #[test]
    fn the_loop_starts_again_reaps_and_stops_on_status_2() {
        let dir = tempfile::tempdir().unwrap();
        let starts = AtomicUsize::new(0);
        let began = Instant::now();
        let (code, lines) = looped(
            &dir.path().join("health.sock"),
            || match starts.fetch_add(1, Ordering::SeqCst) {
                0 => shell("exit 1"),
                1 => shell("kill -KILL $$"),
                2 => Err(std::io::Error::other("gone")),
                3 => shell("exit 1"),
                _ => shell("exit 2"),
            },
            |_, _| {},
        );
        assert_eq!(code, 2, "{lines:?}");
        assert_eq!(starts.load(Ordering::SeqCst), 5);
        assert!(began.elapsed() >= Duration::from_millis(20 + 40 + 40 + 40));
        assert_eq!(
            lines
                .iter()
                .filter(|l| l.contains("cannot start the server (gone)"))
                .count(),
            1,
            "{lines:?}"
        );
    }

    #[test]
    fn the_loop_watches_a_frozen_listener_and_starts_when_it_is_gone() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("health.sock");
        let mut listener = Some(UnixListener::bind(&socket).unwrap());
        let starts = AtomicUsize::new(0);
        let (code, lines) = looped(
            &socket,
            || {
                starts.fetch_add(1, Ordering::SeqCst);
                shell("exit 0")
            },
            |line, _| {
                if line.contains("has not answered") {
                    assert_eq!(starts.load(Ordering::SeqCst), 0);
                    listener.take();
                }
            },
        );
        assert_eq!(code, 0, "{lines:?}");
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        assert!(
            lines[0].contains("does not answer; watching it"),
            "{lines:?}"
        );
        assert!(lines[1].contains("has not answered"), "{lines:?}");
        assert!(lines[2].contains("is gone"), "{lines:?}");
    }

    fn wait_for_file(path: &Path, limit: Duration) {
        let deadline = Instant::now() + limit;
        while !path.exists() {
            assert!(
                Instant::now() < deadline,
                "marker {} did not appear within {limit:?}",
                path.display()
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn the_loop_leaves_a_server_that_ignores_the_stop_and_never_kills_it() {
        let dir = tempfile::tempdir().unwrap();
        let ready = dir.path().join("ready");
        let script = format!("trap '' TERM; : > '{}'; exec sleep 20", ready.display());
        let mut asked = None;
        let mut pid = 0_u32;
        let (code, lines) = looped(
            &dir.path().join("health.sock"),
            || shell(&script),
            |line, stop| {
                if let Some(rest) = line.strip_prefix("started the server (process ") {
                    pid = rest.trim_end_matches(')').parse().unwrap();
                    // Wait until the shell has installed its SIGTERM trap.
                    wait_for_file(&ready, Duration::from_secs(5));
                    asked = Some(Instant::now());
                    stop.try_send(()).unwrap();
                }
            },
        );
        let elapsed = asked.expect("stop was requested").elapsed();
        let process = Pid::from_raw(i32::try_from(pid).unwrap()).unwrap();
        // Time for a wrong SIGKILL to take effect. A signal to a zombie succeeds, so `waitpid` is the proof.
        std::thread::sleep(Duration::from_millis(200));
        let ended =
            rustix::process::waitpid(Some(process), rustix::process::WaitOptions::NOHANG).unwrap();
        if ended.is_none() {
            let _ = kill_process(process, Signal::KILL);
            let _ = rustix::process::waitpid(Some(process), rustix::process::WaitOptions::empty());
        }
        assert!(ended.is_none(), "it was not killed: {ended:?} {lines:?}");
        assert_eq!(code, 1, "{lines:?}");
        assert!(
            elapsed >= SHORT.stop_limit,
            "ended after {elapsed:?} (limit {:?}); {lines:?}",
            SHORT.stop_limit
        );
        assert!(
            lines
                .last()
                .unwrap()
                .ends_with(&format!("(process {pid}) is left running"))
        );
    }

    #[test]
    fn the_loop_ends_with_0_when_the_server_obeys_the_stop() {
        let dir = tempfile::tempdir().unwrap();
        let ready = dir.path().join("ready");
        let script = format!(
            "trap 'kill $!; exit 0' TERM; sleep 20 & : > '{}'; wait $!",
            ready.display()
        );
        let (code, lines) = looped(
            &dir.path().join("health.sock"),
            || shell(&script),
            |line, stop| {
                if line.starts_with("started the server") {
                    wait_for_file(&ready, Duration::from_secs(5));
                    stop.try_send(()).unwrap();
                }
            },
        );
        assert_eq!(code, 0, "{lines:?}");
        assert!(
            lines.last().unwrap().starts_with("stopping the server"),
            "{lines:?}"
        );
    }

    #[test]
    fn the_loop_ends_with_1_when_the_server_dies_of_the_stop() {
        let dir = tempfile::tempdir().unwrap();
        let (code, lines) = looped(
            &dir.path().join("health.sock"),
            || shell("exec sleep 20"),
            |line, stop| {
                if line.starts_with("started the server") {
                    stop.try_send(()).unwrap();
                }
            },
        );
        assert_eq!(code, 1, "{lines:?}");
        assert_eq!(
            lines.last().unwrap(),
            &format!("the server ended by signal 15; {LEFT}")
        );
    }

    #[test]
    fn a_server_that_had_ended_is_not_signaled_and_its_end_is_still_to_be_taken() {
        let mut child = shell("exit 7").unwrap().spawn().unwrap();
        let pid = Pid::from_child(&child);
        // Waits for the end without taking it.
        waitid(
            WaitId::Pid(pid),
            WaitIdOptions::EXITED | WaitIdOptions::NOWAIT,
        )
        .unwrap();
        assert_eq!(kill_child(&child), Delivery::Ended);
        assert_eq!(child.try_wait().unwrap().and_then(|s| s.code()), Some(7));
    }

    #[test]
    fn the_loop_leaves_the_server_on_a_second_stop_before_the_limit() {
        let dir = tempfile::tempdir().unwrap();
        let ready = dir.path().join("ready");
        let script = format!("trap '' TERM; : > '{}'; exec sleep 20", ready.display());
        let timings = Timings {
            stop_limit: Duration::from_secs(5),
            ..SHORT
        };
        let mut asked = None;
        let mut pid = 0_u32;
        let (code, lines) = looped_with(
            timings,
            &dir.path().join("health.sock"),
            || shell(&script),
            |line, stop| {
                if let Some(rest) = line.strip_prefix("started the server (process ") {
                    pid = rest.trim_end_matches(')').parse().unwrap();
                    // Wait until the shell has installed its SIGTERM trap.
                    wait_for_file(&ready, Duration::from_secs(5));
                    asked = Some(Instant::now());
                    stop.try_send(()).unwrap();
                } else if line.starts_with("stopping the server") {
                    stop.try_send(()).unwrap();
                }
            },
        );
        let elapsed = asked.expect("stop was requested").elapsed();
        let process = Pid::from_raw(i32::try_from(pid).unwrap()).unwrap();
        // Time for a wrong SIGKILL to take effect. A signal to a zombie succeeds, so `waitpid` is the proof.
        std::thread::sleep(Duration::from_millis(200));
        let ended =
            rustix::process::waitpid(Some(process), rustix::process::WaitOptions::NOHANG).unwrap();
        if ended.is_none() {
            let _ = kill_process(process, Signal::KILL);
            let _ = rustix::process::waitpid(Some(process), rustix::process::WaitOptions::empty());
        }
        assert!(ended.is_none(), "it was not killed: {ended:?} {lines:?}");
        assert_eq!(code, 1, "{lines:?}");
        assert!(
            elapsed < timings.stop_limit / 2,
            "ended after {elapsed:?} (limit {:?}); {lines:?}",
            timings.stop_limit
        );
        assert_eq!(
            lines.last().unwrap(),
            &format!("second stop signal; the server (process {pid}) is left running")
        );
    }

    #[test]
    fn the_loop_tells_the_servers_end_while_a_health_question_is_open() {
        use std::sync::{Arc, Mutex, mpsc};

        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("health.sock");
        let trigger = dir.path().join("trigger.fifo");
        rustix::fs::mknodat(
            rustix::fs::CWD,
            &trigger,
            rustix::fs::FileType::Fifo,
            rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
            0,
        )
        .unwrap();

        let timings = Timings {
            ask_limit: Duration::from_secs(3),
            ..SHORT
        };
        let accepted_at = Arc::new(Mutex::new(None::<Instant>));
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let mut release_rx = Some(release_rx);
        let mut listener_thread = None;
        let mut told_at = None;
        let script = format!("timeout 30 cat '{}' >/dev/null; exit 1", trigger.display());

        let (code, lines) = looped_with(
            timings,
            &socket,
            || shell(&script),
            |line, stop| {
                if line.starts_with("started the server") && listener_thread.is_none() {
                    let listener = UnixListener::bind(&socket).unwrap();
                    let accepted_at = Arc::clone(&accepted_at);
                    let trigger = trigger.clone();
                    let release_rx = release_rx.take().unwrap();
                    listener_thread = Some(std::thread::spawn(move || {
                        let (_stream, _) = listener.accept().unwrap();
                        *accepted_at.lock().unwrap() = Some(Instant::now());
                        // Unblock the child so it exits with 1 while the question stays open.
                        let _ = std::fs::OpenOptions::new().write(true).open(&trigger);
                        // Hold the accepted connection open without writing until the loop ends.
                        let _ = release_rx.recv();
                    }));
                } else if line.contains("ended with status 1") {
                    told_at = Some(Instant::now());
                    stop.try_send(()).unwrap();
                }
            },
        );
        drop(release_tx);
        listener_thread
            .expect("listener started")
            .join()
            .expect("listener joined");

        assert_eq!(code, 0, "{lines:?}");
        let accepted = accepted_at
            .lock()
            .unwrap()
            .expect("health question was accepted");
        let told = told_at.expect("child end was told");
        let elapsed = told.saturating_duration_since(accepted);
        assert!(
            elapsed < timings.ask_limit / 2,
            "end told after {elapsed:?} (limit {:?}); {lines:?}",
            timings.ask_limit
        );
        assert!(
            lines.iter().any(|l| l.contains("ended with status 1")),
            "{lines:?}"
        );
        assert!(
            lines.iter().all(|l| !l.contains("has not answered")),
            "{lines:?}"
        );
    }

    #[test]
    fn starting_answers_for_more_than_90_seconds_tell_no_silence() {
        let starting = Answer::from(QueryOutcome::Valid(tickbrew::health::HealthLine {
            state: HealthState::Starting,
            pid: 7,
            since: 0,
            doing: Some("starting the engine".into()),
            engine_outlives: false,
            raw: String::new(),
        }));
        assert_eq!(
            starting,
            Answer::Health {
                state: HealthState::Starting,
                pid: 7,
                outlives: false
            }
        );
        let mut run = Run::new();
        run.begin();
        run.started(7);
        let lines = keep_asking(&mut run, starting, secs(120));
        assert!(lines.is_empty(), "{lines:?}");
        assert_eq!(run.at(), secs(120));
    }

    #[test]
    fn the_loop_retries_a_program_that_cannot_be_created_three_times_and_then_starts() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("does-not-exist");
        let attempts = RefCell::new(Vec::new());
        let (code, lines) = looped(
            &dir.path().join("health.sock"),
            || {
                let mut log = attempts.borrow_mut();
                log.push(Instant::now());
                if log.len() <= 3 {
                    Ok(Command::new(&missing))
                } else {
                    shell("exit 0")
                }
            },
            |_, _| {},
        );
        let attempts = attempts.into_inner();
        assert_eq!(code, 0, "{lines:?}");
        assert_eq!(attempts.len(), 4, "3 failures then 1 start");
        assert!(
            attempts[1].duration_since(attempts[0]) >= SHORT.waits[0],
            "first wait {:?} < {:?}",
            attempts[1].duration_since(attempts[0]),
            SHORT.waits[0]
        );
        assert!(
            attempts[2].duration_since(attempts[1]) >= SHORT.waits[1],
            "second wait {:?} < {:?}",
            attempts[2].duration_since(attempts[1]),
            SHORT.waits[1]
        );
        assert!(
            attempts[3].duration_since(attempts[2]) >= SHORT.waits[1],
            "third wait {:?} < {:?}",
            attempts[3].duration_since(attempts[2]),
            SHORT.waits[1]
        );
        assert_eq!(
            lines
                .iter()
                .filter(|l| l.starts_with("cannot start the server"))
                .count(),
            1,
            "{lines:?}"
        );
        assert!(lines[0].starts_with("cannot start the server"), "{lines:?}");
        assert!(
            lines[1].starts_with("started the server (process "),
            "{lines:?}"
        );
        assert_eq!(lines[2], "the server ended with status 0; stopping");
        assert_eq!(lines.len(), 3, "{lines:?}");
    }

    /// Frozen servers: small real processes that answer the health socket and are stopped with SIGSTOP.
    #[cfg(target_os = "linux")]
    mod frozen {
        use super::*;

        const FROZEN: Timings = Timings {
            waits: &[Duration::from_millis(20), Duration::from_millis(40)],
            window: Duration::from_secs(60),
            ask_first: Duration::from_millis(50),
            ask_every: Duration::from_millis(200),
            ask_limit: Duration::from_millis(200),
            silence: Duration::from_millis(600),
            kill: Duration::from_millis(1200),
            stop_limit: Duration::from_millis(300),
        };

        const HELPER_SOCKET: &str = "TICKBREW_TEST_HEALTH_SOCKET";
        const HELPER_PID: &str = "TICKBREW_TEST_HEALTH_PID";
        const HELPER_MARK: &str = "TICKBREW_TEST_HEALTH_MARK";

        /// Not a test: the health socket of a server whose engine outlives it, when [`helper`] runs this test
        /// program as that process. Its line names its own process, or the one it is told to. Its socket is at
        /// its path only once it listens. After a line it has written, it makes the file it is told to.
        #[test]
        fn helper_health_server() {
            let Some(socket) = std::env::var_os(HELPER_SOCKET) else {
                return;
            };
            let pid = std::env::var(HELPER_PID)
                .map_or_else(|_| std::process::id(), |pid| pid.parse().unwrap());
            // Never left behind, stopped or not: killed when the thread of the test that started it ends.
            rustix::process::set_parent_process_death_signal(Some(Signal::KILL)).unwrap();
            std::thread::spawn(|| {
                std::thread::sleep(secs(60));
                std::process::exit(3);
            });
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let mark = std::env::var_os(HELPER_MARK);
            runtime.block_on(async {
                let socket_at = tokio::net::UnixSocket::new_stream().unwrap();
                let mut bound = socket.clone();
                bound.push(".new");
                socket_at.bind(Path::new(&bound)).unwrap();
                // A short queue, so that a test can fill it.
                let listener = socket_at.listen(4).unwrap();
                std::fs::rename(&bound, &socket).unwrap();
                let line = format!(
                    "{{\"state\":\"ready\",\"pid\":{pid},\"since\":1,\"engine_outlives\":true}}\n"
                );
                loop {
                    let (stream, _) = listener.accept().await.unwrap();
                    let _ = stream.writable().await;
                    let written = stream.try_write(line.as_bytes());
                    drop(stream);
                    if let (Ok(_), Some(mark)) = (written, &mark) {
                        std::fs::write(mark, b"").unwrap();
                    }
                }
            });
        }

        fn helper(socket: &Path, named: Option<u32>) -> Command {
            let mut command = Command::new(std::env::current_exe().unwrap());
            command
                .args(["--exact", "guard::tests::frozen::helper_health_server"])
                .env(HELPER_SOCKET, socket)
                .stdin(Stdio::null())
                .stdout(Stdio::null());
            if let Some(pid) = named {
                command.env(HELPER_PID, pid.to_string());
            }
            command
        }

        /// Killed when dropped.
        struct Running(Child);

        impl Drop for Running {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }

        fn wait_answers(socket: &Path) {
            let deadline = Instant::now() + secs(10);
            while std::os::unix::net::UnixStream::connect(socket).is_err() {
                assert!(Instant::now() < deadline, "no helper on {socket:?}");
                std::thread::sleep(Duration::from_millis(5));
            }
        }

        /// Connects until the queue of the socket is full, and keeps the connections.
        fn fill_queue(socket: &Path) -> Vec<tokio::net::UnixStream> {
            std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        let runtime = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .unwrap();
                        runtime.block_on(async {
                            let mut held = Vec::new();
                            loop {
                                match tokio::net::UnixStream::connect(socket).await {
                                    Ok(stream) => held.push(stream),
                                    Err(e) => {
                                        assert_eq!(e.kind(), std::io::ErrorKind::WouldBlock, "{e}");
                                        return held;
                                    }
                                }
                                assert!(held.len() < 64, "the queue never filled");
                            }
                        })
                    })
                    .join()
                    .unwrap()
            })
        }

        fn ended_by(child: &mut Child) -> Option<i32> {
            let deadline = Instant::now() + secs(10);
            loop {
                if let Some(status) = child.try_wait().unwrap() {
                    return status.signal();
                }
                assert!(Instant::now() < deadline, "it did not end");
                std::thread::sleep(Duration::from_millis(5));
            }
        }

        fn stopped(pid: u32) -> bool {
            std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
                stat.rsplit(')')
                    .next()
                    .unwrap()
                    .trim_start()
                    .starts_with('T')
            })
        }

        #[test]
        fn the_loop_kills_a_frozen_watched_server_through_the_handle_it_took_while_it_answered() {
            for full_queue in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let socket = dir.path().join("health.sock");
                let mut server = Running(helper(&socket, None).spawn().unwrap());
                wait_answers(&socket);
                let pid = server.0.id();
                let mut queued = Vec::new();
                let starts = AtomicUsize::new(0);
                let (code, lines) = looped_with(
                    FROZEN,
                    &socket,
                    || {
                        starts.fetch_add(1, Ordering::SeqCst);
                        shell("exit 0")
                    },
                    |line, stop| {
                        if line.contains("watching it") {
                            // The handle was taken by the question that found it.
                            kill_process(Pid::from_child(&server.0), Signal::STOP).unwrap();
                            if full_queue {
                                queued = fill_queue(&socket);
                            }
                        } else if line.contains("it is not killed") {
                            // So that a wrong decision ends the test and not only the limit of the loop.
                            stop.try_send(()).unwrap();
                        }
                    },
                );
                assert_eq!(code, 0, "full queue {full_queue}: {lines:?}");
                assert_eq!(
                    lines[1..4],
                    [
                        format!(
                            "the server (process {pid}) has not answered for 600ms; it is killed after \
                             1200ms without an answer"
                        ),
                        format!(
                            "killed the server (process {pid}) after 1200ms without an answer; its engine \
                             goes on"
                        ),
                        "the watched server is gone; starting one in 20ms".to_owned(),
                    ],
                    "{lines:?}"
                );
                assert_eq!(ended_by(&mut server.0), Some(9), "{lines:?}");
                assert_eq!(starts.load(Ordering::SeqCst), 1);
            }
        }

        #[test]
        fn the_loop_never_kills_a_watched_server_whose_handle_cannot_be_had() {
            let dir = tempfile::tempdir().unwrap();
            let socket = dir.path().join("health.sock");
            // The line names a process that is not the listener: there is no handle of the one it names.
            let mut named = Running(Command::new("sleep").arg("60").spawn().unwrap());
            let mut server = Running(helper(&socket, Some(named.0.id())).spawn().unwrap());
            wait_answers(&socket);
            let pid = server.0.id();
            let mut ender = None;
            let (code, lines) = looped_with(
                FROZEN,
                &socket,
                || shell("exit 0"),
                |line, _| {
                    if line.contains("watching it") {
                        kill_process(Pid::from_child(&server.0), Signal::STOP).unwrap();
                    } else if line.contains("has not answered") {
                        ender = Some(std::thread::spawn(move || {
                            // Long past the silence that kills.
                            std::thread::sleep(FROZEN.kill * 2);
                            let still = stopped(pid);
                            let process = Pid::from_raw(i32::try_from(pid).unwrap()).unwrap();
                            kill_process(process, Signal::KILL).unwrap();
                            still
                        }));
                    }
                },
            );
            assert!(
                ender.expect("the silence was told").join().unwrap(),
                "the server was still there: {lines:?}"
            );
            assert_eq!(code, 0, "{lines:?}");
            assert!(lines[1].ends_with("it is not killed"), "{lines:?}");
            assert!(lines.iter().all(|l| !l.contains("killed the")), "{lines:?}");
            assert!(lines[2].contains("is gone; starting one"), "{lines:?}");
            assert!(named.0.try_wait().unwrap().is_none(), "nothing signaled it");
            assert_eq!(ended_by(&mut server.0), Some(9));
        }

        /// How many handles of the process `pid` this program holds.
        fn handles_of(pid: u32) -> usize {
            let named = format!("Pid:\t{pid}");
            std::fs::read_dir("/proc/self/fdinfo")
                .unwrap()
                .flatten()
                .filter(|fd| {
                    std::fs::read_to_string(fd.path())
                        .is_ok_and(|info| info.lines().any(|line| line == named))
                })
                .count()
        }

        #[test]
        fn the_loop_lets_go_of_the_handle_of_a_watched_server_when_nobody_listens() {
            let dir = tempfile::tempdir().unwrap();
            let socket = dir.path().join("health.sock");
            let server = Running(helper(&socket, None).spawn().unwrap());
            wait_answers(&socket);
            let pid = server.0.id();
            let mut held = Vec::new();
            let (code, lines) = looped_with(
                FROZEN,
                &socket,
                || shell("exit 0"),
                |line, _| {
                    if line.contains("watching it") {
                        held.push(handles_of(pid));
                        // Nobody listens there any more, with the process still there.
                        std::fs::remove_file(&socket).unwrap();
                    } else if line.starts_with("started the server") {
                        held.push(handles_of(pid));
                    }
                },
            );
            assert_eq!(code, 0, "{lines:?}");
            assert_eq!(held, [1, 0], "{lines:?}");
        }

        #[test]
        fn the_loop_lets_go_of_the_handle_of_a_watched_server_that_ended() {
            let dir = tempfile::tempdir().unwrap();
            let socket = dir.path().join("health.sock");
            let mark = dir.path().join("answered");
            let mut first = Running(helper(&socket, None).spawn().unwrap());
            wait_answers(&socket);
            let pid = first.0.id();
            let mut second = None;
            let mut freezer = None;
            let (code, lines) = looped_with(
                FROZEN,
                &socket,
                || shell("exit 0"),
                |line, stop| {
                    if line.contains("watching it") {
                        // Before the next question another server is on the socket, and its line names the
                        // number of the first: no handle of that process can be taken from it.
                        first.0.kill().unwrap();
                        first.0.wait().unwrap();
                        std::fs::remove_file(&socket).unwrap();
                        let mut command = helper(&socket, Some(pid));
                        command.env(HELPER_MARK, &mark);
                        let child = command.spawn().unwrap();
                        let process = Pid::from_child(&child);
                        second = Some(Running(child));
                        wait_for_file(&socket, secs(10));
                        let mark = mark.clone();
                        freezer = Some(std::thread::spawn(move || {
                            wait_for_file(&mark, secs(10));
                            kill_process(process, Signal::STOP).unwrap();
                        }));
                    } else if line.ends_with("it is not killed") || line.contains("had ended") {
                        stop.try_send(()).unwrap();
                    }
                },
            );
            freezer.expect("it was watched").join().unwrap();
            assert_eq!(code, 0, "{lines:?}");
            assert_eq!(
                lines[1..],
                [
                    format!(
                        "the server (process {pid}) has not answered for 600ms; it is not killed"
                    ),
                    "stopping; the server that was only watched is left running".to_owned(),
                ],
                "{lines:?}"
            );
            let second = &mut second.expect("it was started").0;
            assert!(second.try_wait().unwrap().is_none(), "{lines:?}");
        }

        #[test]
        fn the_loop_kills_and_replaces_a_server_frozen_right_after_its_first_line() {
            let dir = tempfile::tempdir().unwrap();
            let socket = dir.path().join("health.sock");
            let mark = dir.path().join("answered");
            let timings = Timings {
                ask_first: Duration::from_millis(50),
                ask_every: Duration::from_secs(2),
                ask_limit: Duration::from_millis(500),
                silence: Duration::from_millis(500),
                kill: Duration::from_secs(1),
                ..FROZEN
            };
            let starts = AtomicUsize::new(0);
            let mut freezer = None;
            let mut pid = 0;
            let (code, lines) = looped_with(
                timings,
                &socket,
                || match starts.fetch_add(1, Ordering::SeqCst) {
                    0 => {
                        let mut command = helper(&socket, None);
                        command.env(HELPER_MARK, &mark);
                        Ok(command)
                    }
                    _ => shell("exit 0"),
                },
                |line, stop| {
                    if let Some(rest) = line.strip_prefix("started the server (process ")
                        && freezer.is_none()
                    {
                        pid = rest.trim_end_matches(')').parse().unwrap();
                        let process = Pid::from_raw(pid).unwrap();
                        let mark = mark.clone();
                        let started = Instant::now();
                        freezer = Some(std::thread::spawn(move || {
                            // Only the guard connects to it: freeze right after its first line.
                            wait_for_file(&mark, secs(10));
                            let seen = started.elapsed();
                            kill_process(process, Signal::STOP).unwrap();
                            seen
                        }));
                    } else if line.contains("it is not killed") {
                        let _ = kill_process(Pid::from_raw(pid).unwrap(), Signal::KILL);
                        stop.try_send(()).unwrap();
                    }
                },
            );
            let seen = freezer.expect("it started").join().unwrap();
            assert!(
                seen < timings.ask_every,
                "first line read after {seen:?}, expected before ask_every {:?}",
                timings.ask_every
            );
            assert_eq!(code, 0, "{lines:?}");
            assert!(
                lines.contains(&format!(
                    "killed the server (process {pid}) after 1s without an answer; its engine goes on"
                )),
                "{lines:?}"
            );
            assert!(
                lines.contains(
                    &"the server ended by signal 9; starting it again in 20ms".to_owned()
                ),
                "{lines:?}"
            );
            assert_eq!(starts.load(Ordering::SeqCst), 2);
        }

        #[test]
        fn the_loop_kills_its_own_frozen_server_and_takes_its_end_as_any_other() {
            let dir = tempfile::tempdir().unwrap();
            let socket = dir.path().join("health.sock");
            let mark = dir.path().join("answered");
            let starts = AtomicUsize::new(0);
            let mut freezer = None;
            let mut pid = 0;
            let (code, lines) = looped_with(
                FROZEN,
                &socket,
                || match starts.fetch_add(1, Ordering::SeqCst) {
                    0 => {
                        let mut command = helper(&socket, None);
                        command.env(HELPER_MARK, &mark);
                        Ok(command)
                    }
                    _ => shell("exit 0"),
                },
                |line, stop| {
                    if let Some(rest) = line.strip_prefix("started the server (process ")
                        && freezer.is_none()
                    {
                        pid = rest.trim_end_matches(')').parse().unwrap();
                        let process = Pid::from_raw(pid).unwrap();
                        let mark = mark.clone();
                        freezer = Some(std::thread::spawn(move || {
                            // Only the guard connects to it: it has its line before it freezes.
                            wait_for_file(&mark, secs(10));
                            kill_process(process, Signal::STOP).unwrap();
                        }));
                    } else if line.contains("it is not killed") {
                        let _ = kill_process(Pid::from_raw(pid).unwrap(), Signal::KILL);
                        stop.try_send(()).unwrap();
                    }
                },
            );
            freezer.expect("it started").join().unwrap();
            assert_eq!(code, 0, "{lines:?}");
            assert!(
                lines.contains(&format!(
                    "killed the server (process {pid}) after 1200ms without an answer; its engine goes on"
                )),
                "{lines:?}"
            );
            assert!(
                lines.contains(
                    &"the server ended by signal 9; starting it again in 20ms".to_owned()
                ),
                "{lines:?}"
            );
            assert_eq!(starts.load(Ordering::SeqCst), 2);
        }
    }
}
