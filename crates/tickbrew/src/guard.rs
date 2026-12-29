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
use rustix::process::{Pid, Signal, kill_process};
use tickbrew::{
    engine_supervisor::{DEFAULT_POLICY, counts_within, wait_after_end},
    health::{
        DEFAULT_HEALTH_SOCKET_NAME, HEALTH_QUERY_TIMEOUT, HealthState, QueryOutcome,
        check_existing_socket_type, default_runtime_dir, lock_file, lock_path_for, query,
        split_option,
    },
};

use crate::serve::{
    ShutdownSignals, classify_permanent_or_io, classify_transient_or_permanent_io, private_dir,
    program_path,
};

const USAGE: &str =
    "usage: tickbrew guard [--runtime-dir <dir>] [--health-socket <path>] [-- <arguments of serve>]

Keep one `tickbrew serve` running: start it again after 1, 5 and 30 s and then every 60 s. A server that already
answers is watched and not duplicated; one that does not answer is told and not killed.

options:
  --runtime-dir <dir>     runtime directory, passed to serve (default $XDG_RUNTIME_DIR/tickbrew or
                          /tmp/tickbrew-<uid>)
  --health-socket <path>  health socket, passed to serve (default <runtime-dir>/health.sock)
  -h, --help              show this help

The arguments after `--` go to serve (see `tickbrew serve --help`), except the two options above.

exit codes:
  0 asked to stop, or the server ended with 0
  1 another guard watches the health socket, or the server did not end in time and is left running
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
    /// How often the health is asked, from the start of a question, and the limit of the whole question.
    ask_every: Duration,
    ask_limit: Duration,
    /// How long without an answer before it is told.
    silence: Duration,
    /// How long a server asked to stop is waited for.
    stop_limit: Duration,
}

/// The only timings of the program; tests use shorter ones.
const TIMINGS: Timings = Timings {
    waits: DEFAULT_POLICY.waits,
    window: DEFAULT_POLICY.window,
    ask_every: Duration::from_secs(5),
    ask_limit: HEALTH_QUERY_TIMEOUT,
    silence: Duration::from_secs(30),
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
    /// Somebody listens, or may, and no health line came.
    Silent,
    Health {
        ready: bool,
        pid: u32,
    },
}

impl From<QueryOutcome> for Answer {
    fn from(outcome: QueryOutcome) -> Self {
        match outcome {
            QueryOutcome::NoListener => Self::Nobody,
            QueryOutcome::Valid(line) => Self::Health {
                ready: line.state == HealthState::Ready,
                pid: line.pid,
            },
            QueryOutcome::Timeout
            | QueryOutcome::InvalidResponse(_)
            | QueryOutcome::ConnectError(_) => Self::Silent,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Event {
    Started(u32),
    NotStarted(String),
    Ended(End),
    Answer(Answer),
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
    Tell(String),
    Exit(i32),
}

#[derive(Debug, Clone, Copy)]
enum Phase {
    /// A question before a start is in course.
    Asking,
    /// Our own server is alive.
    Running { pid: u32 },
    /// The wait before the next question and start.
    Waiting { until: Instant },
    /// Somebody else's server, or one of a guard that died, holds the health socket.
    Watching { pid: Option<u32> },
    /// Our own server was sent SIGTERM.
    Stopping { pid: u32, until: Instant },
}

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
    /// Since when no health line came from the server.
    unanswered_since: Option<Instant>,
    told_silent: bool,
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
            unanswered_since: None,
            told_silent: false,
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
            Event::Tick => self.tick(now, &mut out),
            Event::Stop => self.stop(now, &mut out),
        }
        out
    }

    fn started(&mut self, pid: u32, now: Instant, out: &mut Vec<Action>) {
        if !self.quiet {
            out.push(Action::Tell(format!("started the server (process {pid})")));
        }
        self.phase = Phase::Running { pid };
        self.heard();
        self.unanswered_since = Some(now);
        self.opened = false;
        self.next_ask = Some(now + self.timings.ask_every);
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
        self.unanswered_since = None;
        self.told_silent = false;
    }

    /// The server that is being asked, for a message.
    fn who(&self) -> String {
        match self.phase {
            Phase::Running { pid } | Phase::Watching { pid: Some(pid) } => {
                format!("the server (process {pid})")
            }
            _ => format!("the server on {}", self.socket.display()),
        }
    }

    fn answered(&mut self, answer: Answer, now: Instant, out: &mut Vec<Action>) {
        let asked = self.asked_at.take().unwrap_or(now);
        self.next_ask = Some(asked + self.timings.ask_every);
        match (self.phase, answer) {
            (Phase::Asking, Answer::Nobody) => {
                self.next_ask = None;
                out.push(Action::Start);
            }
            (Phase::Asking, _) => {
                self.heard();
                let listens = format!("a server already listens on {}", self.socket.display());
                let pid = match answer {
                    Answer::Health { pid, .. } => {
                        out.push(Action::Tell(format!(
                            "{listens} (process {pid}); watching it, starting nothing"
                        )));
                        Some(pid)
                    }
                    _ => {
                        self.unanswered_since = Some(asked);
                        out.push(Action::Tell(format!(
                            "{listens} and does not answer; watching it, starting nothing"
                        )));
                        None
                    }
                };
                self.phase = Phase::Watching { pid };
            }
            (Phase::Running { .. } | Phase::Watching { .. }, Answer::Health { ready, pid }) => {
                if let Phase::Watching { pid: watched } = &mut self.phase {
                    *watched = Some(pid);
                }
                if self.told_silent {
                    out.push(Action::Tell(format!("{} answers again", self.who())));
                }
                self.heard();
                self.opened = true;
                if ready && let Phase::Running { pid } = self.phase {
                    if self.quiet {
                        out.push(Action::Tell(format!("the server is ready (process {pid})")));
                    }
                    // It worked: the next end is news again.
                    self.quiet = false;
                    self.last_end = None;
                }
            }
            (Phase::Watching { .. }, Answer::Nobody) => {
                // Start our own at once, with the count of ends as it was.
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
                let since = *self.unanswered_since.get_or_insert(asked);
                // Judged only when an outcome arrives: a server that recovered since the last question
                // is never told.
                if !self.told_silent && now >= since + self.timings.silence {
                    self.tell_silence(out);
                }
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
        out.push(Action::Tell(format!(
            "{} {what} {}; it is not killed",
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
            Phase::Stopping { .. } => out.push(Action::Exit(0)),
            Phase::Running { .. } => {
                self.forget(out);
                self.heard();
                let how = match end {
                    End::Status(code) => format!("with status {code}"),
                    End::Signal(signal) => format!("by signal {signal}"),
                };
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
            Phase::Running { pid } => {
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
            Phase::Watching { .. } => {
                out.push(Action::Tell(
                    "stopping; the server that was only watched is left running".into(),
                ));
                out.push(Action::Exit(0));
            }
            Phase::Asking | Phase::Waiting { .. } => {
                out.push(Action::Tell("stopping".into()));
                out.push(Action::Exit(0));
            }
        }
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

/// The server's end if it has ended, reaping it.
fn reap(child: &mut Option<Child>) -> Option<End> {
    let status = child.as_mut()?.try_wait().ok()??;
    *child = None;
    Some(status.into())
}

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
    let limit = decision.timings.ask_limit;
    let mut child: Option<Child> = None;
    let mut question: Option<Pin<Box<dyn Future<Output = QueryOutcome>>>> = None;
    let mut actions = VecDeque::from(decision.begin(Instant::now()));
    loop {
        while let Some(action) = actions.pop_front() {
            match action {
                Action::Ask => {
                    let path = socket.clone();
                    question = Some(Box::pin(async move { query(&path, limit).await }));
                }
                Action::Forget => question = None,
                Action::Start => {
                    let event = match command().and_then(|mut c| c.spawn()) {
                        Ok(spawned) => {
                            let pid = spawned.id();
                            child = Some(spawned);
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
                Action::Tell(line) => tell(&line),
                Action::Exit(code) => return Ok(code),
            }
        }
        let due = decision.deadline();
        let event = tokio::select! {
            biased;
            () = stops.next() => Event::Stop,
            _ = children.recv() => match reap(&mut child) {
                Some(end) => Event::Ended(end),
                None => continue,
            },
            outcome = async { question.as_mut().expect("guarded").await }, if question.is_some() => {
                question = None;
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
        ready: true,
        pid: 7,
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
        assert_eq!(run.at(), secs(5));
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
        // Frozen: the question at 65 s is the first one without an answer.
        let lines = keep_asking(&mut run, Answer::Silent, secs(120));
        assert_eq!(
            lines,
            [(
                95,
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
        assert!(keep_asking(&mut run, Answer::Nobody, secs(25)).is_empty());
        // The server opens its socket at 26 s: the poll at 30 s is the first to find it.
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
        assert_eq!(run.on(Event::Ended(End::Signal(15))), [Action::Exit(0)]);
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
        ask_every: Duration::from_millis(40),
        ask_limit: Duration::from_millis(40),
        silence: Duration::from_millis(200),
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
        let (code, lines) = looped(
            &dir.path().join("health.sock"),
            || shell("exec sleep 20"),
            |line, stop| {
                if line.starts_with("started the server") {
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
            raw: String::new(),
        }));
        assert_eq!(
            starting,
            Answer::Health {
                ready: false,
                pid: 7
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
}
