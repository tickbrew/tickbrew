//! Supervision of the engine: restart policy, log rotation, socket ownership and lifecycle task. The engine
//! looked after is a child of this process or one that was already running and is taken back.

use std::{
    ffi::OsString,
    os::unix::{
        fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
        process::CommandExt,
    },
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::Context;
use rustix::process::{Pid, Signal, kill_process};
use tickbrew_engine::args::Args;
use tickbrew_gateway::engine_process::{
    EngineExit, EngineProcess, EngineProcessState, EngineProcessSupervisor, StartRefused,
    StartRequest,
};
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
};

use crate::{
    health::{is_locked, lock_path_for},
    process::{Delivery, ForeignProcess},
};

/// How long an engine asked to stop is waited for before it is killed.
pub const STOP_LIMIT: Duration = Duration::from_secs(15);
/// How long a killed engine is waited for before it is told as still running.
const KILL_LIMIT: Duration = Duration::from_secs(5);
/// How often an engine that is stopping is looked at.
const END_POLL: Duration = Duration::from_millis(25);

/// Constant restart backoff and window policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestartPolicy {
    /// Wait before each automatic restart attempt (index 0 after the 1st exit, index 1 after the 2nd, ...).
    /// The last wait repeats for every later exit: the number of restarts has no limit.
    pub waits: &'static [Duration],
    /// Rolling window in which exits are counted. Exits older than this window do not count.
    pub window: Duration,
    /// How long a starting child may go without opening its socket before publishing a warning cause.
    pub start_warning: Duration,
}

/// Default policy: waits 1 s, 5 s, 30 s and then 60 s with no limit; exits older than 10 minutes do not
/// count; 30 s socket warning.
pub const DEFAULT_POLICY: RestartPolicy = RestartPolicy {
    waits: &[
        Duration::from_secs(1),
        Duration::from_secs(5),
        Duration::from_secs(30),
        Duration::from_secs(60),
    ],
    window: Duration::from_secs(10 * 60),
    start_warning: Duration::from_secs(30),
};

/// Cause published and logged when a restarted engine has not opened its socket within
/// [`RestartPolicy::start_warning`].
pub const NOT_LISTENING_CAUSE: &str = "the engine has not opened its socket after 30 s";

/// Maximum time a non-blocking Unix socket probe waits before treating the socket as having an
/// unresponsive listener.
const SOCKET_PROBE_TIMEOUT: Duration = Duration::from_millis(200);

/// How long to wait before repeating a `Starting` socket probe that found a busy listener.
const BUSY_PROBE_RETRY: Duration = Duration::from_secs(1);

/// Path-free cause published when a foreign listener holds the engine socket.
const FOREIGN_LISTENER_CAUSE: &str = "another engine is listening on the engine socket";

/// Path-free cause published when spawning the engine child fails.
const SPAWN_FAILED_CAUSE: &str = "failed to start engine";
const SETTINGS_IN_USE_CAUSE: &str = "the settings file of the engine is in use by another process";

/// One recorded engine exit carrying both its wall-clock timestamp (for readers) and monotonic
/// timestamp (for window accounting, unaffected by wall-clock adjustments).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedExit {
    pub exit: EngineExit,
    pub mono: Instant,
}

/// Outcome of evaluating the restart policy after an engine exit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RestartAction {
    /// Restart the engine after `delay`, scheduled at `start_at` (wall-clock ns since Unix epoch).
    StartAt { start_at: u64, delay: Duration },
    /// Stop automatic restarts with a human-readable cause.
    Stopped { cause: String },
}

/// Decision returned by [`decide_restart`], including the exits retained within the window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestartDecision {
    pub exits: Vec<RecordedExit>,
    pub action: RestartAction,
}

/// Whether an end seen at `at` still counts at `now` in a window of `window`. Shared with `tickbrew guard`.
pub fn counts_within(window: Duration, at: Instant, now: Instant) -> bool {
    now.saturating_duration_since(at) <= window
}

/// Retains only exits whose monotonic age at `now_mono` is within `policy.window`.
pub fn prune_exits(
    policy: &RestartPolicy,
    exits: &[RecordedExit],
    now_mono: Instant,
) -> Vec<RecordedExit> {
    exits
        .iter()
        .filter(|e| counts_within(policy.window, e.mono, now_mono))
        .cloned()
        .collect()
}

fn active_exits(
    policy: &RestartPolicy,
    exits: &mut Vec<RecordedExit>,
    now_mono: Instant,
) -> Vec<EngineExit> {
    *exits = prune_exits(policy, exits, now_mono);
    exits.iter().map(|e| e.exit.clone()).collect()
}

/// Pure restart policy evaluation: counts exits within `policy.window` using the monotonic clock
/// (`now_mono`), and computes `next_start_at` using the wall clock (`now_wall_ns`) for readers.
pub fn decide_restart(
    policy: &RestartPolicy,
    exits: &[RecordedExit],
    now_mono: Instant,
    now_wall_ns: u64,
) -> RestartDecision {
    let kept = prune_exits(policy, exits, now_mono);

    if let Some(last) = kept.last()
        && last.exit.exit_code() == Some(2)
    {
        return RestartDecision {
            exits: kept,
            action: RestartAction::Stopped {
                cause: "engine exited with configuration error (exit 2)".into(),
            },
        };
    }

    let delay = match kept.len() {
        0 => Duration::ZERO,
        count => wait_after(policy, count),
    };
    let delay_ns = u64::try_from(delay.as_nanos()).unwrap_or(u64::MAX);
    RestartDecision {
        exits: kept,
        action: RestartAction::StartAt {
            start_at: now_wall_ns.saturating_add(delay_ns),
            delay,
        },
    }
}

/// The repeated wait when the policy names none or zero: it has no limit of tries, so it must not be zero.
const FALLBACK_REPEATED_WAIT: Duration = Duration::from_secs(60);

/// Wait after the `count`th end (from 1). Past the list, and for its last entry, the repeated wait. Shared
/// with `tickbrew guard`.
pub fn wait_after_end(waits: &[Duration], count: usize) -> Duration {
    match waits.get(count.saturating_sub(1)) {
        Some(wait) if count < waits.len() => *wait,
        _ => waits
            .last()
            .copied()
            .filter(|wait| !wait.is_zero())
            .unwrap_or(FALLBACK_REPEATED_WAIT),
    }
}

fn wait_after(policy: &RestartPolicy, count: usize) -> Duration {
    wait_after_end(policy.waits, count)
}

fn format_delay(delay: Duration) -> String {
    if delay.subsec_nanos() == 0 {
        format!("{}s", delay.as_secs())
    } else {
        format!("{}ms", delay.as_millis())
    }
}

/// Who a socket file is: device, inode and change time. A freed inode number is reused at once on some
/// filesystems, so the inode alone cannot tell a replacement from the original; the change time (which a new
/// file always gets fresh) can.
pub type FileIdentity = (u64, u64, i64, i64);

pub fn identity(path: &Path) -> Option<FileIdentity> {
    std::fs::symlink_metadata(path)
        .ok()
        .map(|m| (m.dev(), m.ino(), m.ctime(), m.ctime_nsec()))
}

/// Path of the single kept previous engine log (`<engine log>.1`).
pub fn previous_log_path(log: &Path) -> PathBuf {
    let mut name = log.as_os_str().to_owned();
    name.push(".1");
    PathBuf::from(name)
}

/// Keeps the previous engine log as `<engine log>.1` (mode 0600) before a new log file is created.
///
/// Only replaces `<engine log>.1` when `<engine log>` exists and is non-empty, so a failed start
/// after rotation never wipes out the exit cause recorded by the last process. Returns `true` when
/// an existing non-empty log was moved to `<engine log>.1`.
pub fn rotate_engine_log(log: &Path) -> anyhow::Result<bool> {
    let meta = match std::fs::metadata(log) {
        Ok(meta) => meta,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => {
            return Err(e).with_context(|| format!("inspecting engine log {}", log.display()));
        }
    };
    if meta.len() == 0 {
        return Ok(false);
    }
    let prev = previous_log_path(log);
    match std::fs::rename(log, &prev) {
        Ok(()) => {
            std::fs::set_permissions(&prev, std::fs::Permissions::from_mode(0o600))
                .with_context(|| format!("setting permissions on {}", prev.display()))?;
            Ok(true)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e).with_context(|| {
            format!(
                "rotating engine log {} to {}",
                log.display(),
                prev.display()
            )
        }),
    }
}

/// Immutable specification used on every engine spawn (initial and restarts).
#[derive(Debug, Clone)]
pub struct SpawnSpec {
    pub executable: PathBuf,
    pub socket: PathBuf,
    pub engine_config: PathBuf,
    pub settings_file: PathBuf,
    pub extra_args: Vec<OsString>,
    pub log: PathBuf,
}

/// The engine child. `_stdin` is the write end of the child's stdin pipe: until the engine listens, its end,
/// also by the death of this process, stops it (`--outlive-parent`); from then on it goes on alone. Dropped
/// before the server was ready, it is stopped in order; dropped after, it is left running.
struct EngineChild {
    child: Option<Child>,
    _stdin: Option<std::process::ChildStdin>,
    id: u32,
    ready: Arc<AtomicBool>,
}

impl EngineChild {
    fn new(mut child: Child, ready: Arc<AtomicBool>) -> Self {
        let id = child.id();
        let stdin = child.stdin.take();
        Self {
            child: Some(child),
            _stdin: stdin,
            id,
            ready,
        }
    }

    fn id(&self) -> u32 {
        self.id
    }

    fn try_wait(&mut self) -> std::io::Result<Option<ExitStatus>> {
        let Some(child) = self.child.as_mut() else {
            return Ok(None);
        };
        let status = child.try_wait()?;
        if status.is_some() {
            self.child = None;
            self._stdin = None;
        }
        Ok(status)
    }

    /// The child is not collected yet, so its number is still its own.
    fn signal(&self, signal: Signal) -> Delivery {
        match &self.child {
            Some(child) => match kill_process(Pid::from_child(child), signal) {
                Ok(()) => Delivery::Sent,
                Err(_) => Delivery::NotProven,
            },
            None => Delivery::Ended,
        }
    }
}

impl Drop for EngineChild {
    fn drop(&mut self) {
        // Only reached with a child when the supervisor is torn down: there is no runtime to wait on.
        if self.ready.load(Ordering::SeqCst) || self.child.is_none() {
            return;
        }
        let _ = self.signal(Signal::TERM);
        let deadline = Instant::now() + STOP_LIMIT;
        while Instant::now() < deadline {
            if !matches!(self.try_wait(), Ok(None)) {
                return;
            }
            std::thread::sleep(END_POLL);
        }
        let _ = self.signal(Signal::KILL);
        let deadline = Instant::now() + KILL_LIMIT;
        while Instant::now() < deadline && matches!(self.try_wait(), Ok(None)) {
            std::thread::sleep(END_POLL);
        }
    }
}

/// The engine that was running when this server started, to be looked after as its own.
#[derive(Debug)]
pub struct TakenBack {
    pub process: ForeignProcess,
    /// The settings file the engine holds locked for as long as it lives.
    pub settings_file: PathBuf,
}

impl TakenBack {
    /// Whether it has ended, for who looks after it: its handle says so or, without one, nobody listens and
    /// nobody holds the settings file, or another process listens there.
    async fn has_ended(&self, socket: &Path) -> bool {
        if let Some(ended) = self.process.has_ended() {
            return ended;
        }
        match probe_socket(socket).await {
            SocketProbe::NoListener => !self.holds_settings(),
            SocketProbe::Connected(Some(pid)) => !peer_pid_matches(Some(pid), self.process.pid()),
            _ => false,
        }
    }

    /// Whether it has ended, for who stops it and has to say so: without a handle another listener proves
    /// nothing while the settings file is held.
    pub async fn has_surely_ended(&self, socket: &Path) -> bool {
        match self.process.has_ended() {
            Some(ended) => ended,
            None => !self.holds_settings() && self.has_ended(socket).await,
        }
    }

    /// Whether its settings file is still held.
    pub fn holds_settings(&self) -> bool {
        is_locked(&lock_path_for(&self.settings_file))
    }
}

/// The engine looked after.
enum Engine {
    Child(EngineChild),
    TakenBack(TakenBack),
}

impl Engine {
    fn id(&self) -> u32 {
        match self {
            Self::Child(child) => child.id(),
            Self::TakenBack(engine) => engine.process.pid(),
        }
    }

    /// `Some` once it has ended. Only the status of a child can be known.
    async fn ended(&mut self, socket: &Path) -> Option<Option<ExitStatus>> {
        match self {
            Self::Child(child) => child.try_wait().ok().flatten().map(Some),
            Self::TakenBack(engine) => engine.has_ended(socket).await.then_some(None),
        }
    }

    /// Whether the engine that is being stopped is gone.
    async fn gone(&mut self, socket: &Path) -> bool {
        match self {
            Self::Child(_) => self.ended(socket).await.is_some(),
            Self::TakenBack(engine) => engine.has_surely_ended(socket).await,
        }
    }

    async fn ends_within(&mut self, socket: &Path, limit: Duration) -> bool {
        let deadline = Instant::now() + limit;
        loop {
            if self.gone(socket).await {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(END_POLL).await;
        }
    }

    /// Stops it in order, with SIGTERM, and kills it when it does not end in time and can be told apart.
    /// Returns the number of the process that is left, if one is; it is then left alone for good.
    async fn stop(&mut self, socket: &Path) -> Option<u32> {
        let left = self.try_stop(socket).await;
        if left.is_some() {
            self.release();
        }
        left
    }

    async fn try_stop(&mut self, socket: &Path) -> Option<u32> {
        let pid = self.id();
        if self.gone(socket).await {
            return None;
        }
        let asked = match self {
            Self::Child(child) => child.signal(Signal::TERM),
            Self::TakenBack(engine) => engine.process.terminate().await,
        };
        match (asked, &*self) {
            (Delivery::Ended, _) => return None,
            // Not signaled and nothing to tell its end by: waiting would be for nothing.
            (Delivery::NotProven, Self::TakenBack(engine))
                if engine.process.has_ended().is_none() =>
            {
                if self.gone(socket).await {
                    return None;
                }
                eprintln!(
                    "tickbrew: the engine (process {pid}) is not signaled: nothing proves which process \
                     has that number now"
                );
                return Some(pid);
            }
            _ => {}
        }
        if self.ends_within(socket, STOP_LIMIT).await {
            return None;
        }
        let limit = STOP_LIMIT.as_secs();
        let killed = match self {
            Self::Child(child) => child.signal(Signal::KILL),
            Self::TakenBack(engine) => engine.process.kill(),
        };
        match killed {
            Delivery::Ended => return None,
            Delivery::NotProven => {
                eprintln!(
                    "tickbrew: the engine (process {pid}) did not stop within {limit} s and is not killed: \
                     nothing proves which process has that number now"
                );
                return Some(pid);
            }
            Delivery::Sent => {
                eprintln!(
                    "tickbrew: the engine (process {pid}) did not stop within {limit} s; killing it"
                );
            }
        }
        (!self.ends_within(socket, KILL_LIMIT).await).then_some(pid)
    }

    /// Leaves it running: nothing more is done to it, also when this value is dropped.
    fn release(&mut self) {
        if let Self::Child(child) = self {
            child.child = None;
        }
    }
}

/// How the supervisor ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ending {
    /// A stop that was asked for ends the engine, whichever it is.
    Stop,
    /// The server failed before it was ready: the engine it started is stopped, one taken back is left.
    FailedStart,
    /// The server failed after it was ready: nobody asked the engine to stop.
    Leave,
}

/// The engine program could not be started. `serve` runs itself as the engine, so this mark, set where it
/// happens, tells this failure apart from one of the engine log or of any other file.
#[derive(Debug)]
pub struct ProgramNotStarted(std::io::Error);

impl std::fmt::Display for ProgramNotStarted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("spawning the engine")
    }
}

impl std::error::Error for ProgramNotStarted {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

/// The arguments `tickbrew engine` is started with: what an engine that is taken back is compared with, too.
pub fn engine_arguments(spec: &SpawnSpec) -> Vec<OsString> {
    let mut arguments: Vec<OsString> = vec![
        "--socket".into(),
        spec.socket.clone().into(),
        "--config".into(),
        spec.engine_config.clone().into(),
        "--settings-file".into(),
        spec.settings_file.clone().into(),
        "--exit-on-stdin-eof".into(),
        "--outlive-parent".into(),
    ];
    arguments.extend(spec.extra_args.iter().cloned());
    arguments
}

fn spawn_engine(
    spec: &SpawnSpec,
    rotate_log: bool,
    ready: Arc<AtomicBool>,
) -> anyhow::Result<(EngineChild, bool)> {
    let rotated = if rotate_log {
        rotate_engine_log(&spec.log)?
    } else {
        false
    };
    let log_file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&spec.log)
        .with_context(|| format!("creating engine log {}", spec.log.display()))?;
    // The log may pre-exist with looser permissions.
    std::fs::set_permissions(&spec.log, std::fs::Permissions::from_mode(0o600))?;
    // NautilusTrader prints a banner and logs to stdout; none of it belongs on the Gateway's terminal.
    let mut command = Command::new(&spec.executable);
    command
        .arg("engine")
        .args(engine_arguments(spec))
        .stdin(Stdio::piped())
        .stdout(Stdio::from(log_file.try_clone()?))
        .stderr(Stdio::from(log_file));
    // A session of its own, so that no signal of the terminal, of the guard or of an orphaned group reaches it.
    // SAFETY: the closure runs between fork and exec and only makes the async-signal-safe setsid system call;
    // it allocates nothing.
    unsafe {
        command.pre_exec(|| {
            rustix::process::setsid()
                .map(drop)
                .map_err(std::io::Error::from)
        });
    }
    let child = command.spawn().map_err(ProgramNotStarted)?;
    Ok((EngineChild::new(child, ready), rotated))
}

async fn spawn_engine_async(
    spec: &SpawnSpec,
    rotate_log: bool,
    state_tx: &watch::Sender<EngineProcess>,
    published_exits: Vec<EngineExit>,
    ready: &Arc<AtomicBool>,
) -> anyhow::Result<(EngineChild, bool)> {
    let ready = Arc::clone(ready);
    let spec = spec.clone();
    let state_tx = state_tx.clone();
    tokio::task::spawn_blocking(move || {
        let (child, rotated) = spawn_engine(&spec, rotate_log, ready)?;
        // Publish the child's pid immediately at process start, before it can listen on the socket,
        // so the Gateway link never refuses a fast-starting good engine.
        let _ = state_tx.send_replace(EngineProcess {
            state: EngineProcessState::Starting,
            cause: None,
            exits: published_exits,
            next_start_at: None,
            pid: Some(child.id()),
        });
        Ok((child, rotated))
    })
    .await
    .context("engine spawn task failed")?
}

/// Why no engine was started: the published cause and the line for the operator.
struct Blocked {
    cause: &'static str,
    line: String,
}

/// The settings file the engine holds locked for as long as it lives: the one its arguments name, which the
/// extra ones may change.
pub fn effective_settings_file(spec: &SpawnSpec) -> PathBuf {
    Args::parse(engine_arguments(spec))
        .ok()
        .and_then(|args| args.settings_file)
        .unwrap_or_else(|| spec.settings_file.clone())
}

/// Starts an engine unless somebody listens on its socket or holds its settings file, so there is never a
/// second one. Also returns the socket file seen before the start.
async fn check_and_spawn(
    spec: &SpawnSpec,
    state_tx: &watch::Sender<EngineProcess>,
    published_exits: Vec<EngineExit>,
    ready: &Arc<AtomicBool>,
) -> Result<(EngineChild, bool, Option<FileIdentity>), Blocked> {
    if socket_has_listener(&spec.socket).await {
        return Err(Blocked {
            cause: FOREIGN_LISTENER_CAUSE,
            line: format!("another engine is listening on {}", spec.socket.display()),
        });
    }
    // An engine that is still closing, or another one: it would fail, and take the log of the last one with it.
    let settings_file = effective_settings_file(spec);
    if is_locked(&lock_path_for(&settings_file)) {
        return Err(Blocked {
            cause: SETTINGS_IN_USE_CAUSE,
            line: format!(
                "the settings file {} is in use by another process",
                settings_file.display()
            ),
        });
    }
    let pre_spawn_identity = identity_async(&spec.socket).await;
    match spawn_engine_async(spec, true, state_tx, published_exits, ready).await {
        Ok((child, rotated)) => Ok((child, rotated, pre_spawn_identity)),
        Err(e) => Err(Blocked {
            cause: SPAWN_FAILED_CAUSE,
            line: format!("failed to start engine: {e:#}"),
        }),
    }
}

fn log_start(spec: &SpawnSpec, rotated: bool) {
    if rotated {
        eprintln!(
            "tickbrew: starting engine; previous log: {}",
            previous_log_path(&spec.log).display()
        );
    } else {
        eprintln!("tickbrew: starting engine");
    }
}

/// When the next try of a blocked start is due: the monotonic instant that is waited for and the wall
/// clock time published for readers.
#[derive(Clone, Copy)]
struct Retry {
    at: Instant,
    wall: u64,
}

impl Retry {
    /// The last wait of the policy from now.
    fn after_last_wait(policy: &RestartPolicy) -> Self {
        let delay = wait_after(policy, usize::MAX);
        let delay_ns = u64::try_from(delay.as_nanos()).unwrap_or(u64::MAX);
        Self {
            at: Instant::now() + delay,
            wall: now_ns().saturating_add(delay_ns),
        }
    }
}

/// Publishes a stop for a blocked start. The line is printed only when the cause changes.
fn publish_blocked(
    state_tx: &watch::Sender<EngineProcess>,
    blocked: &Blocked,
    exits: Vec<EngineExit>,
    retry: Retry,
    told: &mut Option<&'static str>,
) {
    let _ = state_tx.send_replace(EngineProcess {
        state: EngineProcessState::Stopped,
        cause: Some(blocked.cause.into()),
        exits,
        next_start_at: Some(retry.wall),
        pid: None,
    });
    if told.replace(blocked.cause) != Some(blocked.cause) {
        eprintln!("tickbrew: engine stopped: {}", blocked.line);
    }
}

/// The armed try if it is still to come, otherwise a new one.
fn armed_or_new(armed: Option<Retry>, policy: &RestartPolicy) -> Retry {
    armed
        .filter(|retry| retry.at > Instant::now())
        .unwrap_or_else(|| Retry::after_last_wait(policy))
}

async fn wait_retry(retry: Option<Retry>) {
    match retry {
        Some(retry) => tokio::time::sleep_until(retry.at.into()).await,
        None => std::future::pending().await,
    }
}

pub(crate) async fn identity_async(path: &Path) -> Option<FileIdentity> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || identity(&path))
        .await
        .ok()
        .flatten()
}

pub(crate) async fn remove_file_async(path: &Path) {
    let path = path.to_path_buf();
    let _ = tokio::task::spawn_blocking(move || std::fs::remove_file(&path)).await;
}

pub(crate) fn now_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

fn exit_from_status(at: u64, status: ExitStatus) -> EngineExit {
    use std::os::unix::process::ExitStatusExt;
    if let Some(code) = status.code() {
        EngineExit::exited(at, code)
    } else if let Some(sig) = status.signal() {
        EngineExit::signaled(at, sig)
    } else {
        EngineExit {
            at,
            status: status.to_string(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SocketProbe {
    /// Connected to a listener; carries its peer process id when reported by the kernel.
    Connected(Option<i32>),
    /// A listener is present, but the probe timed out or hit a full backlog (`WouldBlock`).
    BusyListener,
    /// No process is listening on the socket path.
    NoListener,
}

fn peer_pid_matches(peer_pid: Option<i32>, child_pid: u32) -> bool {
    peer_pid.and_then(|pid| u32::try_from(pid).ok()) == Some(child_pid)
}

fn probe_matches_child(probe: &SocketProbe, child_pid: u32) -> bool {
    matches!(probe, SocketProbe::Connected(pid) if peer_pid_matches(*pid, child_pid))
}

pub(crate) async fn probe_socket(socket: &Path) -> SocketProbe {
    match tokio::time::timeout(
        SOCKET_PROBE_TIMEOUT,
        tokio::net::UnixStream::connect(socket),
    )
    .await
    {
        Ok(Ok(stream)) => {
            let pid = stream.peer_cred().ok().and_then(|cred| cred.pid());
            drop(stream);
            SocketProbe::Connected(pid)
        }
        Err(_) => SocketProbe::BusyListener,
        Ok(Err(e)) if e.kind() == std::io::ErrorKind::WouldBlock => SocketProbe::BusyListener,
        Ok(Err(_)) => SocketProbe::NoListener,
    }
}

/// Non-blocking check for whether any process is listening on `socket`.
///
/// Uses a bounded tokio connect; both a timeout and a full backlog (`WouldBlock`) count as a
/// listener being present.
pub async fn socket_has_listener(socket: &Path) -> bool {
    !matches!(probe_socket(socket).await, SocketProbe::NoListener)
}

async fn wait_sigchld(sigchld: &mut Option<tokio::signal::unix::Signal>) {
    match sigchld {
        Some(signal) => {
            let _ = signal.recv().await;
        }
        None => std::future::pending::<()>().await,
    }
}

async fn recv_request(requests: &mut Option<mpsc::Receiver<StartRequest>>) -> StartRequest {
    match requests {
        Some(rx) => match rx.recv().await {
            Some(req) => req,
            None => {
                *requests = None;
                std::future::pending().await
            }
        },
        None => std::future::pending().await,
    }
}

/// The way to end, once asked. A supervisor that is gone without saying how failed to start.
async fn wait_shutdown(rx: &mut watch::Receiver<Option<Ending>>) -> Ending {
    loop {
        if let Some(ending) = *rx.borrow_and_update() {
            return ending;
        }
        if rx.changed().await.is_err() {
            return Ending::FailedStart;
        }
    }
}

/// Asks the task to take the engine as started; it answers with the status of one that ended instead.
type Confirm = oneshot::Sender<Result<(), Option<ExitStatus>>>;

/// Handle to the single supervisor task that looks after the engine for the life of `serve`.
pub struct EngineSupervisor {
    confirm_tx: Option<oneshot::Sender<Confirm>>,
    shutdown_tx: watch::Sender<Option<Ending>>,
    task: Option<JoinHandle<Option<u32>>>,
    ready: Arc<AtomicBool>,
}

/// Fires if the engine ends during the initial startup, with its status when it can be known.
pub type StartupExit = oneshot::Receiver<Option<ExitStatus>>;

impl EngineSupervisor {
    /// Starts the supervisor task and spawns the initial engine child.
    ///
    /// Returns the supervisor handle and a oneshot that fires if the engine ends during initial
    /// startup (before [`Self::confirm_started`] is called).
    pub async fn start(
        spec: SpawnSpec,
        policy: RestartPolicy,
        channels: EngineProcessSupervisor,
    ) -> anyhow::Result<(Self, StartupExit)> {
        Self::launch(spec, policy, channels, None).await
    }

    /// The same supervision over an engine that is already running; nothing is spawned until it ends.
    pub async fn take_back(
        spec: SpawnSpec,
        policy: RestartPolicy,
        channels: EngineProcessSupervisor,
        engine: TakenBack,
    ) -> anyhow::Result<(Self, StartupExit)> {
        // Published before the Gateway connects: its link accepts only this process.
        let _ = channels.state.send_replace(EngineProcess {
            state: EngineProcessState::Starting,
            cause: None,
            exits: Vec::new(),
            next_start_at: None,
            pid: Some(engine.process.pid()),
        });
        Self::launch(spec, policy, channels, Some(engine)).await
    }

    async fn launch(
        spec: SpawnSpec,
        policy: RestartPolicy,
        channels: EngineProcessSupervisor,
        taken_back: Option<TakenBack>,
    ) -> anyhow::Result<(Self, StartupExit)> {
        let (initial_spawn_tx, initial_spawn_rx) = oneshot::channel();
        let (startup_exit_tx, startup_exit_rx) = oneshot::channel();
        let (confirm_tx, confirm_rx) = oneshot::channel();
        let (shutdown_tx, shutdown_rx) = watch::channel(None);
        let ready = Arc::new(AtomicBool::new(false));

        let task = tokio::spawn(run_supervisor(
            spec,
            policy,
            channels,
            taken_back,
            Arc::clone(&ready),
            initial_spawn_tx,
            startup_exit_tx,
            confirm_rx,
            shutdown_rx,
        ));

        match initial_spawn_rx.await {
            Ok(Ok(())) => Ok((
                Self {
                    confirm_tx: Some(confirm_tx),
                    shutdown_tx,
                    task: Some(task),
                    ready,
                },
                startup_exit_rx,
            )),
            Ok(Err(e)) => {
                let _ = task.await;
                Err(e)
            }
            Err(_) => {
                let _ = task.await;
                anyhow::bail!("engine supervisor exited before spawning the engine")
            }
        }
    }

    /// Confirms that the Gateway finished its initial handshake with the engine.
    ///
    /// Transitions the supervisor from initial startup into post-startup supervision, records the
    /// socket identity, and publishes `running`. Returns `Err` if the engine ended right after
    /// startup, with its status when it can be known.
    pub async fn confirm_started(
        &mut self,
        startup_exit_rx: &mut StartupExit,
    ) -> Result<(), Option<ExitStatus>> {
        let Some(confirm_tx) = self.confirm_tx.take() else {
            return Ok(());
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        if confirm_tx.send(reply_tx).is_err() {
            return Err(startup_exit_rx.try_recv().ok().flatten());
        }
        match reply_rx.await {
            Ok(result) => result,
            Err(_) => Err(startup_exit_rx.try_recv().ok().flatten()),
        }
    }

    /// The server is ready: from here on only a stop that is asked for ends the engine.
    pub fn set_ready(&self) {
        self.ready.store(true, Ordering::SeqCst);
    }

    /// Stops the supervisor (no start happens after this) and its engine, in order. Returns the number of
    /// the process that is left, if the engine could not be ended.
    pub async fn shutdown(self) -> Option<u32> {
        self.end(Ending::Stop).await
    }

    /// Stops the supervisor because the server failed: before it was ready the engine it started is stopped
    /// in order and one taken back is left running; after, either is left running.
    pub async fn fail(self) -> Option<u32> {
        let ending = self.ending_of_a_failure();
        self.end(ending).await
    }

    fn ending_of_a_failure(&self) -> Ending {
        if self.ready.load(Ordering::SeqCst) {
            Ending::Leave
        } else {
            Ending::FailedStart
        }
    }

    async fn end(mut self, ending: Ending) -> Option<u32> {
        let _ = self.shutdown_tx.send(Some(ending));
        match self.task.take() {
            Some(task) => task.await.ok().flatten(),
            None => None,
        }
    }
}

impl Drop for EngineSupervisor {
    fn drop(&mut self) {
        let ending = self.ending_of_a_failure();
        self.shutdown_tx.send_if_modified(|asked| {
            let first = asked.is_none();
            asked.get_or_insert(ending);
            first
        });
    }
}

enum Phase {
    Running(Engine),
    Starting {
        child: EngineChild,
        started_at: Instant,
        not_listening_reported: bool,
        probed_identity: Option<FileIdentity>,
        busy_probe_retry: Option<(FileIdentity, Instant)>,
    },
    Waiting(Duration),
    /// `None` after a configuration error: only a start by hand leaves it.
    Stopped(Option<Retry>),
}

/// Ends the engine as `ending` says and removes its socket if it left it behind. Returns the number of the
/// process that could not be ended.
async fn shutdown_cleanup(
    spec: &SpawnSpec,
    socket_identity: Option<FileIdentity>,
    engine: Option<Engine>,
    ending: Ending,
) -> Option<u32> {
    let current_id = identity_async(&spec.socket).await;
    match engine {
        Some(mut engine)
            if ending == Ending::Leave
                || (ending == Ending::FailedStart && matches!(engine, Engine::TakenBack(_))) =>
        {
            engine.release();
            None
        }
        Some(mut engine) => {
            let owns_socket = (socket_identity.is_some() && current_id == socket_identity)
                || (engine.ended(&spec.socket).await.is_none()
                    && probe_matches_child(&probe_socket(&spec.socket).await, engine.id()));
            let left = engine.stop(&spec.socket).await;
            // An engine that stops in order removes its socket; one that was killed leaves it.
            if left.is_none()
                && owns_socket
                && identity_async(&spec.socket).await == current_id
                && matches!(probe_socket(&spec.socket).await, SocketProbe::NoListener)
            {
                remove_file_async(&spec.socket).await;
            }
            left
        }
        None => {
            if socket_identity.is_some()
                && current_id == socket_identity
                && matches!(probe_socket(&spec.socket).await, SocketProbe::NoListener)
            {
                remove_file_async(&spec.socket).await;
            }
            None
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_supervisor(
    spec: SpawnSpec,
    policy: RestartPolicy,
    channels: EngineProcessSupervisor,
    taken_back: Option<TakenBack>,
    ready: Arc<AtomicBool>,
    initial_spawn_tx: oneshot::Sender<anyhow::Result<()>>,
    startup_exit_tx: oneshot::Sender<Option<ExitStatus>>,
    mut confirm_rx: oneshot::Receiver<Confirm>,
    mut shutdown_rx: watch::Receiver<Option<Ending>>,
) -> Option<u32> {
    let mut sigchld = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::child()).ok();
    let state_tx = channels.state;
    let mut requests = Some(channels.requests);

    let mut initial = match taken_back {
        Some(engine) => Engine::TakenBack(engine),
        None => match spawn_engine_async(&spec, true, &state_tx, Vec::new(), &ready).await {
            Ok((child, _)) => Engine::Child(child),
            Err(e) => {
                let _ = initial_spawn_tx.send(Err(e));
                return None;
            }
        },
    };
    let _ = initial_spawn_tx.send(Ok(()));

    let mut socket_identity: Option<FileIdentity> = None;

    // Phase 1: initial startup. An exit here ends `serve` with today's messages (no restart).
    let mut phase = loop {
        if let Some(status) = initial.ended(&spec.socket).await {
            let _ = startup_exit_tx.send(status);
            return None;
        }
        tokio::select! {
            biased;
            ending = wait_shutdown(&mut shutdown_rx) => {
                return shutdown_cleanup(&spec, socket_identity, Some(initial), ending).await;
            }
            confirm = &mut confirm_rx => {
                match confirm {
                    Ok(reply) => {
                        if let Some(status) = initial.ended(&spec.socket).await {
                            let _ = reply.send(Err(status));
                            return None;
                        }
                        if probe_matches_child(&probe_socket(&spec.socket).await, initial.id())
                        {
                            socket_identity = identity_async(&spec.socket).await;
                        }
                        if let Some(status) = initial.ended(&spec.socket).await {
                            let _ = reply.send(Err(status));
                            return None;
                        }
                        let _ = state_tx.send_replace(EngineProcess {
                            state: EngineProcessState::Running,
                            cause: None,
                            exits: Vec::new(),
                            next_start_at: None,
                            pid: Some(initial.id()),
                        });
                        let _ = reply.send(Ok(()));
                        break Phase::Running(initial);
                    }
                    Err(_) => {
                        let ending = wait_shutdown(&mut shutdown_rx).await;
                        return shutdown_cleanup(&spec, socket_identity, Some(initial), ending).await;
                    }
                }
            }
            req = recv_request(&mut requests) => {
                req.respond(Err(StartRefused::new("engine is starting")));
            }
            () = wait_sigchld(&mut sigchld) => {}
            () = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
    };

    // Phase 2: post-startup supervision for the rest of `serve`'s lifetime.
    let mut exits: Vec<RecordedExit> = Vec::new();
    // Cause of the last blocked start already printed; cleared when an engine is started.
    let mut told: Option<&'static str> = None;

    let handle_exit = |status: Option<ExitStatus>,
                       exits: &mut Vec<RecordedExit>,
                       state_tx: &watch::Sender<EngineProcess>|
     -> Phase {
        let now_mono = Instant::now();
        let now_wall = now_ns();
        let exit = match status {
            Some(status) => exit_from_status(now_wall, status),
            None => EngineExit::unknown(now_wall),
        };
        eprintln!(
            "tickbrew: engine exited ({}); see {}",
            exit.status,
            spec.log.display()
        );
        exits.push(RecordedExit {
            exit,
            mono: now_mono,
        });
        let decision = decide_restart(&policy, exits, now_mono, now_wall);
        *exits = decision.exits;
        let published_exits: Vec<EngineExit> = exits.iter().map(|e| e.exit.clone()).collect();
        match decision.action {
            RestartAction::StartAt { start_at, delay } => {
                let _ = state_tx.send_replace(EngineProcess {
                    state: EngineProcessState::Starting,
                    cause: None,
                    exits: published_exits,
                    next_start_at: Some(start_at),
                    pid: None,
                });
                eprintln!("tickbrew: restarting engine in {}", format_delay(delay));
                Phase::Waiting(delay)
            }
            RestartAction::Stopped { cause } => {
                let _ = state_tx.send_replace(EngineProcess {
                    state: EngineProcessState::Stopped,
                    cause: Some(cause.clone()),
                    exits: published_exits,
                    next_start_at: None,
                    pid: None,
                });
                eprintln!("tickbrew: engine stopped: {cause}");
                Phase::Stopped(None)
            }
        }
    };

    loop {
        let asked = *shutdown_rx.borrow_and_update();
        if let Some(ending) = asked {
            let engine = match phase {
                Phase::Running(engine) => Some(engine),
                Phase::Starting { child, .. } => Some(Engine::Child(child)),
                Phase::Waiting(_) | Phase::Stopped(_) => None,
            };
            return shutdown_cleanup(&spec, socket_identity, engine, ending).await;
        }

        phase = match phase {
            Phase::Running(mut engine) => loop {
                if let Some(status) = engine.ended(&spec.socket).await {
                    drop(engine);
                    break handle_exit(status, &mut exits, &state_tx);
                }
                tokio::select! {
                    biased;
                    ending = wait_shutdown(&mut shutdown_rx) => {
                        return shutdown_cleanup(&spec, socket_identity, Some(engine), ending).await;
                    }
                    req = recv_request(&mut requests) => {
                        req.respond(Err(StartRefused::new("engine is already running")));
                    }
                    () = wait_sigchld(&mut sigchld) => {}
                    () = tokio::time::sleep(Duration::from_millis(200)) => {}
                }
            },

            Phase::Starting {
                mut child,
                started_at,
                mut not_listening_reported,
                mut probed_identity,
                mut busy_probe_retry,
            } => loop {
                if let Ok(Some(status)) = child.try_wait() {
                    drop(child);
                    break handle_exit(Some(status), &mut exits, &state_tx);
                }
                let current_id = identity_async(&spec.socket).await;
                if current_id.is_none() {
                    probed_identity = None;
                    busy_probe_retry = None;
                } else if current_id != probed_identity {
                    let wait_busy = matches!(
                        busy_probe_retry,
                        Some((id, retry_at)) if Some(id) == current_id && Instant::now() < retry_at
                    );
                    if !wait_busy {
                        let probe = probe_socket(&spec.socket).await;
                        if probe_matches_child(&probe, child.id()) {
                            if let Ok(Some(status)) = child.try_wait() {
                                drop(child);
                                break handle_exit(Some(status), &mut exits, &state_tx);
                            }
                            socket_identity = current_id;
                            let _ = state_tx.send_replace(EngineProcess {
                                state: EngineProcessState::Running,
                                cause: None,
                                exits: active_exits(&policy, &mut exits, Instant::now()),
                                next_start_at: None,
                                pid: Some(child.id()),
                            });
                            eprintln!("tickbrew: engine listening on {}", spec.socket.display());
                            break Phase::Running(Engine::Child(child));
                        } else if matches!(probe, SocketProbe::BusyListener) {
                            busy_probe_retry =
                                current_id.map(|id| (id, Instant::now() + BUSY_PROBE_RETRY));
                        } else if matches!(probe, SocketProbe::Connected(_)) {
                            probed_identity = current_id;
                            busy_probe_retry = None;
                        } else {
                            busy_probe_retry = None;
                        }
                    }
                }
                if !not_listening_reported && started_at.elapsed() >= policy.start_warning {
                    not_listening_reported = true;
                    let _ = state_tx.send_replace(EngineProcess {
                        state: EngineProcessState::Starting,
                        cause: Some(NOT_LISTENING_CAUSE.into()),
                        exits: active_exits(&policy, &mut exits, Instant::now()),
                        next_start_at: None,
                        pid: Some(child.id()),
                    });
                    eprintln!("tickbrew: {NOT_LISTENING_CAUSE}");
                }
                tokio::select! {
                    biased;
                    ending = wait_shutdown(&mut shutdown_rx) => {
                        let engine = Some(Engine::Child(child));
                        return shutdown_cleanup(&spec, socket_identity, engine, ending).await;
                    }
                    req = recv_request(&mut requests) => {
                        req.respond(Err(StartRefused::new("engine is already starting")));
                    }
                    () = wait_sigchld(&mut sigchld) => {}
                    () = tokio::time::sleep(Duration::from_millis(25)) => {}
                }
            },

            Phase::Waiting(delay) => {
                let sleep = tokio::time::sleep(delay);
                tokio::pin!(sleep);
                loop {
                    tokio::select! {
                        biased;
                        ending = wait_shutdown(&mut shutdown_rx) => {
                            return shutdown_cleanup(&spec, socket_identity, None, ending).await;
                        }
                        () = &mut sleep => break,
                        req = recv_request(&mut requests) => {
                            req.respond(Err(StartRefused::new("engine is already starting")));
                        }
                    }
                }
                let asked = *shutdown_rx.borrow_and_update();
                if let Some(ending) = asked {
                    return shutdown_cleanup(&spec, socket_identity, None, ending).await;
                }
                let published_exits = active_exits(&policy, &mut exits, Instant::now());
                let started = check_and_spawn(&spec, &state_tx, published_exits, &ready).await;
                let asked = *shutdown_rx.borrow_and_update();
                if let Some(ending) = asked {
                    let engine = started.ok().map(|(child, ..)| Engine::Child(child));
                    return shutdown_cleanup(&spec, socket_identity, engine, ending).await;
                }
                match started {
                    Ok((child, rotated, pre_spawn_identity)) => {
                        told = None;
                        log_start(&spec, rotated);
                        Phase::Starting {
                            child,
                            started_at: Instant::now(),
                            not_listening_reported: false,
                            probed_identity: pre_spawn_identity,
                            busy_probe_retry: None,
                        }
                    }
                    Err(blocked) => {
                        let retry = Retry::after_last_wait(&policy);
                        let published_exits = active_exits(&policy, &mut exits, Instant::now());
                        publish_blocked(&state_tx, &blocked, published_exits, retry, &mut told);
                        Phase::Stopped(Some(retry))
                    }
                }
            }

            Phase::Stopped(mut retry) => loop {
                tokio::select! {
                    biased;
                    ending = wait_shutdown(&mut shutdown_rx) => {
                        return shutdown_cleanup(&spec, socket_identity, None, ending).await;
                    }
                    // The same check and start as after a wait.
                    () = wait_retry(retry) => break Phase::Waiting(Duration::ZERO),
                    req = recv_request(&mut requests) => {
                        let asked = *shutdown_rx.borrow_and_update();
                        if let Some(ending) = asked {
                            req.respond(Err(StartRefused::new("engine supervisor is stopping")));
                            return shutdown_cleanup(&spec, socket_identity, None, ending).await;
                        }
                        let started = check_and_spawn(&spec, &state_tx, Vec::new(), &ready).await;
                        let asked = *shutdown_rx.borrow_and_update();
                        if let Some(ending) = asked {
                            req.respond(Err(StartRefused::new("engine supervisor is stopping")));
                            let engine = started.ok().map(|(child, ..)| Engine::Child(child));
                            return shutdown_cleanup(&spec, socket_identity, engine, ending).await;
                        }
                        match started {
                            Ok((child, rotated, pre_spawn_identity)) => {
                                exits.clear();
                                told = None;
                                log_start(&spec, rotated);
                                req.respond(Ok(()));
                                break Phase::Starting {
                                    child,
                                    started_at: Instant::now(),
                                    not_listening_reported: false,
                                    probed_identity: pre_spawn_identity,
                                    busy_probe_retry: None,
                                };
                            }
                            Err(blocked) => {
                                // An armed try still to come stays where it was.
                                let next = armed_or_new(retry, &policy);
                                retry = Some(next);
                                let published_exits =
                                    active_exits(&policy, &mut exits, Instant::now());
                                publish_blocked(
                                    &state_tx,
                                    &blocked,
                                    published_exits,
                                    next,
                                    &mut told,
                                );
                                req.respond(Err(StartRefused::new(blocked.cause)));
                            }
                        }
                    }
                }
            },
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SEC: u64 = 1_000_000_000;
    const T0: u64 = 1_765_000_000 * SEC;

    fn recorded_signaled(mono: Instant, wall: u64, sig: i32) -> RecordedExit {
        RecordedExit {
            exit: EngineExit::signaled(wall, sig),
            mono,
        }
    }

    fn recorded_exited(mono: Instant, wall: u64, code: i32) -> RecordedExit {
        RecordedExit {
            exit: EngineExit::exited(wall, code),
            mono,
        }
    }

    #[test]
    fn first_exit_schedules_restart_after_one_second() {
        let m0 = Instant::now();
        let exits = vec![recorded_signaled(m0, T0, 9)];
        let d = decide_restart(&DEFAULT_POLICY, &exits, m0, T0);
        assert_eq!(d.exits, exits);
        assert_eq!(
            d.action,
            RestartAction::StartAt {
                start_at: T0 + SEC,
                delay: Duration::from_secs(1),
            }
        );
    }

    #[test]
    fn second_exit_schedules_restart_after_five_seconds() {
        let m0 = Instant::now();
        let m2 = m0 + Duration::from_secs(2);
        let t2 = T0 + 2 * SEC;
        let exits = vec![recorded_signaled(m0, T0, 9), recorded_exited(m2, t2, 1)];
        let d = decide_restart(&DEFAULT_POLICY, &exits, m2, t2);
        assert_eq!(d.exits, exits);
        assert_eq!(
            d.action,
            RestartAction::StartAt {
                start_at: t2 + 5 * SEC,
                delay: Duration::from_secs(5),
            }
        );
    }

    #[test]
    fn third_exit_waits_thirty_seconds() {
        let m0 = Instant::now();
        let m2 = m0 + Duration::from_secs(2);
        let m3 = m0 + Duration::from_secs(10);
        let t2 = T0 + 2 * SEC;
        let t3 = T0 + 10 * SEC;
        let exits = vec![
            recorded_signaled(m0, T0, 9),
            recorded_exited(m2, t2, 1),
            recorded_exited(m3, t3, 70),
        ];
        let d = decide_restart(&DEFAULT_POLICY, &exits, m3, t3);
        assert_eq!(d.exits, exits);
        assert_eq!(
            d.action,
            RestartAction::StartAt {
                start_at: t3 + 30 * SEC,
                delay: Duration::from_secs(30),
            }
        );
    }

    #[test]
    fn exits_past_the_third_inside_the_window_wait_sixty_seconds() {
        let m0 = Instant::now();
        let window = Duration::from_secs(10 * 60);
        for count in [4_u32, 5, 12] {
            // Spread over the whole window; the last one is exactly 10 minutes after the first.
            let exits: Vec<RecordedExit> = (0..count)
                .map(|i| {
                    let age = window * i / (count - 1);
                    let wall = T0 + u64::try_from(age.as_nanos()).unwrap();
                    recorded_signaled(m0 + age, wall, 9)
                })
                .collect();
            let t_last = T0 + 10 * 60 * SEC;
            let d = decide_restart(&DEFAULT_POLICY, &exits, m0 + window, t_last);
            assert_eq!(d.exits, exits, "{count} exits");
            assert_eq!(
                d.action,
                RestartAction::StartAt {
                    start_at: t_last + 60 * SEC,
                    delay: Duration::from_secs(60),
                },
                "{count} exits"
            );
        }
    }

    #[test]
    fn published_exits_stay_bounded_when_the_engine_never_lasts() {
        let m0 = Instant::now();
        let mut elapsed = Duration::ZERO;
        let mut exits: Vec<RecordedExit> = Vec::new();
        let mut most = 0;
        // Each engine dies the moment it is started: the worst case for the length of the list.
        for _ in 0..200 {
            let wall = T0 + u64::try_from(elapsed.as_nanos()).unwrap();
            exits.push(recorded_signaled(m0 + elapsed, wall, 9));
            let d = decide_restart(&DEFAULT_POLICY, &exits, m0 + elapsed, wall);
            exits = d.exits;
            most = most.max(exits.len());
            let RestartAction::StartAt { delay, .. } = d.action else {
                panic!("signals never stop the restarts: {:?}", d.action);
            };
            elapsed += delay;
        }
        // Exits at 0, 1, 6, 36 s and then every 60 s up to 576 s.
        assert_eq!(most, 13);
    }

    #[test]
    fn exits_older_than_ten_minutes_do_not_count() {
        let m0 = Instant::now();
        let m2 = m0 + Duration::from_secs(3);
        let m3 = m0 + Duration::from_secs(10 * 60) + Duration::from_nanos(1);
        let t2 = T0 + 3 * SEC;
        let t3 = T0 + 10 * 60 * SEC + 1;
        let exits = vec![
            recorded_signaled(m0, T0, 9),
            recorded_exited(m2, t2, 1),
            recorded_signaled(m3, t3, 9),
        ];
        let d = decide_restart(&DEFAULT_POLICY, &exits, m3, t3);
        assert_eq!(d.exits, vec![exits[1].clone(), exits[2].clone()]);
        assert_eq!(
            d.action,
            RestartAction::StartAt {
                start_at: t3 + 5 * SEC,
                delay: Duration::from_secs(5),
            }
        );

        // A fourth exit with one aged out is the third that counts: it waits 30 s and not 60 s.
        let m3b = m3 + Duration::from_secs(1);
        let t3b = t3 + SEC;
        let mut aged = exits.clone();
        aged.push(recorded_exited(m3b, t3b, 1));
        let d3b = decide_restart(&DEFAULT_POLICY, &aged, m3b, t3b);
        assert_eq!(d3b.exits, aged[1..].to_vec());
        assert_eq!(
            d3b.action,
            RestartAction::StartAt {
                start_at: t3b + 30 * SEC,
                delay: Duration::from_secs(30),
            }
        );

        // Once both earlier exits age out, the next exit is back to the 1 s wait.
        let m4 = m3 + Duration::from_secs(10 * 60) + Duration::from_nanos(1);
        let t4 = t3 + 10 * 60 * SEC + 1;
        let exits4 = vec![
            recorded_signaled(m0, T0, 9),
            recorded_exited(m2, t2, 1),
            recorded_signaled(m3, t3, 9),
            recorded_exited(m4, t4, 1),
        ];
        let d4 = decide_restart(&DEFAULT_POLICY, &exits4, m4, t4);
        assert_eq!(d4.exits, vec![recorded_exited(m4, t4, 1)]);
        assert_eq!(
            d4.action,
            RestartAction::StartAt {
                start_at: t4 + SEC,
                delay: Duration::from_secs(1),
            }
        );
    }

    #[test]
    fn wall_clock_jumps_do_not_move_monotonic_window() {
        let m0 = Instant::now();
        let m1 = m0 + Duration::from_secs(2);
        let m2 = m0 + Duration::from_secs(4);
        // Wall clock jumps forward by 1 hour between exits: monotonic elapsed is only 4 s.
        let wall_jump_fwd = T0 + 3600 * SEC;
        let exits = vec![
            recorded_signaled(m0, T0, 9),
            recorded_signaled(m1, wall_jump_fwd, 9),
            recorded_signaled(m2, wall_jump_fwd + 2 * SEC, 9),
            recorded_signaled(m2, wall_jump_fwd + 2 * SEC, 9),
        ];
        let d = decide_restart(&DEFAULT_POLICY, &exits, m2, wall_jump_fwd + 2 * SEC);
        assert_eq!(d.exits.len(), 4);
        assert!(
            matches!(d.action, RestartAction::StartAt { delay, .. } if delay == Duration::from_secs(60)),
            "wall clock jump forward must not clear monotonic window: {d:?}"
        );

        // Wall clock jumps backward by 1 hour while monotonic clock advances > 10 minutes:
        // the old exit must still age out, while `next_start_at` uses the current wall clock.
        let m_late = m0 + Duration::from_secs(10 * 60 + 1);
        let wall_jump_back = T0 - 3600 * SEC;
        let exits_back = vec![
            recorded_signaled(m0, T0, 9),
            recorded_signaled(m_late, wall_jump_back, 9),
        ];
        let d_back = decide_restart(&DEFAULT_POLICY, &exits_back, m_late, wall_jump_back);
        assert_eq!(d_back.exits.len(), 1);
        assert_eq!(d_back.exits[0].exit.at, wall_jump_back);
        assert_eq!(
            d_back.action,
            RestartAction::StartAt {
                start_at: wall_jump_back + SEC,
                delay: Duration::from_secs(1),
            }
        );
    }

    #[test]
    fn the_repeated_wait_is_never_zero() {
        const EMPTY: &[Duration] = &[];
        const ZERO_LAST: &[Duration] = &[Duration::from_millis(5), Duration::ZERO];
        let with = |waits| RestartPolicy {
            waits,
            ..DEFAULT_POLICY
        };
        let minute = Duration::from_secs(60);
        for count in [1, 2, 9, usize::MAX] {
            assert_eq!(wait_after(&with(EMPTY), count), minute, "{count}");
        }
        assert_eq!(wait_after(&with(ZERO_LAST), 1), Duration::from_millis(5));
        for count in [2, 9, usize::MAX] {
            assert_eq!(wait_after(&with(ZERO_LAST), count), minute, "{count}");
        }

        let m0 = Instant::now();
        let d = decide_restart(&with(EMPTY), &[recorded_signaled(m0, T0, 9)], m0, T0);
        assert_eq!(
            d.action,
            RestartAction::StartAt {
                start_at: T0 + 60 * SEC,
                delay: minute,
            }
        );
    }

    #[test]
    fn a_passed_retry_is_armed_again() {
        let ahead = Retry {
            at: Instant::now() + Duration::from_secs(3600),
            wall: 7,
        };
        assert_eq!(armed_or_new(Some(ahead), &DEFAULT_POLICY).wall, 7);

        let passed = Retry {
            at: Instant::now(),
            wall: 7,
        };
        for armed in [Some(passed), None] {
            let before = now_ns();
            let next = armed_or_new(armed, &DEFAULT_POLICY);
            assert!(next.at > Instant::now());
            assert!(next.wall >= before + 60 * SEC);
        }
    }

    #[test]
    fn exit_status_two_stops_immediately() {
        let m0 = Instant::now();
        let exits = vec![recorded_exited(m0, T0, 2)];
        let d = decide_restart(&DEFAULT_POLICY, &exits, m0, T0);
        assert_eq!(d.exits, exits);
        match d.action {
            RestartAction::Stopped { cause } => {
                assert!(
                    cause.contains('2') || cause.contains("configuration"),
                    "{cause}"
                );
            }
            other => panic!("expected Stopped, got {other:?}"),
        }

        // Also stops immediately on the second exit when status is 2.
        let m2 = m0 + Duration::from_secs(2);
        let t2 = T0 + 2 * SEC;
        let exits2 = vec![recorded_signaled(m0, T0, 9), recorded_exited(m2, t2, 2)];
        let d2 = decide_restart(&DEFAULT_POLICY, &exits2, m2, t2);
        assert!(matches!(d2.action, RestartAction::Stopped { .. }), "{d2:?}");
    }

    #[test]
    fn rotate_engine_log_keeps_one_backup_with_mode_0600() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("engine.log");
        assert!(!rotate_engine_log(&log).unwrap());

        std::fs::write(&log, "run 1\n").unwrap();
        std::fs::set_permissions(&log, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(rotate_engine_log(&log).unwrap());
        let prev = previous_log_path(&log);
        assert_eq!(std::fs::read_to_string(&prev).unwrap(), "run 1\n");
        assert_eq!(
            std::fs::symlink_metadata(&prev)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );

        std::fs::write(&log, "run 2\n").unwrap();
        assert!(rotate_engine_log(&log).unwrap());
        assert_eq!(std::fs::read_to_string(&prev).unwrap(), "run 2\n");
        assert!(!dir.path().join("engine.log.2").exists());
    }

    #[test]
    fn rotate_engine_log_does_not_overwrite_previous_log_with_empty_log() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("engine.log");
        let prev = previous_log_path(&log);

        std::fs::write(&log, "fatal exit cause\n").unwrap();
        assert!(rotate_engine_log(&log).unwrap());
        assert_eq!(
            std::fs::read_to_string(&prev).unwrap(),
            "fatal exit cause\n"
        );

        // Simulate a failed start that created an empty log after rotation.
        std::fs::write(&log, "").unwrap();
        assert!(
            !rotate_engine_log(&log).unwrap(),
            "empty log must not replace <log>.1"
        );
        assert_eq!(
            std::fs::read_to_string(&prev).unwrap(),
            "fatal exit cause\n",
            "cause of the previous exit must survive a failed start"
        );
    }

    #[test]
    fn failed_spawn_after_rotation_preserves_exit_cause_across_retries() {
        let _forks = crate::health::FORKS.blocking_lock();
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("engine.log");
        let prev = previous_log_path(&log);
        std::fs::write(&log, "exit cause from crashed engine\n").unwrap();

        let bad_spec = SpawnSpec {
            executable: dir.path().join("nonexistent-tickbrew-binary"),
            socket: dir.path().join("engine.sock"),
            engine_config: dir.path().join("engine-config.json"),
            settings_file: dir.path().join("settings.json"),
            extra_args: Vec::new(),
            log: log.clone(),
        };

        assert!(spawn_engine(&bad_spec, true, Arc::default()).is_err());
        assert_eq!(
            std::fs::read_to_string(&prev).unwrap(),
            "exit cause from crashed engine\n"
        );
        // A second failed start must not overwrite <log>.1 with the empty log left by the first.
        assert!(spawn_engine(&bad_spec, true, Arc::default()).is_err());
        assert_eq!(
            std::fs::read_to_string(&prev).unwrap(),
            "exit cause from crashed engine\n"
        );
        assert_eq!(
            std::fs::symlink_metadata(&prev)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }

    #[test]
    fn unknown_peer_pid_is_not_our_child() {
        assert!(!peer_pid_matches(None, 1234));
        assert!(peer_pid_matches(Some(1234), 1234));
        assert!(!peer_pid_matches(Some(9999), 1234));
        assert!(!peer_pid_matches(Some(-1), 1234));
        assert!(!probe_matches_child(&SocketProbe::Connected(None), 1234));
        assert!(!probe_matches_child(&SocketProbe::BusyListener, 1234));
        assert!(!probe_matches_child(&SocketProbe::NoListener, 1234));
        assert!(probe_matches_child(
            &SocketProbe::Connected(Some(1234)),
            1234
        ));
    }

    // Neither test starts a process: between its fork and its exec a child holds every lock of this one, and
    // other tests here are measuring locks.

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn without_a_handle_another_listener_does_not_end_a_stop_while_the_settings_are_held() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("engine.sock");
        // This test listens there, not the process whose number is held: that of init, which is never signaled
        // without proof, nor could be.
        let _listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
        let settings_file = dir.path().join("settings.json");
        let lock = std::fs::File::create(lock_path_for(&settings_file)).unwrap();
        rustix::fs::flock(&lock, rustix::fs::FlockOperation::LockExclusive).unwrap();
        let mut engine = Engine::TakenBack(TakenBack {
            process: ForeignProcess::without_handle(&socket, Pid::INIT),
            settings_file,
        });

        assert!(
            engine.ended(&socket).await.is_some(),
            "for the watch, another process listening is its end"
        );
        let asked = Instant::now();
        assert_eq!(engine.stop(&socket).await, Some(1), "not proven");
        assert!(
            asked.elapsed() < Duration::from_secs(5),
            "nothing to wait for"
        );

        // Unlocked, not only closed: a child of another test may still share the file for a moment.
        rustix::fs::flock(&lock, rustix::fs::FlockOperation::Unlock).unwrap();
        assert_eq!(engine.stop(&socket).await, None);
    }

    #[tokio::test]
    async fn a_child_that_already_ended_is_not_waited_for_nor_left_behind_when_it_is_stopped() {
        let dir = tempfile::tempdir().unwrap();
        // As it is once its status has been collected.
        let mut engine = Engine::Child(EngineChild {
            child: None,
            _stdin: None,
            id: 1,
            ready: Arc::new(AtomicBool::new(false)),
        });

        let asked = Instant::now();
        assert_eq!(engine.stop(&dir.path().join("engine.sock")).await, None);
        assert!(asked.elapsed() < Duration::from_secs(5));
    }
}
