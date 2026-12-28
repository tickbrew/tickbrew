//! Engine child supervision: restart policy, log rotation, socket ownership and lifecycle task.

use std::{
    ffi::OsString,
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    time::Duration,
};

use anyhow::Context;
use tickbrew_gateway::engine_process::{
    EngineExit, EngineProcess, EngineProcessState, EngineProcessSupervisor, StartRefused,
    StartRequest,
};
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
};

/// Constant restart backoff and window policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestartPolicy {
    /// Wait before each automatic restart attempt (index 0 after the 1st exit, index 1 after the 2nd, ...).
    pub waits: &'static [Duration],
    /// Rolling window in which exits are counted. Exits older than this window do not count.
    pub window: Duration,
    /// Number of exits within `window` that stops automatic restarts.
    pub max_exits: usize,
}

/// Default policy: waits 1 s, 5 s, 30 s; limit 3 exits within 10 minutes.
pub const DEFAULT_POLICY: RestartPolicy = RestartPolicy {
    waits: &[
        Duration::from_secs(1),
        Duration::from_secs(5),
        Duration::from_secs(30),
    ],
    window: Duration::from_secs(10 * 60),
    max_exits: 3,
};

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
    pub exits: Vec<EngineExit>,
    pub action: RestartAction,
}

/// Pure restart policy evaluation: given the exits (including the latest) and the current time in
/// nanoseconds, decides whether to schedule the next start or stop.
pub fn decide_restart(
    policy: &RestartPolicy,
    exits: &[EngineExit],
    now_ns: u64,
) -> RestartDecision {
    let window_ns = u64::try_from(policy.window.as_nanos()).unwrap_or(u64::MAX);
    let kept: Vec<EngineExit> = exits
        .iter()
        .filter(|e| now_ns.saturating_sub(e.at) <= window_ns)
        .cloned()
        .collect();

    if let Some(last) = kept.last()
        && last.exit_code() == Some(2)
    {
        return RestartDecision {
            exits: kept,
            action: RestartAction::Stopped {
                cause: "engine exited with configuration error (exit 2)".into(),
            },
        };
    }

    if kept.len() >= policy.max_exits {
        let window_text = format_window(policy.window);
        return RestartDecision {
            exits: kept,
            action: RestartAction::Stopped {
                cause: format!(
                    "engine exited {} times within {}",
                    policy.max_exits, window_text
                ),
            },
        };
    }

    let count = kept.len();
    let delay = if count == 0 || policy.waits.is_empty() {
        Duration::ZERO
    } else {
        let idx = (count - 1).min(policy.waits.len() - 1);
        policy.waits[idx]
    };
    let delay_ns = u64::try_from(delay.as_nanos()).unwrap_or(u64::MAX);
    RestartDecision {
        exits: kept,
        action: RestartAction::StartAt {
            start_at: now_ns.saturating_add(delay_ns),
            delay,
        },
    }
}

fn format_window(window: Duration) -> String {
    let secs = window.as_secs();
    if secs >= 60 && secs.is_multiple_of(60) {
        let mins = secs / 60;
        if mins == 1 {
            "1 minute".into()
        } else {
            format!("{mins} minutes")
        }
    } else {
        format!("{secs}s")
    }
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
/// Returns `true` when an existing log was moved to `<engine log>.1`.
pub fn rotate_engine_log(log: &Path) -> anyhow::Result<bool> {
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

/// The engine child, killed when dropped if it was not already reaped. `_stdin` is the write end of the
/// child's stdin pipe: when this process dies, even by SIGKILL, the pipe closes and the engine
/// (`--exit-on-stdin-eof`) exits too.
struct EngineChild {
    child: Child,
    _stdin: Option<std::process::ChildStdin>,
    reaped: bool,
}

impl EngineChild {
    fn id(&self) -> u32 {
        self.child.id()
    }

    fn try_wait(&mut self) -> std::io::Result<Option<ExitStatus>> {
        if self.reaped {
            return Ok(None);
        }
        let status = self.child.try_wait()?;
        if status.is_some() {
            self.reaped = true;
            self._stdin = None;
        }
        Ok(status)
    }
}

impl Drop for EngineChild {
    fn drop(&mut self) {
        self._stdin = None;
        if !self.reaped {
            let _ = self.child.kill();
            let _ = self.child.wait();
            self.reaped = true;
        }
    }
}

fn spawn_engine(spec: &SpawnSpec, rotate_log: bool) -> anyhow::Result<(EngineChild, bool)> {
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
    let mut child = Command::new(&spec.executable)
        .arg("engine")
        .arg("--socket")
        .arg(&spec.socket)
        .arg("--config")
        .arg(&spec.engine_config)
        .arg("--settings-file")
        .arg(&spec.settings_file)
        .arg("--exit-on-stdin-eof")
        .args(&spec.extra_args)
        .stdin(Stdio::piped())
        .stdout(Stdio::from(log_file.try_clone()?))
        .stderr(Stdio::from(log_file))
        .spawn()
        .context("spawning the engine")?;
    let stdin = child.stdin.take();
    Ok((
        EngineChild {
            child,
            _stdin: stdin,
            reaped: false,
        },
        rotated,
    ))
}

fn now_ns() -> u64 {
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

async fn child_is_listening(socket: &Path, child_pid: u32) -> bool {
    let Ok(stream) = tokio::net::UnixStream::connect(socket).await else {
        return false;
    };
    let matches = match stream.peer_cred() {
        Ok(cred) => cred
            .pid()
            .is_none_or(|pid| u32::try_from(pid).ok() == Some(child_pid)),
        Err(_) => false,
    };
    drop(stream);
    matches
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

async fn wait_shutdown(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow_and_update() {
        return;
    }
    loop {
        if rx.changed().await.is_err() || *rx.borrow_and_update() {
            return;
        }
    }
}

/// Handle to the single supervisor task that owns the engine child for the life of `serve`.
pub struct EngineSupervisor {
    confirm_tx: Option<oneshot::Sender<oneshot::Sender<Result<(), ExitStatus>>>>,
    shutdown_tx: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
}

impl EngineSupervisor {
    /// Starts the supervisor task and spawns the initial engine child.
    ///
    /// Returns the supervisor handle and a oneshot that fires if the child exits during initial
    /// startup (before [`Self::confirm_started`] is called).
    pub async fn start(
        spec: SpawnSpec,
        policy: RestartPolicy,
        channels: EngineProcessSupervisor,
    ) -> anyhow::Result<(Self, oneshot::Receiver<ExitStatus>)> {
        let (initial_spawn_tx, initial_spawn_rx) = oneshot::channel();
        let (startup_exit_tx, startup_exit_rx) = oneshot::channel();
        let (confirm_tx, confirm_rx) = oneshot::channel();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let task = tokio::spawn(run_supervisor(
            spec,
            policy,
            channels,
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

    /// Confirms that the Gateway finished its initial handshake with the engine child.
    ///
    /// Transitions the supervisor from initial startup into post-startup supervision, records the
    /// socket identity, and publishes `running`. Returns `Err(status)` if the child exited right
    /// after startup.
    pub async fn confirm_started(
        &mut self,
        startup_exit_rx: &mut oneshot::Receiver<ExitStatus>,
    ) -> Result<(), Option<ExitStatus>> {
        let Some(confirm_tx) = self.confirm_tx.take() else {
            return Ok(());
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        if confirm_tx.send(reply_tx).is_err() {
            return Err(startup_exit_rx.try_recv().ok());
        }
        match reply_rx.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(status)) => Err(Some(status)),
            Err(_) => Err(startup_exit_rx.try_recv().ok()),
        }
    }

    /// Stops the supervisor (no start happens after this), removes the socket if it belongs to our
    /// child, and kills and reaps any running or starting child before returning.
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for EngineSupervisor {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
    }
}

enum Phase {
    Running(EngineChild),
    Starting(EngineChild),
    Waiting(Duration),
    Stopped,
}

async fn shutdown_cleanup(
    spec: &SpawnSpec,
    socket_identity: Option<FileIdentity>,
    child: Option<EngineChild>,
) {
    if let Some(mut child) = child {
        let owns_socket = (socket_identity.is_some() && identity(&spec.socket) == socket_identity)
            || (child.try_wait().ok().flatten().is_none()
                && child_is_listening(&spec.socket, child.id()).await);
        if owns_socket {
            let _ = std::fs::remove_file(&spec.socket);
        }
        drop(child);
    } else if socket_identity.is_some()
        && identity(&spec.socket) == socket_identity
        && std::os::unix::net::UnixStream::connect(&spec.socket).is_err()
    {
        let _ = std::fs::remove_file(&spec.socket);
    }
}

async fn run_supervisor(
    spec: SpawnSpec,
    policy: RestartPolicy,
    channels: EngineProcessSupervisor,
    initial_spawn_tx: oneshot::Sender<anyhow::Result<()>>,
    startup_exit_tx: oneshot::Sender<ExitStatus>,
    mut confirm_rx: oneshot::Receiver<oneshot::Sender<Result<(), ExitStatus>>>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut sigchld = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::child()).ok();
    let state_tx = channels.state;
    let mut requests = Some(channels.requests);

    let mut initial_child = match spawn_engine(&spec, false) {
        Ok((child, _)) => {
            let _ = state_tx.send_replace(EngineProcess {
                state: EngineProcessState::Starting,
                cause: None,
                exits: Vec::new(),
                next_start_at: None,
                pid: Some(child.id()),
            });
            let _ = initial_spawn_tx.send(Ok(()));
            child
        }
        Err(e) => {
            let _ = initial_spawn_tx.send(Err(e));
            return;
        }
    };

    let mut socket_identity: Option<FileIdentity> = None;

    // Phase 1: initial startup. An exit here ends `serve` with today's messages (no restart).
    let mut phase = loop {
        if let Ok(Some(status)) = initial_child.try_wait() {
            let _ = startup_exit_tx.send(status);
            return;
        }
        tokio::select! {
            biased;
            () = wait_shutdown(&mut shutdown_rx) => {
                shutdown_cleanup(&spec, socket_identity, Some(initial_child)).await;
                return;
            }
            confirm = &mut confirm_rx => {
                match confirm {
                    Ok(reply) => {
                        if let Ok(Some(status)) = initial_child.try_wait() {
                            let _ = reply.send(Err(status));
                            return;
                        }
                        socket_identity = identity(&spec.socket);
                        let _ = state_tx.send_replace(EngineProcess {
                            state: EngineProcessState::Running,
                            cause: None,
                            exits: Vec::new(),
                            next_start_at: None,
                            pid: Some(initial_child.id()),
                        });
                        let _ = reply.send(Ok(()));
                        break Phase::Running(initial_child);
                    }
                    Err(_) => {
                        shutdown_cleanup(&spec, socket_identity, Some(initial_child)).await;
                        return;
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
    let mut exits: Vec<EngineExit> = Vec::new();

    let handle_exit = |status: ExitStatus,
                       exits: &mut Vec<EngineExit>,
                       state_tx: &watch::Sender<EngineProcess>|
     -> Phase {
        let now = now_ns();
        let exit = exit_from_status(now, status);
        eprintln!(
            "tickbrew: engine exited ({}); see {}",
            exit.status,
            spec.log.display()
        );
        exits.push(exit);
        let decision = decide_restart(&policy, exits, now);
        *exits = decision.exits;
        match decision.action {
            RestartAction::StartAt { start_at, delay } => {
                let _ = state_tx.send_replace(EngineProcess {
                    state: EngineProcessState::Starting,
                    cause: None,
                    exits: exits.clone(),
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
                    exits: exits.clone(),
                    next_start_at: None,
                    pid: None,
                });
                eprintln!("tickbrew: engine stopped: {cause}");
                Phase::Stopped
            }
        }
    };

    loop {
        if *shutdown_rx.borrow_and_update() {
            let child = match phase {
                Phase::Running(c) | Phase::Starting(c) => Some(c),
                Phase::Waiting(_) | Phase::Stopped => None,
            };
            shutdown_cleanup(&spec, socket_identity, child).await;
            return;
        }

        phase = match phase {
            Phase::Running(mut child) => loop {
                if let Ok(Some(status)) = child.try_wait() {
                    drop(child);
                    break handle_exit(status, &mut exits, &state_tx);
                }
                tokio::select! {
                    biased;
                    () = wait_shutdown(&mut shutdown_rx) => {
                        shutdown_cleanup(&spec, socket_identity, Some(child)).await;
                        return;
                    }
                    req = recv_request(&mut requests) => {
                        req.respond(Err(StartRefused::new("engine is already running")));
                    }
                    () = wait_sigchld(&mut sigchld) => {}
                    () = tokio::time::sleep(Duration::from_millis(200)) => {}
                }
            },

            Phase::Starting(mut child) => loop {
                if let Ok(Some(status)) = child.try_wait() {
                    drop(child);
                    break handle_exit(status, &mut exits, &state_tx);
                }
                if child_is_listening(&spec.socket, child.id()).await {
                    if let Ok(Some(status)) = child.try_wait() {
                        drop(child);
                        break handle_exit(status, &mut exits, &state_tx);
                    }
                    socket_identity = identity(&spec.socket);
                    let _ = state_tx.send_replace(EngineProcess {
                        state: EngineProcessState::Running,
                        cause: None,
                        exits: exits.clone(),
                        next_start_at: None,
                        pid: Some(child.id()),
                    });
                    eprintln!("tickbrew: engine listening on {}", spec.socket.display());
                    break Phase::Running(child);
                }
                tokio::select! {
                    biased;
                    () = wait_shutdown(&mut shutdown_rx) => {
                        shutdown_cleanup(&spec, socket_identity, Some(child)).await;
                        return;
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
                        () = wait_shutdown(&mut shutdown_rx) => {
                            shutdown_cleanup(&spec, socket_identity, None).await;
                            return;
                        }
                        () = &mut sleep => break,
                        req = recv_request(&mut requests) => {
                            req.respond(Err(StartRefused::new("engine is already starting")));
                        }
                    }
                }
                if *shutdown_rx.borrow_and_update() {
                    shutdown_cleanup(&spec, socket_identity, None).await;
                    return;
                }
                if std::os::unix::net::UnixStream::connect(&spec.socket).is_ok() {
                    let cause = format!("another engine is listening on {}", spec.socket.display());
                    let _ = state_tx.send_replace(EngineProcess {
                        state: EngineProcessState::Stopped,
                        cause: Some(cause.clone()),
                        exits: exits.clone(),
                        next_start_at: None,
                        pid: None,
                    });
                    eprintln!("tickbrew: engine stopped: {cause}");
                    Phase::Stopped
                } else {
                    match spawn_engine(&spec, true) {
                        Ok((child, rotated)) => {
                            let _ = state_tx.send_replace(EngineProcess {
                                state: EngineProcessState::Starting,
                                cause: None,
                                exits: exits.clone(),
                                next_start_at: None,
                                pid: Some(child.id()),
                            });
                            if rotated {
                                eprintln!(
                                    "tickbrew: starting engine; previous log: {}",
                                    previous_log_path(&spec.log).display()
                                );
                            } else {
                                eprintln!("tickbrew: starting engine");
                            }
                            Phase::Starting(child)
                        }
                        Err(e) => {
                            let cause = format!("failed to start engine: {e:#}");
                            let _ = state_tx.send_replace(EngineProcess {
                                state: EngineProcessState::Stopped,
                                cause: Some(cause.clone()),
                                exits: exits.clone(),
                                next_start_at: None,
                                pid: None,
                            });
                            eprintln!("tickbrew: engine stopped: {cause}");
                            Phase::Stopped
                        }
                    }
                }
            }

            Phase::Stopped => loop {
                tokio::select! {
                    biased;
                    () = wait_shutdown(&mut shutdown_rx) => {
                        shutdown_cleanup(&spec, socket_identity, None).await;
                        return;
                    }
                    req = recv_request(&mut requests) => {
                        if *shutdown_rx.borrow_and_update() {
                            req.respond(Err(StartRefused::new("engine supervisor is stopping")));
                            shutdown_cleanup(&spec, socket_identity, None).await;
                            return;
                        }
                        if std::os::unix::net::UnixStream::connect(&spec.socket).is_ok() {
                            let cause = format!(
                                "another engine is listening on {}",
                                spec.socket.display()
                            );
                            let _ = state_tx.send_replace(EngineProcess {
                                state: EngineProcessState::Stopped,
                                cause: Some(cause.clone()),
                                exits: exits.clone(),
                                next_start_at: None,
                                pid: None,
                            });
                            eprintln!("tickbrew: engine stopped: {cause}");
                            req.respond(Err(StartRefused::new(cause)));
                            continue;
                        }
                        match spawn_engine(&spec, true) {
                            Ok((child, rotated)) => {
                                exits.clear();
                                let _ = state_tx.send_replace(EngineProcess {
                                    state: EngineProcessState::Starting,
                                    cause: None,
                                    exits: Vec::new(),
                                    next_start_at: None,
                                    pid: Some(child.id()),
                                });
                                if rotated {
                                    eprintln!(
                                        "tickbrew: starting engine; previous log: {}",
                                        previous_log_path(&spec.log).display()
                                    );
                                } else {
                                    eprintln!("tickbrew: starting engine");
                                }
                                req.respond(Ok(()));
                                break Phase::Starting(child);
                            }
                            Err(e) => {
                                let cause = format!("failed to start engine: {e:#}");
                                let _ = state_tx.send_replace(EngineProcess {
                                    state: EngineProcessState::Stopped,
                                    cause: Some(cause.clone()),
                                    exits: exits.clone(),
                                    next_start_at: None,
                                    pid: None,
                                });
                                eprintln!("tickbrew: engine stopped: {cause}");
                                req.respond(Err(StartRefused::new(cause)));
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
    const MIN: u64 = 60 * SEC;
    const T0: u64 = 1_765_000_000 * SEC;

    #[test]
    fn first_exit_schedules_restart_after_one_second() {
        let exits = vec![EngineExit::signaled(T0, 9)];
        let d = decide_restart(&DEFAULT_POLICY, &exits, T0);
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
        let t2 = T0 + 2 * SEC;
        let exits = vec![EngineExit::signaled(T0, 9), EngineExit::exited(t2, 1)];
        let d = decide_restart(&DEFAULT_POLICY, &exits, t2);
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
    fn third_exit_within_ten_minutes_stops() {
        let t2 = T0 + 2 * SEC;
        let t3 = T0 + 10 * MIN; // exactly 10 minutes after T0: still within window
        let exits = vec![
            EngineExit::signaled(T0, 9),
            EngineExit::exited(t2, 1),
            EngineExit::exited(t3, 70),
        ];
        let d = decide_restart(&DEFAULT_POLICY, &exits, t3);
        assert_eq!(d.exits.len(), 3);
        assert!(matches!(d.action, RestartAction::Stopped { .. }), "{d:?}");
    }

    #[test]
    fn exits_older_than_ten_minutes_do_not_count() {
        let t2 = T0 + 3 * SEC;
        let t3 = T0 + 10 * MIN + 1; // T0 is 1 ns older than 10 minutes
        let exits = vec![
            EngineExit::signaled(T0, 9),
            EngineExit::exited(t2, 1),
            EngineExit::signaled(t3, 9),
        ];
        let d = decide_restart(&DEFAULT_POLICY, &exits, t3);
        assert_eq!(d.exits, vec![exits[1].clone(), exits[2].clone()]);
        assert_eq!(
            d.action,
            RestartAction::StartAt {
                start_at: t3 + 5 * SEC,
                delay: Duration::from_secs(5),
            }
        );

        // Once both earlier exits age out, the next exit is back to the 1 s wait.
        let t4 = t3 + 10 * MIN + 1;
        let exits4 = vec![
            EngineExit::signaled(T0, 9),
            EngineExit::exited(t2, 1),
            EngineExit::signaled(t3, 9),
            EngineExit::exited(t4, 1),
        ];
        let d4 = decide_restart(&DEFAULT_POLICY, &exits4, t4);
        assert_eq!(d4.exits, vec![EngineExit::exited(t4, 1)]);
        assert_eq!(
            d4.action,
            RestartAction::StartAt {
                start_at: t4 + SEC,
                delay: Duration::from_secs(1),
            }
        );
    }

    #[test]
    fn exit_status_two_stops_immediately() {
        let exits = vec![EngineExit::exited(T0, 2)];
        let d = decide_restart(&DEFAULT_POLICY, &exits, T0);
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
        let t2 = T0 + 2 * SEC;
        let exits2 = vec![EngineExit::signaled(T0, 9), EngineExit::exited(t2, 2)];
        let d2 = decide_restart(&DEFAULT_POLICY, &exits2, t2);
        assert!(matches!(d2.action, RestartAction::Stopped { .. }), "{d2:?}");
    }

    #[test]
    fn higher_limit_uses_thirty_second_wait_from_constant_table() {
        let policy = RestartPolicy {
            max_exits: 4,
            ..DEFAULT_POLICY
        };
        let t2 = T0 + 2 * SEC;
        let t3 = T0 + 10 * SEC;
        let t4 = T0 + 50 * SEC;
        let exits3 = vec![
            EngineExit::signaled(T0, 9),
            EngineExit::signaled(t2, 9),
            EngineExit::signaled(t3, 9),
        ];
        let d3 = decide_restart(&policy, &exits3, t3);
        assert_eq!(
            d3.action,
            RestartAction::StartAt {
                start_at: t3 + 30 * SEC,
                delay: Duration::from_secs(30),
            }
        );

        let mut exits4 = exits3;
        exits4.push(EngineExit::signaled(t4, 9));
        let d4 = decide_restart(&policy, &exits4, t4);
        assert!(matches!(d4.action, RestartAction::Stopped { .. }), "{d4:?}");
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
}
