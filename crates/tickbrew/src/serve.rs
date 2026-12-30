//! `tickbrew serve`: the Gateway, plus the engine it supervises. The engine outlives a server that dies or
//! freezes, and the next server takes it back (`docs/engine-outlives-gateway.md`).

use std::{
    ffi::OsString,
    net::SocketAddr,
    os::unix::fs::{DirBuilderExt, MetadataExt},
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, anyhow, bail};
use tickbrew::{
    engine_supervisor::{
        DEFAULT_POLICY, EngineSupervisor, ProgramNotStarted, SpawnSpec, TakenBack,
        effective_settings_file, engine_arguments, socket_has_listener,
    },
    health::{
        DEFAULT_HEALTH_SOCKET_NAME, HealthOpenError, HealthServer, default_runtime_dir,
        find_io_error, is_locked, is_permanent_io_error, lock_file, lock_path_for, parent_of,
        resolve_path,
    },
    process::{ForeignProcess, HoldError},
};
use tickbrew_engine::{args::Args, identity::config_digest};
use tickbrew_gateway::{
    config::Config,
    engine_process::{self, EngineProcess, EngineProcessState},
    link::{EngineIdentity, Greeting, read_greeting},
};
use tokio::{
    io::{AsyncWriteExt, BufReader},
    net::UnixStream,
    time::Instant,
};

/// How long an engine that is starting, closing or busy with another client is waited for.
pub(crate) const ENGINE_WAIT: Duration = Duration::from_secs(15);
/// How long a listener on the engine socket has to say `hello`.
pub(crate) const HELLO_WAIT: Duration = Duration::from_secs(5);
/// Between two looks at an engine that is waited for.
pub(crate) const SEARCH_PAUSE: Duration = Duration::from_millis(100);

const USAGE: &str =
    "usage: tickbrew serve [--listen <addr>] [--static-dir <dir>] [--config <file>]
                      [--engine-arg <arg>]... [--runtime-dir <dir>] [--state-dir <dir>] [--engine-log <file>]
                      [--health-socket <path>] [--engine-socket <path> [--no-spawn-engine]]

  --listen <addr>         address to bind (default 127.0.0.1:7600)
  --static-dir <dir>      serve the built web client at /
  --config <file>         JSON users, accounts and instruments instead of the built-in development setup
                          (alice and bob, SIM-001 and SIM-002, SYN); the engine is started with the
                          accounts, instruments and optional ctrader and cache_database settings
                          (<runtime-dir>/engine-config.json, never users)
  --engine-arg <arg>      extra argument for the engine (repeatable)
  --state-dir <dir>       persistent engine state (default $XDG_STATE_HOME/tickbrew or $HOME/.local/state/tickbrew)
  --runtime-dir <dir>     private directory for the engine socket, health socket and log
  --engine-log <file>     where the engine's stdout and stderr go (default <runtime-dir>/engine.log;
                          previous run kept as <file>.1 when a new engine is started)
  --health-socket <path>  health socket (default <runtime-dir>/health.sock)
  --engine-socket <path>  engine socket (default <runtime-dir>/engine.sock)
  --no-spawn-engine       connect to an engine started elsewhere; needs --engine-socket
                          (and its own --health-socket if sharing --runtime-dir)

The engine outlives a server that dies or freezes: the next serve on the same directories takes it back when
its version and configuration are the ones asked for, and ends with 2 when they are not. SIGTERM or SIGINT
stops the server and its engine. `tickbrew engine-stop` stops an engine that is left without a server.";

#[derive(Debug)]
struct Options {
    listen: SocketAddr,
    static_dir: Option<PathBuf>,
    config: Option<PathBuf>,
    engine_args: Vec<OsString>,
    runtime_dir: Option<PathBuf>,
    state_dir: Option<PathBuf>,
    engine_log: Option<PathBuf>,
    health_socket: Option<PathBuf>,
    engine_socket: Option<PathBuf>,
    spawn_engine: bool,
}

/// Typed exit-status classification for `run` (`docs/gateway-recovery.md` § Exit status).
#[derive(Debug)]
pub(crate) enum ServeError {
    /// Cannot work until a person changes something (exit status 2).
    Permanent(anyhow::Error),
    /// Transient or runtime failure that a watcher may retry (exit status 1).
    Transient(anyhow::Error),
}

impl ServeError {
    pub(crate) fn code(&self) -> i32 {
        match self {
            Self::Permanent(_) => 2,
            Self::Transient(_) => 1,
        }
    }

    pub(crate) fn error(&self) -> &anyhow::Error {
        match self {
            Self::Permanent(e) | Self::Transient(e) => e,
        }
    }
}

impl From<anyhow::Error> for ServeError {
    fn from(e: anyhow::Error) -> Self {
        Self::Transient(e)
    }
}

impl From<HealthOpenError> for ServeError {
    fn from(e: HealthOpenError) -> Self {
        match e {
            HealthOpenError::Invalid(err) => Self::Permanent(err),
            HealthOpenError::Busy(err) => Self::Transient(err),
        }
    }
}

/// Classifies an error from `private_dir` or `Config::load_file`: I/O errors are routed through
/// [`is_permanent_io_error`] so transient conditions (such as ENOSPC, EDQUOT, EIO, ENOMEM, EMFILE)
/// stay status `1`, while non-I/O errors (invalid JSON/config, wrong owner, symlink) stay `2`.
pub(crate) fn classify_permanent_or_io(err: anyhow::Error) -> ServeError {
    match find_io_error(&err) {
        Some(io) if !is_permanent_io_error(io) => ServeError::Transient(err),
        _ => ServeError::Permanent(err),
    }
}

/// Classifies startup failures whose non-I/O errors (such as a held lock or supervisor exit) stay
/// transient (status `1`), while a permanent `std::io::Error` in the chain (for example a missing
/// or unwritable directory, `ELOOP` or `ENAMETOOLONG`) becomes permanent (status `2`). The engine
/// program that could not be started is transient whatever the I/O error: it is always this one, so an
/// update replacing it is the doubtful case that is tried again.
pub(crate) fn classify_transient_or_permanent_io(err: anyhow::Error) -> ServeError {
    if !err.chain().any(|cause| cause.is::<ProgramNotStarted>())
        && find_io_error(&err).is_some_and(is_permanent_io_error)
    {
        ServeError::Permanent(err)
    } else {
        ServeError::Transient(err)
    }
}

fn startup_exit_error(
    status: Option<std::process::ExitStatus>,
    when: &str,
    log: &Path,
) -> ServeError {
    match status {
        Some(status) => {
            let err = anyhow!("the engine exited {when} ({status}); see {}", log.display());
            if status.code() == Some(2) {
                ServeError::Permanent(err)
            } else {
                ServeError::Transient(err)
            }
        }
        None => ServeError::Transient(anyhow!("the engine exited {when}; see {}", log.display())),
    }
}

/// What the command line asks for.
enum Parsed {
    Help,
    Run(Box<Options>),
}

fn parse(args: Vec<OsString>) -> Result<Parsed, String> {
    let mut out = Options {
        listen: SocketAddr::from(([127, 0, 0, 1], 7600)),
        static_dir: None,
        config: None,
        engine_args: Vec::new(),
        runtime_dir: None,
        state_dir: None,
        engine_log: None,
        health_socket: None,
        engine_socket: None,
        spawn_engine: true,
    };
    let mut it = args.into_iter();
    while let Some(flag) = it.next() {
        let name = flag.to_string_lossy().into_owned();
        let mut value = || it.next().ok_or_else(|| format!("{name} needs a value"));
        match name.as_str() {
            // Only in flag position: `--engine-arg --help` passes `--help` to the engine.
            "-h" | "--help" => return Ok(Parsed::Help),
            "--listen" => {
                out.listen = value()?
                    .to_string_lossy()
                    .parse()
                    .map_err(|e| format!("--listen: {e}"))?;
            }
            "--static-dir" => out.static_dir = Some(value()?.into()),
            "--config" => out.config = Some(value()?.into()),
            "--engine-arg" => out.engine_args.push(value()?),
            "--state-dir" => out.state_dir = Some(value()?.into()),
            "--runtime-dir" => out.runtime_dir = Some(value()?.into()),
            "--engine-log" => out.engine_log = Some(value()?.into()),
            "--health-socket" => out.health_socket = Some(value()?.into()),
            "--engine-socket" => out.engine_socket = Some(value()?.into()),
            "--no-spawn-engine" => out.spawn_engine = false,
            other => return Err(format!("unknown argument {other:?}")),
        }
    }
    if !out.spawn_engine && out.state_dir.is_some() {
        return Err("--state-dir cannot be used with --no-spawn-engine".into());
    }
    if !out.spawn_engine && out.engine_socket.is_none() {
        return Err("--no-spawn-engine needs --engine-socket".into());
    }
    Ok(Parsed::Run(Box::new(out)))
}

pub fn main(args: Vec<OsString>) -> i32 {
    let options = match parse(args) {
        Ok(Parsed::Run(o)) => *o,
        Ok(Parsed::Help) => {
            // A closed stdout (`| head -0`) ends quietly; `println!` would panic.
            return crate::client::out_line(USAGE).err().unwrap_or(0);
        }
        Err(e) => {
            eprintln!("tickbrew serve: {e}\n{USAGE}");
            return 2;
        }
    };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("tickbrew serve: {e}");
            return 1;
        }
    };
    match runtime.block_on(run(options)) {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("tickbrew serve: {:#}", e.error());
            e.code()
        }
    }
}

/// lstat follows a symlink with a trailing slash. Preserves non-UTF-8 paths and root.
fn without_trailing_slashes(path: &Path) -> &Path {
    use std::os::unix::ffi::OsStrExt;
    let bytes = path.as_os_str().as_bytes();
    let mut end = bytes.len();
    while end > 1 && bytes[end - 1] == b'/' {
        end -= 1;
    }
    Path::new(std::ffi::OsStr::from_bytes(&bytes[..end]))
}

/// [`private_dir`] for a directory that is not to be created: one that is missing is left so.
pub(crate) fn private_dir_if_present(path: &Path) -> anyhow::Result<()> {
    match std::fs::symlink_metadata(without_trailing_slashes(path)) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        _ => private_dir(path),
    }
}

/// Creates (or validates) a private runtime directory: mode 0700, owned by the caller, not a symlink.
pub(crate) fn private_dir(path: &Path) -> anyhow::Result<()> {
    let path = without_trailing_slashes(path);
    match std::fs::DirBuilder::new()
        .mode(0o700)
        .recursive(true)
        .create(path)
    {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(e).with_context(|| format!("creating {}", path.display())),
    }
    let meta = std::fs::symlink_metadata(path)
        .with_context(|| format!("inspecting {}", path.display()))?;
    if !meta.is_dir() || meta.uid() != rustix::process::geteuid().as_raw() {
        bail!(
            "{} is not a directory owned by the current user",
            path.display()
        );
    }
    std::fs::set_permissions(path, std::os::unix::fs::PermissionsExt::from_mode(0o700))
        .with_context(|| format!("setting permissions on {}", path.display()))?;
    Ok(())
}

/// After an update on disk Linux names the running program `<path> (deleted)`: the new one is at `<path>`.
/// While nothing is there, starting it fails and is tried again. Shared with `tickbrew guard`.
pub(crate) fn program_path(exe: PathBuf) -> PathBuf {
    use std::os::unix::ffi::{OsStrExt, OsStringExt};
    match exe.as_os_str().as_bytes().strip_suffix(b" (deleted)") {
        Some(path) if !exe.exists() => OsString::from_vec(path.to_vec()).into(),
        _ => exe,
    }
}

/// Resolve from supplied values, so tests never consult or mutate the user's environment.
pub(crate) fn resolve_state_dir(
    xdg: Option<OsString>,
    home: Option<OsString>,
) -> anyhow::Result<PathBuf> {
    if let Some(base) = xdg.filter(|base| Path::new(base).is_absolute()) {
        return Ok(PathBuf::from(base).join("tickbrew"));
    }
    if let Some(base) = home.filter(|base| !base.is_empty()) {
        if !Path::new(&base).is_absolute() {
            bail!("HOME must be absolute; pass --state-dir");
        }
        return Ok(PathBuf::from(base).join(".local/state/tickbrew"));
    }
    bail!("cannot determine persistent state directory; pass --state-dir")
}

/// Locks `<dir>/serve.lock`: one serve per runtime directory.
pub(crate) fn lock_runtime_dir(dir: &Path) -> anyhow::Result<std::fs::File> {
    lock_file(&dir.join("serve.lock"), || {
        format!(
            "another tickbrew serve is already running on runtime directory {}",
            dir.display()
        )
    })
}

/// Locks `<socket>.lock`, a sibling of the engine socket: one serve per spawned engine socket, wherever its
/// runtime directory is.
///
/// Returns `None` when that path is the runtime directory's own `serve.lock` (`--engine-socket <dir>/serve`):
/// that lock is already held by this serve and covers the socket.
pub(crate) fn lock_engine_socket(
    socket: &Path,
    runtime_dir: &Path,
) -> anyhow::Result<Option<std::fs::File>> {
    let lock_path = lock_path_for(socket);
    if resolve_path(&lock_path) == resolve_path(&runtime_dir.join("serve.lock")) {
        return Ok(None);
    }
    // No serve can use a socket in a directory that does not exist: take no lock and let the engine report
    // its own bind error, as it always has.
    if !parent_of(&lock_path).exists() {
        return Ok(None);
    }
    lock_file(&lock_path, || {
        format!(
            "another tickbrew serve uses the engine socket {}",
            socket.display()
        )
    })
    .map(Some)
}

/// Writes the engine's part of the configuration (never users or tokens) to
/// `<runtime-dir>/engine-config.json` with mode 0600, whatever the file's previous mode was.
fn write_engine_config(path: &Path, config: &Config) -> anyhow::Result<()> {
    use std::{io::Write, os::unix::fs::OpenOptionsExt};
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)
        .with_context(|| format!("creating {}", path.display()))?;
    std::fs::set_permissions(path, std::os::unix::fs::PermissionsExt::from_mode(0o600))?;
    file.write_all(config.engine_config_json().as_bytes())
        .with_context(|| format!("writing {}", path.display()))
}

/// Signal streams installed once at the start of `run` and reused until exit, so a SIGTERM or
/// SIGINT arriving between `select!` blocks (for example during `confirm_started` or `bind`) is
/// never dropped.
pub(crate) struct ShutdownSignals {
    sigterm: tokio::signal::unix::Signal,
    sigint: tokio::signal::unix::Signal,
    received: bool,
}

impl ShutdownSignals {
    pub(crate) fn new() -> anyhow::Result<Self> {
        use tokio::signal::unix::{SignalKind, signal};
        Ok(Self {
            sigterm: signal(SignalKind::terminate()).context("installing SIGTERM handler")?,
            sigint: signal(SignalKind::interrupt()).context("installing SIGINT handler")?,
            received: false,
        })
    }

    fn poll_received(&mut self) -> bool {
        if self.received {
            return true;
        }
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        if self.sigterm.poll_recv(&mut cx).is_ready() || self.sigint.poll_recv(&mut cx).is_ready() {
            self.received = true;
        }
        self.received
    }

    async fn wait(&mut self) {
        if self.received {
            return;
        }
        self.next().await;
    }

    /// The next SIGTERM or SIGINT, also after an earlier one: `tickbrew guard` tells a second stop apart.
    pub(crate) async fn next(&mut self) {
        tokio::select! {
            _ = self.sigterm.recv() => {}
            _ = self.sigint.recv() => {}
        }
        self.received = true;
    }
}

async fn run(options: Options) -> Result<(), ServeError> {
    let mut shutdown = ShutdownSignals::new()?;
    let runtime_dir = match &options.runtime_dir {
        Some(dir) => dir.clone(),
        None => default_runtime_dir().map_err(ServeError::Permanent)?,
    };
    private_dir(&runtime_dir).map_err(classify_permanent_or_io)?;
    // Held until `run` returns, so the socket is only ever removed by the serve that owns the directory. A
    // serve that spawns no engine owns nothing in the directory and takes no runtime-dir lock.
    let _lock = if options.spawn_engine {
        Some(lock_runtime_dir(&runtime_dir).map_err(classify_transient_or_permanent_io)?)
    } else {
        None
    };
    let socket = options
        .engine_socket
        .clone()
        .unwrap_or_else(|| runtime_dir.join("engine.sock"));
    let log = options
        .engine_log
        .clone()
        .unwrap_or_else(|| runtime_dir.join("engine.log"));
    let health_socket = options
        .health_socket
        .clone()
        .unwrap_or_else(|| runtime_dir.join(DEFAULT_HEALTH_SOCKET_NAME));

    // Held until `run` returns, after the runtime-dir lock: the socket may live outside the runtime directory.
    let _socket_lock = if options.spawn_engine {
        lock_engine_socket(&socket, &runtime_dir).map_err(classify_transient_or_permanent_io)?
    } else {
        None
    };

    if shutdown.poll_received() {
        return Ok(());
    }
    let mut config = Config::dev(socket.clone());
    if let Some(path) = &options.config {
        config.load_file(path).map_err(classify_permanent_or_io)?;
    }
    config.static_dir = options.static_dir.clone();

    let settings_file = if options.spawn_engine {
        let state_dir = match &options.state_dir {
            Some(dir) => dir.clone(),
            None => resolve_state_dir(std::env::var_os("XDG_STATE_HOME"), std::env::var_os("HOME"))
                .map_err(ServeError::Permanent)?,
        };
        private_dir(&state_dir).map_err(classify_permanent_or_io)?;
        let settings_file = state_dir.join("account-settings.json");
        Some(settings_file)
    } else {
        None
    };

    if shutdown.poll_received() {
        return Ok(());
    }

    // Open the health socket once configuration and directories are validated, right before
    // looking for the engine (or building the Gateway with `--no-spawn-engine`).
    let initial_doing = if options.spawn_engine {
        "looking for an engine"
    } else {
        "waiting for the engine"
    };
    let mut health = HealthServer::open(
        health_socket,
        &socket,
        &runtime_dir,
        options.spawn_engine,
        Some(initial_doing),
    )
    .await?;

    let result = run_with_health(
        &options,
        &runtime_dir,
        &socket,
        &log,
        config,
        settings_file,
        &mut shutdown,
        &mut health,
    )
    .await;
    health.close().await;
    result
}

#[allow(clippy::too_many_arguments)]
async fn run_with_health(
    options: &Options,
    runtime_dir: &Path,
    socket: &Path,
    log: &Path,
    mut config: Config,
    settings_file: Option<PathBuf>,
    shutdown: &mut ShutdownSignals,
    health: &mut HealthServer,
) -> Result<(), ServeError> {
    let mut supervised = if let Some(settings_file) = settings_file {
        let engine_config = runtime_dir.join("engine-config.json");
        let executable = program_path(
            std::env::current_exe()
                .context("locating the tickbrew executable")
                .map_err(classify_transient_or_permanent_io)?,
        );
        let spec = SpawnSpec {
            executable,
            socket: socket.to_path_buf(),
            engine_config,
            settings_file,
            extra_args: options.engine_args.clone(),
            log: log.to_path_buf(),
        };
        // Before `engine-config.json` is written or the log rotated: an engine may be running already.
        let found = tokio::select! {
            biased;
            () = shutdown.wait() => {
                health.set_stopping();
                // Not taken back yet, so left as it was: who stops the server must know it is there.
                if socket_has_listener(socket).await {
                    eprintln!(
                        "tickbrew: an engine is still running on {}; `tickbrew engine-stop` ends it",
                        socket.display()
                    );
                }
                return Ok(());
            }
            found = find_engine(&spec, &config) => found?,
        };
        write_engine_config(&spec.engine_config, &config)
            .map_err(classify_transient_or_permanent_io)?;
        let (sup_channels, control) = engine_process::channel(EngineProcess {
            state: EngineProcessState::Starting,
            cause: None,
            exits: Vec::new(),
            next_start_at: None,
            pid: None,
        });
        config.engine_process = control;
        let started = match found {
            Some((engine, run_id)) => {
                eprintln!(
                    "tickbrew: taking back the running engine (process {}, run_id {run_id})",
                    engine.process.pid()
                );
                EngineSupervisor::take_back(spec, DEFAULT_POLICY, sup_channels, engine).await
            }
            None => {
                eprintln!("tickbrew: no engine is running; a new one is started");
                eprintln!("tickbrew: engine log: {}", log.display());
                health.set_doing(Some("starting the engine"));
                EngineSupervisor::start(spec, DEFAULT_POLICY, sup_channels).await
            }
        }
        .map_err(classify_transient_or_permanent_io)?;
        health.set_doing(Some("waiting for the engine"));
        Some(started)
    } else {
        None
    };
    let mut engine_process = config.engine_process.watch.clone();

    // Build the Gateway (connect to the engine, read hello) unless the engine ends or a signal arrives first.
    let router = {
        let build = tickbrew_gateway::build(config);
        tokio::pin!(build);
        match supervised.as_mut() {
            Some((_, startup_exit_rx)) => {
                tokio::select! {
                    biased;
                    () = shutdown.wait() => {
                        health.set_stopping();
                        return stop_engine(supervised.take().map(|(sup, _)| sup)).await;
                    }
                    built = &mut build => match built {
                        Ok(router) => router,
                        Err(e) => {
                            health.set_stopping();
                            fail_engine(supervised.take().map(|(sup, _)| sup)).await;
                            return Err(ServeError::Transient(e));
                        }
                    },
                    status = startup_exit_rx => {
                        health.set_stopping();
                        fail_engine(supervised.take().map(|(sup, _)| sup)).await;
                        return Err(startup_exit_error(status.ok().flatten(), "during startup", log));
                    }
                }
            }
            None => {
                tokio::select! {
                    biased;
                    () = shutdown.wait() => {
                        health.set_stopping();
                        return Ok(());
                    }
                    built = &mut build => built?,
                }
            }
        }
    };

    // The connection must be to the engine looked after: if it already ended, the Gateway talks to someone else.
    let supervisor = if let Some((mut sup, mut startup_exit_rx)) = supervised.take() {
        let confirmed = tokio::select! {
            biased;
            () = shutdown.wait() => {
                health.set_stopping();
                return stop_engine(Some(sup)).await;
            }
            res = sup.confirm_started(&mut startup_exit_rx) => res,
        };
        if let Err(status) = confirmed {
            health.set_stopping();
            fail_engine(Some(sup)).await;
            return Err(startup_exit_error(status, "right after startup", log));
        }
        Some(sup)
    } else {
        None
    };

    let (listener, local_addr) = tokio::select! {
        biased;
        () = shutdown.wait() => {
            health.set_stopping();
            return stop_engine(supervisor).await;
        }
        bound = tokio::net::TcpListener::bind(options.listen) => {
            let bound = bound
                .and_then(|l| l.local_addr().map(|addr| (l, addr)))
                .with_context(|| format!("binding {}", options.listen));
            match bound {
                Ok(pair) => pair,
                Err(e) => {
                    health.set_stopping();
                    fail_engine(supervisor).await;
                    return Err(ServeError::Transient(e));
                }
            }
        }
    };
    if shutdown.poll_received() {
        health.set_stopping();
        return stop_engine(supervisor).await;
    }
    if let Some(sup) = &supervisor {
        sup.set_ready();
    }
    // An engine whose socket is open goes on without this server.
    let outlives = |process: &EngineProcess| process.state == EngineProcessState::Running;
    health.set_engine_outlives(outlives(&engine_process.borrow_and_update()));
    health.set_ready();
    // Scripts and tests read this line to learn the (possibly ephemeral) port.
    // A closed stdout must not stop the server, so a write error here is ignored.
    let _ = crate::client::out_line(&format!("tickbrew: listening on http://{local_addr}"));

    // Open watches would keep a graceful shutdown waiting, so the signal simply ends the server.
    let served = {
        let serving = tickbrew_gateway::serve(listener, router);
        tokio::pin!(serving);
        let mut watching = true;
        loop {
            tokio::select! {
                biased;
                () = shutdown.wait() => break Ok(()),
                served = &mut serving => {
                    break served.context("serving").map_err(ServeError::Transient);
                }
                changed = engine_process.changed(), if watching => match changed {
                    Ok(()) => {
                        health.set_engine_outlives(outlives(&engine_process.borrow_and_update()));
                    }
                    Err(_) => watching = false,
                },
            }
        }
    };
    health.set_stopping();
    match served {
        // Stops the supervisor first (no start after it) and then its engine, while the directory and socket
        // locks are still held.
        Ok(()) => stop_engine(supervisor).await,
        Err(e) => {
            fail_engine(supervisor).await;
            Err(e)
        }
    }
}

/// A stop that was asked for ends the engine too; the status tells when it could not.
async fn stop_engine(supervisor: Option<EngineSupervisor>) -> Result<(), ServeError> {
    let left = match supervisor {
        Some(supervisor) => supervisor.shutdown().await,
        None => None,
    };
    match left {
        Some(pid) => Err(ServeError::Transient(anyhow!(
            "the engine (process {pid}) is still running"
        ))),
        None => Ok(()),
    }
}

/// The server failed by itself: whether the engine ends depends on whether it was ever ready.
async fn fail_engine(supervisor: Option<EngineSupervisor>) {
    if let Some(supervisor) = supervisor {
        supervisor.fail().await;
    }
}

/// The digest an engine started now would say: from the same arguments, and the configuration it would read.
fn configured_digest(args: &Args, spec: &SpawnSpec, config: &Config) -> anyhow::Result<String> {
    // A file that exists is compared by its canonical path, so that a link to it is seen as the file it is.
    let resolved = |path: &Path| path.canonicalize().unwrap_or_else(|_| resolve_path(path));
    let text = match &args.config {
        // The file `serve` writes, however it is named, is not read: what is in it is about to be replaced.
        Some(path) if resolved(path) != resolved(&spec.engine_config) => {
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?
        }
        _ => config.engine_config_json(),
    };
    let engine = serde_json::from_str(&text).context("parsing the engine configuration")?;
    Ok(config_digest(args, &engine)?)
}

/// What differs between the engine that answers and the one configured, by name of the field only.
fn differences(identity: &EngineIdentity, digest: &str) -> Vec<&'static str> {
    let mut differs = Vec::new();
    if identity.version != env!("CARGO_PKG_VERSION") {
        differs.push("version");
    }
    if identity.config_digest.as_deref() != Some(digest) {
        differs.push("configuration");
    }
    if !identity.outlives {
        differs.push("it does not outlive its server");
    }
    differs
}

/// What one question to the engine socket found. What carries the connection that asked keeps it open.
pub(crate) enum Found {
    /// Nobody listens.
    Nobody,
    /// Somebody listens and takes no connection: its queue is full.
    Full,
    /// No connection, or no first line on it, within [`HELLO_WAIT`]: a frozen one. Who listens is here when
    /// the connection was made.
    Silent(Option<(ForeignProcess, UnixStream)>),
    /// Who listens and what it said first.
    Said(ForeignProcess, UnixStream, Greeting),
    /// Who listens could not be held.
    Unheld(HoldError),
    /// Whose it is cannot be asked.
    Denied(std::io::Error),
}

/// Connects to the engine socket, holds the process that listens and reads its first line. Nothing is sent.
pub(crate) async fn ask_engine(socket: &Path) -> Found {
    let stream = match tokio::time::timeout(HELLO_WAIT, UnixStream::connect(socket)).await {
        Err(_) => return Found::Silent(None),
        Ok(Ok(stream)) => stream,
        Ok(Err(e)) if e.kind() == std::io::ErrorKind::PermissionDenied => return Found::Denied(e),
        Ok(Err(e)) if e.kind() == std::io::ErrorKind::WouldBlock => return Found::Full,
        Ok(Err(_)) => return Found::Nobody,
    };
    let process = match ForeignProcess::of_listener(socket, &stream).await {
        Ok(process) => process,
        Err(e) => return Found::Unheld(e),
    };
    let mut reader = BufReader::new(stream);
    let greeting = tokio::time::timeout(HELLO_WAIT, read_greeting(&mut reader)).await;
    match greeting {
        Ok(greeting) => Found::Said(process, reader.into_inner(), greeting),
        Err(_) => Found::Silent(Some((process, reader.into_inner()))),
    }
}

/// Looks for an engine that is already there (`docs/engine-outlives-gateway.md` § The Gateway). `None`: there
/// is none and one is to be started. Nothing is signaled and nothing is written.
async fn find_engine(
    spec: &SpawnSpec,
    config: &Config,
) -> Result<Option<(TakenBack, String)>, ServeError> {
    // Arguments the engine refuses are its own to report, when one is started.
    let args = Args::parse(engine_arguments(spec));
    let settings_file = effective_settings_file(spec);
    let socket = &spec.socket;
    let frozen = || {
        ServeError::Transient(anyhow!(
            "an engine is already listening on {} but did not answer in {} s; it is neither ended nor \
             replaced",
            socket.display(),
            HELLO_WAIT.as_secs()
        ))
    };
    let deadline = Instant::now() + ENGINE_WAIT;
    let mut full_since = None;
    loop {
        let found = ask_engine(socket).await;
        // A queue that was full and takes a connection again is timed from the start the next time.
        if !matches!(found, Found::Full) {
            full_since = None;
        }
        // What an arm takes out of `found` is dropped with the arm, so no connection is held over the pause.
        let waiting_for = match found {
            Found::Silent(_) => return Err(frozen()),
            Found::Said(process, stream, greeting) => match greeting {
                Greeting::Hello(identity) => {
                    let unknown = || {
                        format!(
                            "cannot tell whether the engine on {} is the one configured here",
                            socket.display()
                        )
                    };
                    let args = args
                        .as_ref()
                        .map_err(|e| ServeError::Permanent(anyhow!("{e}").context(unknown())))?;
                    let digest = configured_digest(args, spec, config)
                        .with_context(unknown)
                        .map_err(classify_permanent_or_io)?;
                    let differs = differences(&identity, &digest);
                    if !differs.is_empty() {
                        return Err(ServeError::Permanent(anyhow!(
                            "the engine on {} is not the one configured here (differs: {}); it is left as \
                             it is: stop it with `tickbrew engine-stop` and start again",
                            socket.display(),
                            differs.join(", ")
                        )));
                    }
                    hang_up(stream).await;
                    let settings_file = settings_file.clone();
                    let engine = TakenBack {
                        process,
                        settings_file,
                    };
                    return Ok(Some((engine, identity.run_id)));
                }
                Greeting::Busy => "it serves another client",
                Greeting::Closed => "it closes the connection before its hello",
                Greeting::NotAnEngine(reason) => {
                    return Err(ServeError::Permanent(anyhow!(
                        "what listens on {} is not an engine: {reason}",
                        socket.display()
                    )));
                }
            },
            Found::Unheld(HoldError::NotOurs) => {
                return Err(ServeError::Permanent(anyhow!(
                    "what listens on {} is not a process of this user",
                    socket.display()
                )));
            }
            Found::Unheld(HoldError::Changed) => {
                "it does not stay the same process when asked again"
            }
            Found::Unheld(HoldError::Failed(e)) => {
                return Err(ServeError::Transient(
                    anyhow::Error::new(e).context("holding the engine process"),
                ));
            }
            Found::Denied(e) => {
                return Err(ServeError::Permanent(anyhow!(
                    "cannot tell whose process listens on {}: {e}",
                    socket.display()
                )));
            }
            // A full queue: somebody listens and takes no connection.
            Found::Full => {
                if full_since.get_or_insert_with(Instant::now).elapsed() >= HELLO_WAIT {
                    return Err(frozen());
                }
                "it takes no connection"
            }
            // Nobody listens. An engine holds its settings file from before it listens until it has ended.
            Found::Nobody if !is_locked(&lock_path_for(&settings_file)) => return Ok(None),
            Found::Nobody => "its settings file is in use and it is starting or closing",
        };
        if Instant::now() >= deadline {
            return Err(ServeError::Transient(anyhow!(
                "waited {} s for the engine on {} with the settings file {}: {waiting_for}",
                ENGINE_WAIT.as_secs(),
                socket.display(),
                settings_file.display()
            )));
        }
        tokio::time::sleep(SEARCH_PAUSE).await;
    }
}

/// Ends the connection that asked and waits for the engine to end it too, so that it is free for the link.
async fn hang_up(mut stream: UnixStream) {
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        let _ = stream.shutdown().await;
        let _ = tokio::io::copy(&mut stream, &mut tokio::io::sink()).await;
    })
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_args(args: &[&str]) -> Result<Parsed, String> {
        parse(args.iter().map(OsString::from).collect())
    }

    #[test]
    fn state_directory_resolution_ignores_empty_and_relative_xdg() {
        for xdg in [None, Some(""), Some("relative")] {
            assert_eq!(
                resolve_state_dir(xdg.map(OsString::from), Some(OsString::from("/fake-home")))
                    .unwrap(),
                PathBuf::from("/fake-home/.local/state/tickbrew")
            );
        }
        assert_eq!(
            resolve_state_dir(Some(OsString::from("/state")), None).unwrap(),
            PathBuf::from("/state/tickbrew")
        );
        assert!(
            resolve_state_dir(None, None)
                .unwrap_err()
                .to_string()
                .contains("--state-dir")
        );
    }

    #[test]
    fn relative_home_is_refused_and_named() {
        for xdg in [None, Some("relative")] {
            let error = resolve_state_dir(xdg.map(OsString::from), Some("relative-home".into()))
                .unwrap_err()
                .to_string();
            assert!(error.contains("HOME"), "{error}");
            assert!(error.contains("--state-dir"), "{error}");
        }
    }

    #[test]
    fn state_directory_is_invalid_with_external_engine() {
        let Err(error) = parse_args(&[
            "--state-dir",
            "/unused",
            "--no-spawn-engine",
            "--engine-socket",
            "/unused.sock",
        ]) else {
            panic!("expected usage error")
        };
        assert!(error.contains("--state-dir"), "{error}");
    }

    #[test]
    fn health_socket_parses_with_and_without_spawn_engine() {
        let Ok(Parsed::Run(o)) = parse_args(&["--health-socket", "/tmp/custom-health.sock"]) else {
            panic!("expected valid options");
        };
        assert_eq!(
            o.health_socket,
            Some(PathBuf::from("/tmp/custom-health.sock"))
        );

        let Ok(Parsed::Run(o)) = parse_args(&[
            "--no-spawn-engine",
            "--engine-socket",
            "/tmp/e.sock",
            "--health-socket",
            "/tmp/h.sock",
        ]) else {
            panic!("expected valid options with --no-spawn-engine");
        };
        assert_eq!(o.health_socket, Some(PathBuf::from("/tmp/h.sock")));
    }

    #[test]
    fn startup_exit_error_maps_only_exit_2_to_permanent() {
        use std::os::unix::process::ExitStatusExt;
        let log = Path::new("engine.log");
        assert_eq!(
            startup_exit_error(
                Some(std::process::ExitStatus::from_raw(2 << 8)),
                "during startup",
                log
            )
            .code(),
            2
        );
        assert_eq!(
            startup_exit_error(
                Some(std::process::ExitStatus::from_raw(2 << 8)),
                "right after startup",
                log
            )
            .code(),
            2
        );
        assert_eq!(
            startup_exit_error(
                Some(std::process::ExitStatus::from_raw(1 << 8)),
                "during startup",
                log
            )
            .code(),
            1
        );
        assert_eq!(
            startup_exit_error(
                Some(std::process::ExitStatus::from_raw(9)),
                "during startup",
                log
            )
            .code(),
            1
        );
        assert_eq!(
            startup_exit_error(None, "right after startup", log).code(),
            1
        );
    }

    #[test]
    fn help_only_in_flag_position() {
        assert!(matches!(parse_args(&["--help"]), Ok(Parsed::Help)));
        let Ok(Parsed::Run(o)) = parse_args(&["--engine-arg", "--help"]) else {
            panic!("--engine-arg --help must pass the value through");
        };
        assert_eq!(o.engine_args, [OsString::from("--help")]);
    }

    #[test]
    fn serve_writes_the_configured_cache_database_to_the_engine_config() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.json");
        let engine_path = dir.path().join("engine-config.json");
        let cache = serde_json::json!({"type":"redis","host":"127.0.0.1","port":6390});
        let config_file = serde_json::json!({
            "users": [{"name":"alice","token":"dev-alice"}],
            "accounts": [{"id":"SIM-001","owner":"alice","currency":"USD","starting_balance":"1000000"}],
            "instruments": [{"symbol":"SYN","tick_size":"0.25","size_increment":"1","quote_currency":"USD","start_price":"100.00","top_size":"10"}],
            "cache_database": cache,
        });
        std::fs::write(&path, config_file.to_string()).unwrap();
        let mut config = Config::dev(dir.path().join("engine.sock"));
        config.load_file(&path).unwrap();
        write_engine_config(&engine_path, &config).unwrap();

        let written: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&engine_path).unwrap()).unwrap();
        assert_eq!(written["cache_database"], cache);
        assert!(written.get("users").is_none());
        assert!(written["accounts"][0].get("owner").is_none());
    }

    #[tokio::test]
    async fn shutdown_signal_between_selects_is_not_lost() {
        for sig in [rustix::process::Signal::TERM, rustix::process::Signal::INT] {
            let mut shutdown = ShutdownSignals::new().unwrap();

            // First select completes normally (as `build` does), keeping the signal streams alive.
            tokio::select! {
                biased;
                () = shutdown.wait() => panic!("unexpected signal before sending one"),
                () = tokio::task::yield_now() => {}
            }

            // Signal arrives between selects (e.g. during confirm_started / bind).
            rustix::process::kill_process(rustix::process::getpid(), sig).unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;

            // Both `poll_received()` and a subsequent `wait()` observe the signal cleanly.
            tokio::time::timeout(std::time::Duration::from_millis(200), shutdown.wait())
                .await
                .unwrap_or_else(|_| {
                    panic!("signal {sig:?} sent between the two select! blocks was lost")
                });
            assert!(shutdown.poll_received());
        }
    }

    #[test]
    fn classify_permanent_or_io_routes_transient_io_to_1_and_permanent_or_non_io_to_2() {
        let dir = tempfile::tempdir().unwrap();

        // Missing config file -> NotFound I/O error -> 2.
        let mut cfg = Config::dev(dir.path().join("engine.sock"));
        let missing_err = cfg.load_file(&dir.path().join("missing.json")).unwrap_err();
        assert_eq!(classify_permanent_or_io(missing_err).code(), 2);

        // Invalid JSON -> non-I/O error -> 2.
        let bad_json = dir.path().join("bad.json");
        std::fs::write(&bad_json, "{").unwrap();
        let parse_err = cfg.load_file(&bad_json).unwrap_err();
        assert_eq!(classify_permanent_or_io(parse_err).code(), 2);

        // Invalid UTF-8 -> InvalidData I/O error -> 2.
        let bad_utf8 = dir.path().join("bad-utf8.json");
        std::fs::write(&bad_utf8, [0xff, 0xfe]).unwrap();
        let utf8_err = cfg.load_file(&bad_utf8).unwrap_err();
        assert_eq!(classify_permanent_or_io(utf8_err).code(), 2);

        // Regular file or symlink passed to private_dir -> non-I/O error -> 2.
        let regular = dir.path().join("regular");
        std::fs::write(&regular, "x").unwrap();
        assert_eq!(
            classify_permanent_or_io(private_dir(&regular).unwrap_err()).code(),
            2
        );
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(dir.path(), &link).unwrap();
        assert_eq!(
            classify_permanent_or_io(private_dir(&link).unwrap_err()).code(),
            2
        );

        // Transient I/O errors wrapped in anyhow context (like Config::load_file / private_dir) -> 1.
        for errno in [
            rustix::io::Errno::NOSPC,
            rustix::io::Errno::DQUOT,
            rustix::io::Errno::IO,
            rustix::io::Errno::NOMEM,
            rustix::io::Errno::MFILE,
        ] {
            let err = anyhow::Error::new(std::io::Error::from_raw_os_error(errno.raw_os_error()))
                .context("reading config.json");
            assert_eq!(
                classify_permanent_or_io(err).code(),
                1,
                "{errno:?} must be transient (1)"
            );
        }

        // Permanent I/O errors wrapped in anyhow context -> 2.
        for kind in [
            std::io::ErrorKind::PermissionDenied,
            std::io::ErrorKind::ReadOnlyFilesystem,
            std::io::ErrorKind::NotADirectory,
            std::io::ErrorKind::IsADirectory,
            std::io::ErrorKind::InvalidInput,
        ] {
            let err = anyhow::Error::new(std::io::Error::new(kind, "perm"))
                .context("creating runtime dir");
            assert_eq!(
                classify_permanent_or_io(err).code(),
                2,
                "{kind:?} must be permanent (2)"
            );
        }
    }

    #[tokio::test]
    async fn classify_transient_or_permanent_io_handles_locks_non_io_eloop_and_missing_exe() {
        let dir = tempfile::tempdir().unwrap();
        let rt = dir.path().join("rt");
        std::fs::create_dir(&rt).unwrap();

        // 1. Held runtime-dir lock -> 1.
        let _held_rt = lock_runtime_dir(&rt).unwrap();
        let rt_busy = lock_runtime_dir(&rt).unwrap_err();
        assert_eq!(classify_transient_or_permanent_io(rt_busy).code(), 1);

        // 2. Held engine-socket lock -> 1.
        let sock = dir.path().join("engine.sock");
        let _held_sock = lock_engine_socket(&sock, &rt).unwrap().unwrap();
        let sock_busy = lock_engine_socket(&sock, &rt).unwrap_err();
        assert_eq!(classify_transient_or_permanent_io(sock_busy).code(), 1);

        // 3. Held lock reported as an io::Error of kind WouldBlock -> 1.
        let would_block =
            anyhow::Error::new(std::io::Error::new(std::io::ErrorKind::WouldBlock, "busy"))
                .context("locking serve.lock");
        assert_eq!(classify_transient_or_permanent_io(would_block).code(), 1);
        let raw_would_block = anyhow::Error::new(std::io::Error::from_raw_os_error(
            rustix::io::Errno::WOULDBLOCK.raw_os_error(),
        ))
        .context("locking serve.lock");
        assert_eq!(
            classify_transient_or_permanent_io(raw_would_block).code(),
            1
        );

        // 4. Error without std::io::Error in its chain -> 1.
        let non_io = anyhow!("engine supervisor exited before spawning the engine");
        assert_eq!(classify_transient_or_permanent_io(non_io).code(), 1);

        // 5. Transient I/O errors -> 1.
        for errno in [
            rustix::io::Errno::NOSPC,
            rustix::io::Errno::DQUOT,
            rustix::io::Errno::IO,
            rustix::io::Errno::NOMEM,
            rustix::io::Errno::MFILE,
        ] {
            let err = anyhow::Error::new(std::io::Error::from_raw_os_error(errno.raw_os_error()))
                .context("writing engine-config.json");
            assert_eq!(
                classify_transient_or_permanent_io(err).code(),
                1,
                "{errno:?} must stay transient (1)"
            );
        }

        // 6. ELOOP and ENAMETOOLONG -> 2.
        for errno in [rustix::io::Errno::LOOP, rustix::io::Errno::NAMETOOLONG] {
            let err = anyhow::Error::new(std::io::Error::from_raw_os_error(errno.raw_os_error()))
                .context("opening engine.sock.lock");
            assert_eq!(
                classify_transient_or_permanent_io(err).code(),
                2,
                "{errno:?} must be permanent (2)"
            );
        }

        // 7. write_engine_config targeting a directory -> permanent I/O error -> 2.
        let cfg = Config::dev(sock.clone());
        let cfg_err = write_engine_config(&rt, &cfg).unwrap_err();
        assert_eq!(classify_transient_or_permanent_io(cfg_err).code(), 2);

        // 8. Missing engine executable in EngineSupervisor::start -> 1, also when an update has put it
        // back by the time the error is classified: the program is always this one.
        let replaced = dir.path().join("replaced-tickbrew-binary");
        let (sup_channels, _control) = engine_process::channel(EngineProcess {
            state: EngineProcessState::Starting,
            cause: None,
            exits: Vec::new(),
            next_start_at: None,
            pid: None,
        });
        let missing_exe_err = EngineSupervisor::start(
            SpawnSpec {
                executable: replaced.clone(),
                socket: sock.clone(),
                engine_config: rt.join("engine-config.json"),
                settings_file: dir.path().join("settings.json"),
                extra_args: Vec::new(),
                log: rt.join("engine.log"),
            },
            DEFAULT_POLICY,
            sup_channels,
        )
        .await
        .err()
        .expect("missing executable must fail");
        std::fs::write(&replaced, "").unwrap();
        assert_eq!(
            classify_transient_or_permanent_io(missing_exe_err).code(),
            1
        );

        // 9. Engine log inside missing directory in EngineSupervisor::start -> 2.
        let (sup_channels2, _control2) = engine_process::channel(EngineProcess {
            state: EngineProcessState::Starting,
            cause: None,
            exits: Vec::new(),
            next_start_at: None,
            pid: None,
        });
        let missing_log_dir_err = EngineSupervisor::start(
            SpawnSpec {
                executable: std::env::current_exe().unwrap(),
                socket: sock,
                engine_config: rt.join("engine-config.json"),
                settings_file: dir.path().join("settings.json"),
                extra_args: Vec::new(),
                log: dir.path().join("no-such-dir").join("engine.log"),
            },
            DEFAULT_POLICY,
            sup_channels2,
        )
        .await
        .err()
        .expect("missing log directory must fail");
        assert_eq!(
            classify_transient_or_permanent_io(missing_log_dir_err).code(),
            2
        );

        // 10. The engine log cannot be opened and the program is missing at once -> still 2.
        let (sup_channels3, _control3) = engine_process::channel(EngineProcess {
            state: EngineProcessState::Starting,
            cause: None,
            exits: Vec::new(),
            next_start_at: None,
            pid: None,
        });
        let gone = dir.path().join("no-such-tickbrew-binary");
        let both_err = EngineSupervisor::start(
            SpawnSpec {
                executable: gone.clone(),
                socket: dir.path().join("engine.sock"),
                engine_config: rt.join("engine-config.json"),
                settings_file: dir.path().join("settings.json"),
                extra_args: Vec::new(),
                log: dir.path().join("no-such-dir").join("engine.log"),
            },
            DEFAULT_POLICY,
            sup_channels3,
        )
        .await
        .err()
        .expect("missing log directory must fail");
        assert_eq!(classify_transient_or_permanent_io(both_err).code(), 2);
    }
}
