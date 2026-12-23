//! `tickbrew serve`: the Gateway, plus the engine as a supervised child process.

use std::{
    ffi::OsString,
    net::SocketAddr,
    os::unix::fs::{DirBuilderExt, MetadataExt},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::Duration,
};

use anyhow::{Context, bail};
use tickbrew_gateway::config::Config;

const USAGE: &str =
    "usage: tickbrew serve [--listen <addr>] [--static-dir <dir>] [--config <file>]
                      [--engine-arg <arg>]... [--runtime-dir <dir>] [--state-dir <dir>] [--engine-log <file>]
                      [--engine-socket <path> [--no-spawn-engine]]

  --listen <addr>         address to bind (default 127.0.0.1:7600)
  --static-dir <dir>      serve the built web client at /
  --config <file>         JSON users, accounts and instruments instead of the built-in development setup
                          (alice and bob, SIM-001 and SIM-002, SYN); the engine is started with the
                          accounts, instruments and optional ctrader and cache_database settings
                          (<runtime-dir>/engine-config.json, never users)
  --engine-arg <arg>      extra argument for the engine child (repeatable)
  --state-dir <dir>       persistent engine state (default $XDG_STATE_HOME/tickbrew or $HOME/.local/state/tickbrew)
  --runtime-dir <dir>     private directory for the engine socket and log
  --engine-log <file>     where the child's stdout and stderr go (default <runtime-dir>/engine.log)
  --engine-socket <path>  engine socket (default <runtime-dir>/engine.sock)
  --no-spawn-engine       connect to an engine started elsewhere; needs --engine-socket";

#[derive(Debug)]
struct Options {
    listen: SocketAddr,
    static_dir: Option<PathBuf>,
    config: Option<PathBuf>,
    engine_args: Vec<OsString>,
    runtime_dir: Option<PathBuf>,
    state_dir: Option<PathBuf>,
    engine_log: Option<PathBuf>,
    engine_socket: Option<PathBuf>,
    spawn_engine: bool,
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
            eprintln!("tickbrew serve: {e:#}");
            1
        }
    }
}

/// Creates (or validates) a private runtime directory: mode 0700, owned by the caller, not a symlink.
fn private_dir(path: &Path) -> anyhow::Result<()> {
    // lstat follows a symlink with a trailing slash. Preserve non-UTF-8 paths and root.
    use std::os::unix::ffi::OsStrExt;
    let bytes = path.as_os_str().as_bytes();
    let mut end = bytes.len();
    while end > 1 && bytes[end - 1] == b'/' {
        end -= 1;
    }
    let path = Path::new(std::ffi::OsStr::from_bytes(&bytes[..end]));
    match std::fs::DirBuilder::new()
        .mode(0o700)
        .recursive(true)
        .create(path)
    {
        Ok(()) => {}
        Err(e) => return Err(e).with_context(|| format!("creating {}", path.display())),
    }
    let meta = std::fs::symlink_metadata(path)?;
    if !meta.is_dir() || meta.uid() != rustix::process::geteuid().as_raw() {
        bail!(
            "{} is not a directory owned by the current user",
            path.display()
        );
    }
    std::fs::set_permissions(path, std::os::unix::fs::PermissionsExt::from_mode(0o700))?;
    Ok(())
}

fn default_runtime_dir() -> anyhow::Result<PathBuf> {
    if let Some(base) = std::env::var_os("XDG_RUNTIME_DIR") {
        return Ok(Path::new(&base).join("tickbrew"));
    }
    let uid = rustix::process::geteuid().as_raw();
    Ok(std::env::temp_dir().join(format!("tickbrew-{uid}")))
}

/// Resolve from supplied values, so tests never consult or mutate the user's environment.
fn resolve_state_dir(xdg: Option<OsString>, home: Option<OsString>) -> anyhow::Result<PathBuf> {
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

/// Takes an exclusive non-blocking advisory lock on `path` for the life of the returned file (std opens it
/// close-on-exec, so the engine child never inherits it). The file itself is never unlinked. `busy` is the
/// error when another process holds the lock.
fn lock_file(path: &Path, busy: impl FnOnce() -> String) -> anyhow::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    let file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(path)
        .with_context(|| format!("opening {}", path.display()))?;
    let locked = loop {
        match rustix::fs::flock(&file, rustix::fs::FlockOperation::NonBlockingLockExclusive) {
            Err(rustix::io::Errno::INTR) => continue,
            other => break other,
        }
    };
    match locked {
        Ok(()) => Ok(file),
        Err(rustix::io::Errno::WOULDBLOCK) => bail!("{}", busy()),
        Err(e) => Err(e).with_context(|| format!("locking {}", path.display())),
    }
}

/// Locks `<dir>/serve.lock`: one serve per runtime directory.
fn lock_runtime_dir(dir: &Path) -> anyhow::Result<std::fs::File> {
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
fn lock_engine_socket(socket: &Path, runtime_dir: &Path) -> anyhow::Result<Option<std::fs::File>> {
    let mut name = socket.as_os_str().to_owned();
    name.push(".lock");
    let lock_path = Path::new(&name);
    // An empty parent is the current directory (a bare file name).
    let parent_of = |p: &Path| match p.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
        _ => PathBuf::from("."),
    };
    let resolved = |p: &Path| match p.file_name() {
        Some(file) => parent_of(p)
            .canonicalize()
            .map_or_else(|_| p.to_path_buf(), |dir| dir.join(file)),
        None => p.to_path_buf(),
    };
    if resolved(lock_path) == resolved(&runtime_dir.join("serve.lock")) {
        return Ok(None);
    }
    // No serve can use a socket in a directory that does not exist: take no lock and let the engine report
    // its own bind error, as it always has.
    if !parent_of(lock_path).exists() {
        return Ok(None);
    }
    lock_file(lock_path, || {
        format!(
            "another tickbrew serve uses the engine socket {}",
            socket.display()
        )
    })
    .map(Some)
}

/// Who a socket file is: device, inode and change time. A freed inode number is reused at once on some
/// filesystems, so the inode alone cannot tell a replacement from the original; the change time (which a new
/// file always gets fresh) can.
type FileIdentity = (u64, u64, i64, i64);

fn identity(path: &Path) -> Option<FileIdentity> {
    use std::os::unix::fs::MetadataExt;
    std::fs::symlink_metadata(path)
        .ok()
        .map(|m| (m.dev(), m.ino(), m.ctime(), m.ctime_nsec()))
}

/// The engine child, killed when dropped. `_stdin` is the write end of the child's stdin pipe: when this
/// process dies, even by SIGKILL, the pipe closes and the engine (`--exit-on-stdin-eof`) exits too.
struct EngineChild {
    child: Child,
    _stdin: Option<std::process::ChildStdin>,
}

impl Drop for EngineChild {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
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

fn spawn_engine(
    socket: &Path,
    engine_config: &Path,
    settings_file: &Path,
    extra: &[OsString],
    log: &Path,
) -> anyhow::Result<EngineChild> {
    use std::os::unix::fs::OpenOptionsExt;
    let log_file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(log)
        .with_context(|| format!("creating engine log {}", log.display()))?;
    // The log may pre-exist with looser permissions.
    std::fs::set_permissions(log, std::os::unix::fs::PermissionsExt::from_mode(0o600))?;
    // NautilusTrader prints a banner and logs to stdout; none of it belongs on the Gateway's terminal.
    let mut child =
        Command::new(std::env::current_exe().context("locating the tickbrew executable")?)
            .arg("engine")
            .arg("--socket")
            .arg(socket)
            .arg("--config")
            .arg(engine_config)
            .arg("--settings-file")
            .arg(settings_file)
            .arg("--exit-on-stdin-eof")
            .args(extra)
            .stdin(Stdio::piped())
            .stdout(Stdio::from(log_file.try_clone()?))
            .stderr(Stdio::from(log_file))
            .spawn()
            .context("spawning the engine")?;
    let stdin = child.stdin.take();
    Ok(EngineChild {
        child,
        _stdin: stdin,
    })
}

async fn shutdown_signal() {
    use tokio::signal::unix::{SignalKind, signal};
    let Ok(mut term) = signal(SignalKind::terminate()) else {
        let _ = tokio::signal::ctrl_c().await;
        return;
    };
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
}

async fn run(options: Options) -> anyhow::Result<()> {
    let runtime_dir = match &options.runtime_dir {
        Some(dir) => dir.clone(),
        None => default_runtime_dir()?,
    };
    private_dir(&runtime_dir)?;
    // Held until `run` returns, so the socket is only ever removed by the serve that owns the directory. A
    // serve that spawns no engine owns nothing in the directory and takes no lock.
    let _lock = if options.spawn_engine {
        Some(lock_runtime_dir(&runtime_dir)?)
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

    // Held until `run` returns, after the runtime-dir lock: the socket may live outside the runtime directory.
    let _socket_lock = if options.spawn_engine {
        lock_engine_socket(&socket, &runtime_dir)?
    } else {
        None
    };

    if options.spawn_engine && std::os::unix::net::UnixStream::connect(&socket).is_ok() {
        bail!(
            "an engine is already listening on {}; refusing to start another or attach to it \
             (use --no-spawn-engine to connect to it)",
            socket.display()
        );
    }
    let mut config = Config::dev(socket.clone());
    if let Some(path) = &options.config {
        config.load_file(path)?;
    }
    config.static_dir = options.static_dir.clone();

    let settings_file = if options.spawn_engine {
        let state_dir = match &options.state_dir {
            Some(dir) => dir.clone(),
            None => {
                resolve_state_dir(std::env::var_os("XDG_STATE_HOME"), std::env::var_os("HOME"))?
            }
        };
        private_dir(&state_dir)?;
        let settings_file = state_dir.join("account-settings.json");
        Some(settings_file)
    } else {
        None
    };

    let mut child = if let Some(settings_file) = &settings_file {
        let engine_config = runtime_dir.join("engine-config.json");
        write_engine_config(&engine_config, &config)?;
        eprintln!("tickbrew: engine log: {}", log.display());
        Some(spawn_engine(
            &socket,
            &engine_config,
            settings_file,
            &options.engine_args,
            &log,
        )?)
    } else {
        None
    };

    // Build the Gateway (connect to the engine, read hello) unless the child dies first.
    let router = {
        let build = tickbrew_gateway::build(config);
        tokio::pin!(build);
        loop {
            tokio::select! {
                built = &mut build => break built?,
                () = tokio::time::sleep(Duration::from_millis(200)) => {
                    if let Some(child) = child.as_mut()
                        && let Some(status) = child.child.try_wait()? {
                            bail!("the engine exited during startup ({status}); see {}", log.display());
                    }
                }
            }
        }
    };

    // The connection must be to our own child: if it already died, the Gateway talks to someone else.
    if let Some(child) = child.as_mut()
        && let Some(status) = child.child.try_wait()?
    {
        bail!(
            "the engine exited right after startup ({status}); see {}",
            log.display()
        );
    }

    // The socket now at the path is our own engine's: remove only that file at shutdown.
    let socket_identity = if child.is_some() {
        identity(&socket)
    } else {
        None
    };

    let listener = tokio::net::TcpListener::bind(options.listen)
        .await
        .with_context(|| format!("binding {}", options.listen))?;
    // Scripts and tests read this line to learn the (possibly ephemeral) port.
    // A closed stdout must not stop the server, so a write error here is ignored.
    let _ = crate::client::out_line(&format!(
        "tickbrew: listening on http://{}",
        listener.local_addr()?
    ));

    // Open watches would keep a graceful shutdown waiting, so the signal simply ends the server.
    let served = tokio::select! {
        served = tickbrew_gateway::serve(listener, router) => served.context("serving"),
        () = shutdown_signal() => Ok(()),
    };
    // The socket file is removed only if it is still the one our engine bound (an engine started by hand,
    // which takes no lock, may have replaced it). This happens while our engine still listens, so a
    // hand-started engine cannot take the path between the check and the removal: it would refuse the live
    // socket. Only then is the child killed.
    if socket_identity.is_some() && identity(&socket) == socket_identity {
        let _ = std::fs::remove_file(&socket);
    }
    drop(child);
    served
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
}
