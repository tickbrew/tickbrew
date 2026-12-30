//! Local health Unix socket served by `tickbrew serve` and queried by `tickbrew health`
//! (`docs/gateway-recovery.md` § The contract of a server that can be watched).

use std::{
    ffi::{OsStr, OsString},
    io::{ErrorKind, Write},
    os::unix::{
        ffi::{OsStrExt, OsStringExt},
        fs::{FileTypeExt, OpenOptionsExt, PermissionsExt},
    },
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, anyhow, bail};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, BufReader},
    net::{UnixListener, UnixStream},
    sync::watch,
    task::JoinHandle,
};

use crate::engine_supervisor::{FileIdentity, identity, identity_async, now_ns, remove_file_async};

/// Default socket file name inside `<runtime-dir>`.
pub const DEFAULT_HEALTH_SOCKET_NAME: &str = "health.sock";

/// Total deadline for a `tickbrew health` query, including connecting.
pub const HEALTH_QUERY_TIMEOUT: Duration = Duration::from_secs(5);

/// Upper bound on a single health response line read by `tickbrew health`.
pub const MAX_HEALTH_LINE_BYTES: usize = 4096;

/// Backoff after an accept error (for example `EMFILE`) so the health task neither spins nor exits.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(50);

/// Deadline when probing an existing health socket to check whether another process listens on it.
const STALE_PROBE_TIMEOUT: Duration = Duration::from_millis(200);

/// Exit codes of `tickbrew health` (`docs/gateway-recovery.md`).
pub const EXIT_READY: i32 = 0;
pub const EXIT_INVALID_RESPONSE: i32 = 1;
pub const EXIT_USAGE: i32 = 2;
pub const EXIT_NOT_READY: i32 = 3;
pub const EXIT_NO_LISTENER: i32 = 4;
pub const EXIT_TIMEOUT: i32 = 5;

const USAGE: &str = "usage: tickbrew health [--runtime-dir <dir>] [--health-socket <path>]

Query the local health socket of a running `tickbrew serve` and print its JSON line.

options:
  --runtime-dir <dir>     runtime directory (default $XDG_RUNTIME_DIR/tickbrew or /tmp/tickbrew-<uid>)
  --health-socket <path>  health socket path (default <runtime-dir>/health.sock)
  -h, --help              show this help

exit codes:
  0 ready
  1 response is not a health line (not printed)
  2 wrong arguments
  3 starting or stopping
  4 nobody listens
  5 somebody listens and does not answer within 5 s (connection included)";

/// Default private runtime directory shared by `serve` and `health`.
pub fn default_runtime_dir() -> anyhow::Result<PathBuf> {
    if let Some(base) = std::env::var_os("XDG_RUNTIME_DIR") {
        return Ok(Path::new(&base).join("tickbrew"));
    }
    let uid = rustix::process::geteuid().as_raw();
    Ok(std::env::temp_dir().join(format!("tickbrew-{uid}")))
}

/// Parent directory of `path`, using `.` for a bare file name.
pub fn parent_of(path: &Path) -> PathBuf {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
        _ => PathBuf::from("."),
    }
}

/// Resolves the parent directory of `path` when possible so symlinked parents and relative paths
/// compare equal to their canonical counterparts.
pub fn resolve_path(path: &Path) -> PathBuf {
    match path.file_name() {
        Some(file) => parent_of(path)
            .canonicalize()
            .map_or_else(|_| path.to_path_buf(), |dir| dir.join(file)),
        None => path.to_path_buf(),
    }
}

/// Path of the sibling lock file `<path>.lock`.
pub fn lock_path_for(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".lock");
    PathBuf::from(name)
}

/// Takes an exclusive non-blocking advisory lock on `path` for the life of the returned file (std
/// opens it close-on-exec, so child processes never inherit it). The file itself is never unlinked.
/// `busy` builds the error message when another process holds the lock.
pub fn lock_file(path: &Path, busy: impl FnOnce() -> String) -> anyhow::Result<std::fs::File> {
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
        Err(e) => Err(lock_failed(path, e)),
    }
}

/// A lock that could not be asked for. It carries a `std::io::Error`, which [`find_io_error`] sees: it is not
/// a lock that somebody holds.
fn lock_failed(path: &Path, errno: rustix::io::Errno) -> anyhow::Error {
    anyhow::Error::new(std::io::Error::from(errno)).context(format!("locking {}", path.display()))
}

/// Whether another process holds the lock of the existing file `path`. A file that is missing or cannot be
/// opened is not held: whoever needs it next reports why.
pub fn is_locked(path: &Path) -> bool {
    let Ok(file) = std::fs::File::open(path) else {
        return false;
    };
    loop {
        match rustix::fs::flock(&file, rustix::fs::FlockOperation::NonBlockingLockExclusive) {
            Err(rustix::io::Errno::INTR) => continue,
            // Closing the file releases a lock that was free.
            other => return other == Err(rustix::io::Errno::WOULDBLOCK),
        }
    }
}

/// Lifecycle state reported by the local health socket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthState {
    Starting,
    Ready,
    Stopping,
}

impl HealthState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Ready => "ready",
            Self::Stopping => "stopping",
        }
    }

    fn from_str(s: &str) -> Option<Self> {
        match s {
            "starting" => Some(Self::Starting),
            "ready" => Some(Self::Ready),
            "stopping" => Some(Self::Stopping),
            _ => None,
        }
    }
}

/// Validated health line received from a health socket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthLine {
    pub state: HealthState,
    pub pid: u32,
    pub since: u64,
    pub doing: Option<String>,
    /// Its engine goes on without it. Absent in the line: `false`.
    pub engine_outlives: bool,
    pub raw: String,
}

/// Parses and validates a single health JSON line (without its trailing `\n`).
pub fn parse_health_line(line: &str) -> Result<HealthLine, &'static str> {
    if line.is_empty() {
        return Err("empty response");
    }
    if line.contains('\n') || line.contains('\r') {
        return Err("response contains line breaks");
    }
    let value: serde_json::Value = serde_json::from_str(line).map_err(|_| "invalid JSON")?;
    let Some(obj) = value.as_object() else {
        return Err("expected a JSON object");
    };
    let Some(state_str) = obj.get("state").and_then(|v| v.as_str()) else {
        return Err("missing or non-string \"state\"");
    };
    let Some(state) = HealthState::from_str(state_str) else {
        return Err("unknown \"state\" value");
    };
    let Some(pid_u64) = obj.get("pid").and_then(|v| v.as_u64()) else {
        return Err("missing or invalid \"pid\"");
    };
    let Ok(pid) = u32::try_from(pid_u64) else {
        return Err("\"pid\" out of range");
    };
    if pid == 0 {
        return Err("\"pid\" must be positive");
    }
    let Some(since) = obj.get("since").and_then(|v| v.as_u64()) else {
        return Err("missing or invalid \"since\"");
    };
    let doing = match obj.get("doing") {
        None => None,
        Some(v) => match v.as_str() {
            Some(text) => Some(text.to_owned()),
            None => return Err("\"doing\" must be a string"),
        },
    };
    let engine_outlives = match obj.get("engine_outlives") {
        None => false,
        Some(v) => match v.as_bool() {
            Some(outlives) => outlives,
            None => return Err("\"engine_outlives\" must be a boolean"),
        },
    };
    Ok(HealthLine {
        state,
        pid,
        since,
        doing,
        engine_outlives,
        raw: line.to_owned(),
    })
}

fn format_line(
    state: HealthState,
    pid: u32,
    since: u64,
    doing: Option<&str>,
    engine_outlives: bool,
) -> String {
    let mut obj = serde_json::Map::with_capacity(5);
    obj.insert(
        "state".into(),
        serde_json::Value::String(state.as_str().into()),
    );
    obj.insert("pid".into(), serde_json::Value::from(pid));
    obj.insert("since".into(), serde_json::Value::from(since));
    if let Some(doing) = doing {
        obj.insert("doing".into(), serde_json::Value::String(doing.into()));
    }
    // Never while stopping: a server that was asked to stop takes its engine with it.
    if engine_outlives && state != HealthState::Stopping {
        obj.insert("engine_outlives".into(), serde_json::Value::Bool(true));
    }
    let mut line = serde_json::Value::Object(obj).to_string();
    line.push('\n');
    line
}

/// Why opening the health socket failed.
#[derive(Debug)]
pub enum HealthOpenError {
    /// A person must change `--health-socket` or its directory (exit status 2).
    Invalid(anyhow::Error),
    /// Another process holds the lock or listens on the socket (exit status 1).
    Busy(anyhow::Error),
}

/// Running local health socket server owned by `tickbrew serve`.
///
/// The accept loop runs as a task on the caller's Tokio runtime (never a separate thread), so a
/// frozen runtime stops answering. On [`Self::close`] or [`Drop`], the socket file is removed only
/// if its file identity still matches the one we bound, while the lock is still held.
pub struct HealthServer {
    path: PathBuf,
    socket_identity: Option<FileIdentity>,
    pid: u32,
    state: HealthState,
    since: u64,
    doing: Option<String>,
    engine_outlives: bool,
    line_tx: watch::Sender<Arc<String>>,
    task: Option<JoinHandle<()>>,
    // Declared last so it drops after `Drop::drop` removes the socket.
    _lock: Option<std::fs::File>,
}

impl HealthServer {
    /// Validates `path`, acquires `<path>.lock` (unless `holds_serve_lock` already holds the same
    /// file as `<runtime-dir>/serve.lock`), replaces a stale socket only when nobody listens,
    /// binds mode `0600`, and starts answering `starting` on the current Tokio runtime.
    pub async fn open(
        path: PathBuf,
        engine_socket: &Path,
        runtime_dir: &Path,
        holds_serve_lock: bool,
        initial_doing: Option<&str>,
    ) -> Result<Self, HealthOpenError> {
        let bytes = path.as_os_str().as_bytes();
        if bytes.is_empty() || bytes.ends_with(b"/") || path.file_name().is_none() {
            return Err(HealthOpenError::Invalid(anyhow!(
                "invalid health socket path {}",
                path.display()
            )));
        }

        let parent = parent_of(&path);
        match std::fs::metadata(&parent) {
            Ok(meta) if meta.is_dir() => {}
            Ok(_) => {
                return Err(HealthOpenError::Invalid(anyhow!(
                    "health socket parent {} is not a directory",
                    parent.display()
                )));
            }
            Err(e) => {
                return Err(classify_health_io_error(
                    e,
                    &format!("health socket directory {}", parent.display()),
                ));
            }
        }

        let resolved_health = resolve_path(&path);
        let resolved_engine = resolve_path(engine_socket);
        let engine_canon_matches = std::fs::canonicalize(engine_socket)
            .ok()
            .is_some_and(|canon| canon == resolved_health);
        if resolved_health == resolved_engine || engine_canon_matches {
            return Err(HealthOpenError::Invalid(anyhow!(
                "health socket {} cannot be the engine socket",
                path.display()
            )));
        }

        // Reject any existing non-socket before touching `<path>.lock` so a regular file stays
        // untouched and no stray lock file is created next to it.
        check_existing_socket_type(&path)?;

        let lock_path = lock_path_for(&path);
        let reuses_serve_lock = holds_serve_lock
            && resolve_path(&lock_path) == resolve_path(&runtime_dir.join("serve.lock"));
        let lock = if reuses_serve_lock {
            None
        } else {
            let file = lock_file(&lock_path, || {
                if holds_serve_lock {
                    format!(
                        "another tickbrew serve uses the health socket {}",
                        path.display()
                    )
                } else {
                    format!(
                        "another tickbrew serve uses the health socket {} \
                         (--no-spawn-engine beside another serve in the same runtime directory \
                         needs its own --health-socket)",
                        path.display()
                    )
                }
            })
            .map_err(|e| classify_lock_error(e, &lock_path))?;
            Some(file)
        };

        // Re-check with the lock in hand before unlinking a stale socket.
        if check_existing_socket_type(&path)? {
            ensure_no_health_listener(&path).await?;
            match std::fs::remove_file(&path) {
                Ok(()) => {}
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => {
                    return Err(classify_health_io_error(
                        e,
                        &format!("removing stale health socket {}", path.display()),
                    ));
                }
            }
        }

        let listener = bind_private_socket(&path)?;
        let socket_identity = identity(&path);
        let pid = std::process::id();
        let state = HealthState::Starting;
        let since = now_ns();
        let line = Arc::new(format_line(state, pid, since, initial_doing, false));
        let (line_tx, line_rx) = watch::channel(line);
        let task = tokio::spawn(serve_loop(listener, line_rx));

        Ok(Self {
            path,
            socket_identity,
            pid,
            state,
            since,
            doing: initial_doing.map(str::to_owned),
            engine_outlives: false,
            line_tx,
            task: Some(task),
            _lock: lock,
        })
    }

    /// Updates the optional `doing` text while remaining in the current state (preserving `since`).
    pub fn set_doing(&mut self, doing: Option<&str>) {
        self.doing = doing.map(str::to_owned);
        self.publish();
    }

    /// Says, or stops saying, that the engine of this server goes on if the server dies or freezes.
    pub fn set_engine_outlives(&mut self, engine_outlives: bool) {
        self.engine_outlives = engine_outlives;
        self.publish();
    }

    /// Transitions to `ready` (the HTTP port is bound).
    pub fn set_ready(&mut self) {
        self.transition(HealthState::Ready, None);
    }

    /// Transitions to `stopping` (a stop is being attended).
    pub fn set_stopping(&mut self) {
        self.transition(HealthState::Stopping, None);
    }

    fn transition(&mut self, next: HealthState, doing: Option<&str>) {
        if self.state != next {
            self.state = next;
            self.since = now_ns();
        }
        self.doing = doing.map(str::to_owned);
        self.publish();
    }

    fn publish(&self) {
        let line = format_line(
            self.state,
            self.pid,
            self.since,
            self.doing.as_deref(),
            self.engine_outlives,
        );
        let _ = self.line_tx.send_replace(Arc::new(line));
    }

    /// Stops answering and removes the socket file only if it still belongs to this server,
    /// while the lock is still held.
    pub async fn close(mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
        if let Some(expected) = self.socket_identity.take()
            && identity_async(&self.path).await == Some(expected)
        {
            remove_file_async(&self.path).await;
        }
    }
}

impl Drop for HealthServer {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
        if let Some(expected) = self.socket_identity.take()
            && identity(&self.path) == Some(expected)
        {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

pub use tickbrew_engine::is_permanent_io_error;

/// Finds the first `std::io::Error` in an `anyhow::Error` chain, if any.
pub fn find_io_error(err: &anyhow::Error) -> Option<&std::io::Error> {
    err.chain()
        .find_map(|cause| cause.downcast_ref::<std::io::Error>())
}

/// Returns `Ok(true)` if `path` exists and is a Unix socket, `Ok(false)` if it does not exist,
/// `Err(HealthOpenError::Invalid)` if it exists as anything else (regular file, directory,
/// symlink, FIFO), and classifies inspection I/O errors through [`is_permanent_io_error`].
/// Shared with `tickbrew guard`.
pub fn check_existing_socket_type(path: &Path) -> Result<bool, HealthOpenError> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_socket() => Ok(true),
        Ok(_) => Err(HealthOpenError::Invalid(anyhow!(
            "{} exists and is not a Unix socket",
            path.display()
        ))),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(e) => Err(classify_health_io_error(
            e,
            &format!("inspecting health socket {}", path.display()),
        )),
    }
}

/// Returns `Ok(())` only when connecting proves nobody is listening (`ConnectionRefused` or
/// `NotFound`). Any other outcome (connected, timeout, `WouldBlock`, `PermissionDenied`, `EMFILE`)
/// counts as somebody listening (`Busy`, status 1) and never removes the socket file.
async fn ensure_no_health_listener(path: &Path) -> Result<(), HealthOpenError> {
    match tokio::time::timeout(STALE_PROBE_TIMEOUT, UnixStream::connect(path)).await {
        Ok(Err(e)) if matches!(e.kind(), ErrorKind::ConnectionRefused | ErrorKind::NotFound) => {
            Ok(())
        }
        Ok(Ok(stream)) => {
            drop(stream);
            Err(HealthOpenError::Busy(anyhow!(
                "another process is listening on health socket {}",
                path.display()
            )))
        }
        Err(_) => Err(HealthOpenError::Busy(anyhow!(
            "timed out probing health socket {}; refusing to replace it",
            path.display()
        ))),
        Ok(Err(e)) if e.kind() == ErrorKind::WouldBlock => Err(HealthOpenError::Busy(anyhow!(
            "another process is listening on health socket {}",
            path.display()
        ))),
        Ok(Err(e)) => Err(HealthOpenError::Busy(anyhow::Error::new(e).context(
            format!(
                "cannot verify that nobody is listening on health socket {}",
                path.display()
            ),
        ))),
    }
}

fn classify_lock_error(err: anyhow::Error, lock_path: &Path) -> HealthOpenError {
    if find_io_error(&err).is_some_and(is_permanent_io_error) {
        return HealthOpenError::Invalid(
            err.context(format!("health socket lock {}", lock_path.display())),
        );
    }
    HealthOpenError::Busy(err)
}

fn classify_health_io_error(err: std::io::Error, context: &str) -> HealthOpenError {
    let invalid = is_permanent_io_error(&err);
    let wrapped = anyhow::Error::new(err).context(context.to_owned());
    if invalid {
        HealthOpenError::Invalid(wrapped)
    } else {
        HealthOpenError::Busy(wrapped)
    }
}

/// Binds a Unix socket directly at `path` (with the lock in hand and any stale socket already
/// removed) and sets mode `0600` right after. A path too long for a Unix socket fails at bind with
/// `Invalid` (status 2); if another file appeared at `path` meanwhile, bind fails with `AddrInUse`
/// (`Busy`, status 1) and nothing is overwritten.
fn bind_private_socket(path: &Path) -> Result<UnixListener, HealthOpenError> {
    let listener = UnixListener::bind(path).map_err(|e| {
        let too_long = e.raw_os_error() == Some(rustix::io::Errno::NAMETOOLONG.raw_os_error())
            || (e.kind() == ErrorKind::InvalidInput && e.to_string().contains("SUN_LEN"));
        let ctx = if too_long {
            format!(
                "health socket path {} is too long for a Unix socket",
                path.display()
            )
        } else {
            format!("binding health socket {}", path.display())
        };
        classify_health_io_error(e, &ctx)
    })?;
    if let Err(e) = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)) {
        drop(listener);
        let _ = std::fs::remove_file(path);
        return Err(classify_health_io_error(
            e,
            &format!("setting permissions on health socket {}", path.display()),
        ));
    }
    Ok(listener)
}

/// Writes `bytes` non-blockingly and stops immediately on `WouldBlock` or any error, so a client
/// that never reads can never hold up the server.
fn write_nonblocking(stream: &UnixStream, mut bytes: &[u8]) {
    while !bytes.is_empty() {
        match stream.try_write(bytes) {
            Ok(0) => break,
            Ok(n) => bytes = &bytes[n..],
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(_) => break,
        }
    }
}

async fn serve_loop(listener: UnixListener, line_rx: watch::Receiver<Arc<String>>) {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                let line = Arc::clone(&*line_rx.borrow());
                write_nonblocking(&stream, line.as_bytes());
                drop(stream);
            }
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::Interrupted | ErrorKind::ConnectionAborted
                ) => {}
            Err(_) => {
                tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
            }
        }
    }
}

/// Result of querying a health socket with [`query`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryOutcome {
    Valid(HealthLine),
    InvalidResponse(String),
    NoListener,
    Timeout,
    ConnectError(String),
}

/// Connects to `path` and reads at most one bounded health JSON line within `timeout` (connection
/// included).
pub async fn query(path: &Path, timeout: Duration) -> QueryOutcome {
    match tokio::time::timeout(timeout, query_inner(path)).await {
        Ok(outcome) => outcome,
        Err(_) => QueryOutcome::Timeout,
    }
}

async fn query_inner(path: &Path) -> QueryOutcome {
    let stream = loop {
        match UnixStream::connect(path).await {
            Ok(stream) => break stream,
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::NotFound | ErrorKind::ConnectionRefused | ErrorKind::NotADirectory
                ) =>
            {
                return QueryOutcome::NoListener;
            }
            Err(e) => return QueryOutcome::ConnectError(e.to_string()),
        }
    };

    let mut reader = BufReader::new(stream).take((MAX_HEALTH_LINE_BYTES + 1) as u64);
    let mut buf = Vec::new();
    match reader.read_until(b'\n', &mut buf).await {
        Ok(0) => QueryOutcome::InvalidResponse("empty response".into()),
        Ok(_) => {
            if buf.len() > MAX_HEALTH_LINE_BYTES && !buf.ends_with(b"\n") {
                return QueryOutcome::InvalidResponse(format!(
                    "response exceeds {MAX_HEALTH_LINE_BYTES} bytes"
                ));
            }
            if buf.ends_with(b"\n") {
                buf.pop();
            }
            if buf.len() > MAX_HEALTH_LINE_BYTES {
                return QueryOutcome::InvalidResponse(format!(
                    "response exceeds {MAX_HEALTH_LINE_BYTES} bytes"
                ));
            }
            let Ok(text) = std::str::from_utf8(&buf) else {
                return QueryOutcome::InvalidResponse("response is not valid UTF-8".into());
            };
            match parse_health_line(text) {
                Ok(line) => QueryOutcome::Valid(line),
                Err(reason) => QueryOutcome::InvalidResponse(reason.into()),
            }
        }
        Err(e) => QueryOutcome::InvalidResponse(format!("reading response: {e}")),
    }
}

#[derive(Debug)]
struct CliOptions {
    runtime_dir: Option<PathBuf>,
    health_socket: Option<PathBuf>,
}

enum CliParsed {
    Help,
    Run(CliOptions),
}

/// Splits `--option=value`; anything else is returned whole.
pub fn split_option(arg: &OsStr) -> (OsString, Option<OsString>) {
    let bytes = arg.as_bytes();
    if bytes.starts_with(b"--")
        && let Some(i) = bytes.iter().position(|&b| b == b'=')
    {
        return (
            OsString::from_vec(bytes[..i].to_vec()),
            Some(OsString::from_vec(bytes[i + 1..].to_vec())),
        );
    }
    (arg.to_owned(), None)
}

fn parse_cli(args: Vec<OsString>) -> Result<CliParsed, String> {
    let mut out = CliOptions {
        runtime_dir: None,
        health_socket: None,
    };
    let mut it = args.into_iter();
    while let Some(arg) = it.next() {
        let (flag, inline) = split_option(&arg);
        let name = flag.to_string_lossy().into_owned();
        let mut value = |inline: Option<OsString>| -> Result<OsString, String> {
            match inline {
                Some(v) => Ok(v),
                None => it.next().ok_or_else(|| format!("{name} needs a value")),
            }
        };
        match name.as_str() {
            "-h" | "--help" => {
                if inline.is_some() {
                    return Err(format!("{name} does not take a value"));
                }
                return Ok(CliParsed::Help);
            }
            "--runtime-dir" => out.runtime_dir = Some(value(inline)?.into()),
            "--health-socket" => out.health_socket = Some(value(inline)?.into()),
            other => return Err(format!("unknown argument {other:?}")),
        }
    }
    Ok(CliParsed::Run(out))
}

fn write_stdout_line(line: &str) -> Result<(), i32> {
    let mut stdout = std::io::stdout().lock();
    match writeln!(stdout, "{line}").and_then(|()| stdout.flush()) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == ErrorKind::BrokenPipe => Err(EXIT_READY),
        Err(e) => {
            eprintln!("tickbrew health: cannot write to stdout: {e}");
            Err(EXIT_INVALID_RESPONSE)
        }
    }
}

/// Entry point for `tickbrew health [--runtime-dir <dir>] [--health-socket <path>]`.
pub fn main(args: Vec<OsString>) -> i32 {
    let options = match parse_cli(args) {
        Ok(CliParsed::Run(o)) => o,
        Ok(CliParsed::Help) => return write_stdout_line(USAGE).err().unwrap_or(EXIT_READY),
        Err(e) => {
            eprintln!("tickbrew health: {e}\n{USAGE}");
            return EXIT_USAGE;
        }
    };
    let socket = match options.health_socket {
        Some(path) => path,
        None => {
            let runtime_dir = match options.runtime_dir {
                Some(dir) => dir,
                None => match default_runtime_dir() {
                    Ok(dir) => dir,
                    Err(e) => {
                        eprintln!("tickbrew health: {e:#}");
                        return EXIT_USAGE;
                    }
                },
            };
            runtime_dir.join(DEFAULT_HEALTH_SOCKET_NAME)
        }
    };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("tickbrew health: {e}");
            return EXIT_INVALID_RESPONSE;
        }
    };
    match runtime.block_on(query(&socket, HEALTH_QUERY_TIMEOUT)) {
        QueryOutcome::Valid(line) => {
            let code = match line.state {
                HealthState::Ready => EXIT_READY,
                HealthState::Starting | HealthState::Stopping => EXIT_NOT_READY,
            };
            match write_stdout_line(&line.raw) {
                Ok(()) | Err(EXIT_READY) => code,
                Err(other) => other,
            }
        }
        QueryOutcome::InvalidResponse(reason) => {
            eprintln!(
                "tickbrew health: response from {} is not a health line: {reason}",
                socket.display()
            );
            EXIT_INVALID_RESPONSE
        }
        QueryOutcome::NoListener => {
            eprintln!(
                "tickbrew health: nobody is listening on {}",
                socket.display()
            );
            EXIT_NO_LISTENER
        }
        QueryOutcome::Timeout => {
            eprintln!(
                "tickbrew health: timed out waiting for {}",
                socket.display()
            );
            EXIT_TIMEOUT
        }
        QueryOutcome::ConnectError(reason) => {
            eprintln!(
                "tickbrew health: cannot connect to {}: {reason}",
                socket.display()
            );
            EXIT_INVALID_RESPONSE
        }
    }
}

/// Held by the tests of this library that start a process and by those that take a lock back: between its fork
/// and its exec a child still holds every lock of its parent.
#[cfg(test)]
pub(crate) static FORKS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[cfg(test)]
mod tests {
    #[test]
    fn a_lock_file_that_can_only_be_read_is_still_seen_as_held() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json.lock");
        let held = super::lock_file(&path, || "busy".to_owned()).unwrap();
        std::fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o400))
            .unwrap();
        assert!(super::is_locked(&path));
        // Unlocked, not only closed: a child of another test may still share the file for a moment.
        rustix::fs::flock(&held, rustix::fs::FlockOperation::Unlock).unwrap();
        assert!(!super::is_locked(&path));
    }

    use super::*;

    #[test]
    fn a_lock_that_cannot_be_asked_for_is_an_io_error_and_not_a_server_that_runs() {
        let error = lock_failed(Path::new("/x/serve.lock"), rustix::io::Errno::NOLCK);
        let io = find_io_error(&error).expect("an I/O error");
        assert_eq!(
            io.raw_os_error(),
            Some(rustix::io::Errno::NOLCK.raw_os_error())
        );
        assert!(format!("{error:#}").contains("locking /x/serve.lock"));
    }

    #[test]
    fn parse_health_line_reads_engine_outlives_as_a_boolean_that_is_false_when_absent() {
        let line = |extra: &str| {
            parse_health_line(&format!(r#"{{"state":"ready","pid":1,"since":1{extra}}}"#))
        };
        assert!(!line("").unwrap().engine_outlives);
        assert!(!line(r#","engine_outlives":false"#).unwrap().engine_outlives);
        assert!(line(r#","engine_outlives":true"#).unwrap().engine_outlives);
        for bad in ["1", r#""true""#, "null", "[true]"] {
            assert!(
                line(&format!(r#","engine_outlives":{bad}"#)).is_err(),
                "accepted {bad}"
            );
        }
    }

    #[test]
    fn parse_health_line_validates_fields_strictly() {
        let ok = parse_health_line(
            r#"{"state":"starting","pid":4242,"since":1767000000000000000,"doing":"waiting for the engine"}"#,
        )
        .unwrap();
        assert_eq!(ok.state, HealthState::Starting);
        assert_eq!(ok.pid, 4242);
        assert_eq!(ok.since, 1_767_000_000_000_000_000);
        assert_eq!(ok.doing.as_deref(), Some("waiting for the engine"));

        let ready =
            parse_health_line(r#"{"state":"ready","pid":1,"since":1767000000000000001}"#).unwrap();
        assert_eq!(ready.state, HealthState::Ready);
        assert_eq!(ready.doing, None);

        let stopping =
            parse_health_line(r#"{"state":"stopping","pid":9,"since":1767000000000000002}"#)
                .unwrap();
        assert_eq!(stopping.state, HealthState::Stopping);

        for bad in [
            "",
            "not json",
            "[]",
            r#"{"hello":"world"}"#,
            r#"{"state":"unknown","pid":1,"since":1}"#,
            r#"{"state":"ready","pid":0,"since":1}"#,
            r#"{"state":"ready","pid":-1,"since":1}"#,
            r#"{"state":"ready","pid":"1","since":1}"#,
            r#"{"state":"ready","pid":1,"since":1.5}"#,
            r#"{"state":"ready","pid":1,"since":"1"}"#,
            r#"{"state":"ready","pid":1,"since":1,"doing":42}"#,
            r#"{"state":"ready","pid":1,"since":1,"doing":null}"#,
        ] {
            assert!(parse_health_line(bad).is_err(), "accepted {bad}");
        }
    }

    #[tokio::test]
    async fn health_server_transitions_preserves_since_within_state_and_cleans_up_only_own_socket()
    {
        let _forks = super::FORKS.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let rt = dir.path().join("rt");
        std::fs::create_dir(&rt).unwrap();
        let health_sock = rt.join("health.sock");
        let engine_sock = rt.join("engine.sock");

        let mut server = HealthServer::open(
            health_sock.clone(),
            &engine_sock,
            &rt,
            false,
            Some("starting the engine"),
        )
        .await
        .unwrap();

        let q1 = query(&health_sock, Duration::from_secs(1)).await;
        let QueryOutcome::Valid(line1) = q1 else {
            panic!("expected valid starting line, got {q1:?}");
        };
        assert_eq!(line1.state, HealthState::Starting);
        assert_eq!(line1.doing.as_deref(), Some("starting the engine"));

        // Updating `doing` inside `starting` keeps `since`.
        server.set_doing(Some("waiting for the engine"));
        let QueryOutcome::Valid(line2) = query(&health_sock, Duration::from_secs(1)).await else {
            panic!("expected valid starting line");
        };
        assert_eq!(line2.state, HealthState::Starting);
        assert_eq!(line2.since, line1.since);
        assert_eq!(line2.doing.as_deref(), Some("waiting for the engine"));

        server.set_ready();
        let QueryOutcome::Valid(line3) = query(&health_sock, Duration::from_secs(1)).await else {
            panic!("expected valid ready line");
        };
        assert_eq!(line3.state, HealthState::Ready);
        assert!(line3.since >= line1.since);
        assert_eq!(line3.doing, None);

        server.set_stopping();
        let QueryOutcome::Valid(line4) = query(&health_sock, Duration::from_secs(1)).await else {
            panic!("expected valid stopping line");
        };
        assert_eq!(line4.state, HealthState::Stopping);
        assert!(line4.since >= line3.since);
        assert_eq!(line4.doing, None);

        server.close().await;
        assert!(!health_sock.exists());

        // If someone replaced the socket file with another file, close() must NOT delete it.
        let server2 = HealthServer::open(
            health_sock.clone(),
            &engine_sock,
            &rt,
            false,
            Some("starting"),
        )
        .await
        .unwrap();
        std::fs::remove_file(&health_sock).unwrap();
        std::fs::write(&health_sock, "replacement").unwrap();
        server2.close().await;
        assert_eq!(
            std::fs::read_to_string(&health_sock).unwrap(),
            "replacement"
        );
    }

    #[tokio::test]
    async fn health_server_reuses_held_serve_lock_when_socket_is_named_serve() {
        let dir = tempfile::tempdir().unwrap();
        let rt = dir.path().join("rt");
        std::fs::create_dir(&rt).unwrap();
        let _serve_lock = lock_file(&rt.join("serve.lock"), || "busy".into()).unwrap();
        let health_sock = rt.join("serve");
        let engine_sock = rt.join("engine.sock");

        let server = HealthServer::open(
            health_sock.clone(),
            &engine_sock,
            &rt,
            true,
            Some("starting"),
        )
        .await
        .unwrap();
        let QueryOutcome::Valid(line) = query(&health_sock, Duration::from_secs(1)).await else {
            panic!("expected valid health line");
        };
        assert_eq!(line.state, HealthState::Starting);
        server.close().await;
        assert!(!health_sock.exists());
    }

    #[tokio::test]
    async fn health_server_refuses_foreign_listener_without_lock_as_busy() {
        let dir = tempfile::tempdir().unwrap();
        let rt = dir.path().join("rt");
        std::fs::create_dir(&rt).unwrap();
        let sock = rt.join("foreign.sock");
        // Foreign listener holds no `.lock` file and never responds.
        let _foreign = std::os::unix::net::UnixListener::bind(&sock).unwrap();
        let err = HealthServer::open(
            sock.clone(),
            &rt.join("engine.sock"),
            &rt,
            false,
            Some("starting"),
        )
        .await
        .err()
        .expect("must refuse foreign listener");
        assert!(matches!(err, HealthOpenError::Busy(_)), "{err:?}");
        assert!(sock.exists(), "foreign socket must not be removed");
    }

    #[test]
    fn io_error_classifier_separates_permanent_from_transient() {
        for kind in [
            ErrorKind::InvalidInput,
            ErrorKind::InvalidData,
            ErrorKind::NotFound,
            ErrorKind::NotADirectory,
            ErrorKind::IsADirectory,
            ErrorKind::PermissionDenied,
            ErrorKind::ReadOnlyFilesystem,
        ] {
            let err = std::io::Error::new(kind, "test");
            assert!(is_permanent_io_error(&err), "{kind:?} must be permanent");
            assert!(matches!(
                classify_health_io_error(std::io::Error::new(kind, "test"), "ctx"),
                HealthOpenError::Invalid(_)
            ));
        }
        let too_long =
            std::io::Error::from_raw_os_error(rustix::io::Errno::NAMETOOLONG.raw_os_error());
        assert!(is_permanent_io_error(&too_long));
        assert!(matches!(
            classify_health_io_error(too_long, "ctx"),
            HealthOpenError::Invalid(_)
        ));
        let sym_loop = std::io::Error::from_raw_os_error(rustix::io::Errno::LOOP.raw_os_error());
        assert!(is_permanent_io_error(&sym_loop));
        assert!(matches!(
            classify_health_io_error(sym_loop, "ctx"),
            HealthOpenError::Invalid(_)
        ));

        for err in [
            std::io::Error::new(ErrorKind::StorageFull, "no space"),
            std::io::Error::new(ErrorKind::OutOfMemory, "oom"),
            std::io::Error::new(ErrorKind::AddrInUse, "in use"),
            std::io::Error::new(ErrorKind::AlreadyExists, "exists"),
            std::io::Error::from_raw_os_error(rustix::io::Errno::IO.raw_os_error()),
            std::io::Error::from_raw_os_error(rustix::io::Errno::MFILE.raw_os_error()),
            std::io::Error::from_raw_os_error(rustix::io::Errno::DQUOT.raw_os_error()),
            std::io::Error::from_raw_os_error(rustix::io::Errno::NOSPC.raw_os_error()),
            std::io::Error::from_raw_os_error(rustix::io::Errno::NOMEM.raw_os_error()),
        ] {
            assert!(!is_permanent_io_error(&err), "{err:?} must be transient");
            assert!(matches!(
                classify_health_io_error(err, "ctx"),
                HealthOpenError::Busy(_)
            ));
        }
    }

    #[tokio::test]
    async fn bind_private_socket_direct_handles_near_limit_too_long_and_existing() {
        let dir = tempfile::tempdir().unwrap();

        // Near the Unix sun_path limit (108 bytes on Linux): a direct bind succeeds even where a
        // longer temporary sibling directory would have exceeded sun_path.
        let base_len = dir.path().as_os_str().as_bytes().len();
        let target_parent_len = 98usize;
        let mut parent = dir.path().to_path_buf();
        if target_parent_len > base_len + 1 {
            let pad = "d".repeat(target_parent_len - base_len - 1);
            parent = parent.join(pad);
            std::fs::create_dir(&parent).unwrap();
        }
        let near_sock = parent.join("h.sock");
        assert!(
            near_sock.as_os_str().as_bytes().len() <= 105,
            "unexpected path len {}",
            near_sock.as_os_str().as_bytes().len()
        );
        let listener = bind_private_socket(&near_sock).unwrap();
        let mode = std::fs::symlink_metadata(&near_sock)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
        drop(listener);
        std::fs::remove_file(&near_sock).unwrap();

        // Path too long for sun_path -> Invalid (status 2), clear error, no file left.
        let too_long = dir.path().join(format!("{}.sock", "x".repeat(120)));
        let err = bind_private_socket(&too_long).unwrap_err();
        match err {
            HealthOpenError::Invalid(e) => {
                assert!(format!("{e:#}").contains("too long"), "{e:#}");
            }
            other => panic!("expected Invalid for too-long path, got {other:?}"),
        }
        assert!(!too_long.exists());

        // Something appeared at `path` meanwhile -> Busy (status 1), nothing overwritten.
        let existing = dir.path().join("raced.sock");
        std::fs::write(&existing, "do-not-overwrite").unwrap();
        let err = bind_private_socket(&existing).unwrap_err();
        assert!(matches!(err, HealthOpenError::Busy(_)), "{err:?}");
        assert_eq!(
            std::fs::read_to_string(&existing).unwrap(),
            "do-not-overwrite"
        );
    }

    #[tokio::test]
    async fn ensure_no_health_listener_treats_only_refused_and_not_found_as_nobody() {
        let dir = tempfile::tempdir().unwrap();
        assert!(
            ensure_no_health_listener(&dir.path().join("absent.sock"))
                .await
                .is_ok()
        );

        let stale = dir.path().join("stale.sock");
        {
            let _l = std::os::unix::net::UnixListener::bind(&stale).unwrap();
        }
        // A child another test is spawning holds a copy of the closed listener until its exec, so ask until it is gone.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while let Err(e) = ensure_no_health_listener(&stale).await {
            assert!(std::time::Instant::now() < deadline, "{e:?}");
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        if !rustix::process::geteuid().is_root() {
            let mode0 = dir.path().join("mode0.sock");
            let _l = std::os::unix::net::UnixListener::bind(&mode0).unwrap();
            std::fs::set_permissions(&mode0, std::fs::Permissions::from_mode(0o000)).unwrap();
            let err = ensure_no_health_listener(&mode0).await.unwrap_err();
            assert!(matches!(err, HealthOpenError::Busy(_)), "{err:?}");
            assert!(mode0.exists());
        }
    }
}
