//! The socket and the connections on it. Nothing here runs on the UI thread.

use std::{
    fs::{DirBuilder, Permissions},
    io,
    os::unix::{
        fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt},
        net::{UnixListener, UnixStream as StdUnixStream},
    },
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use serde_json::Value;
use tickbrew_client_core::control::{
    RecordEntry, RecordOperation, RecordResult, SettingsLoad, SettingsStamp,
};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{UnixStream, unix::OwnedReadHalf, unix::OwnedWriteHalf},
};

use super::{
    conn::{Conn, MAX_CONNECTIONS, Pending, Refusal, Shared, locked},
    ops::{Request, Verb},
};

/// Of an agent, without its newline.
const MAX_LINE_BYTES: usize = 1024 * 1024;
/// How often the settings are looked at, to wake the window when they change.
const SETTINGS_WATCH: Duration = Duration::from_millis(250);
/// For the last line of a connection that is being closed.
const LAST_LINE: Duration = Duration::from_secs(1);

/// The socket as it was made, so that only that one is removed.
pub(super) struct Socket {
    pub path: PathBuf,
    device: u64,
    inode: u64,
}

impl Drop for Socket {
    fn drop(&mut self) {
        if let Ok(meta) = std::fs::symlink_metadata(&self.path)
            && meta.dev() == self.device
            && meta.ino() == self.inode
        {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// The directory of the sockets, of this user and closed to everybody else.
fn socket_dir(runtime_dir: &Path) -> io::Result<PathBuf> {
    let dir = runtime_dir.join("tickbrew");
    match DirBuilder::new().mode(0o700).create(&dir) {
        Err(e) if e.kind() != io::ErrorKind::AlreadyExists => return Err(e),
        _ => {}
    }
    let meta = std::fs::symlink_metadata(&dir)?;
    if !meta.is_dir()
        || meta.uid() != rustix::process::geteuid().as_raw()
        || meta.mode() & 0o077 != 0
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("{} is not a private directory of this user", dir.display()),
        ));
    }
    Ok(dir)
}

/// Removes a socket nobody listens on; anything else at `path` refuses.
fn clear_stale(path: &Path) -> io::Result<()> {
    let in_use = |what: &str| {
        io::Error::new(
            io::ErrorKind::AddrInUse,
            format!("{} {what}; it is left as it is", path.display()),
        )
    };
    let meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    if !meta.file_type().is_socket() {
        return Err(in_use("is not a socket"));
    }
    match StdUnixStream::connect(path) {
        Ok(_) => Err(in_use("is in use")),
        Err(e) if e.kind() == io::ErrorKind::ConnectionRefused => std::fs::remove_file(path),
        Err(e) => Err(e),
    }
}

/// Binds `client-<pid>.sock` with mode 0600 and no moment with another: it is made inside a fresh 0700 directory and
/// then linked at its name, which fails rather than replacing what appeared there.
pub(super) fn bind(runtime_dir: &Path) -> io::Result<(UnixListener, Socket)> {
    static SEQUENCE: AtomicUsize = AtomicUsize::new(0);
    let dir = socket_dir(runtime_dir)?;
    let pid = std::process::id();
    let path = dir.join(format!("client-{pid}.sock"));
    clear_stale(&path)?;
    // Short names: a socket path is limited to about 108 bytes. One left by another run of this pid is passed over.
    let temporary = loop {
        let n = SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let temporary = dir.join(format!(".tb-{pid}-{n}"));
        match DirBuilder::new().mode(0o700).create(&temporary) {
            Ok(()) => break temporary,
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e),
        }
    };
    let bound = temporary.join("s");
    let made = (|| {
        let listener = UnixListener::bind(&bound)?;
        std::fs::set_permissions(&bound, Permissions::from_mode(0o600))?;
        let meta = std::fs::symlink_metadata(&bound)?;
        listener.set_nonblocking(true)?;
        // Last: once the socket is at its name, nothing is left that can fail.
        std::fs::hard_link(&bound, &path)?;
        let socket = Socket {
            path,
            device: meta.dev(),
            inode: meta.ino(),
        };
        Ok((listener, socket))
    })();
    let _ = std::fs::remove_file(&bound);
    let _ = std::fs::remove_dir(&temporary);
    made
}

/// Starts the tasks of the channel on the runtime that runs this.
pub(super) fn serve(listener: tokio::net::UnixListener, shared: Arc<Shared>) {
    tokio::spawn(accept(listener, Arc::clone(&shared)));
    tokio::spawn(expire(Arc::clone(&shared)));
    tokio::spawn(watch_settings(shared));
}

async fn accept(listener: tokio::net::UnixListener, shared: Arc<Shared>) {
    let open = Arc::new(AtomicUsize::new(0));
    loop {
        let Ok((mut stream, _)) = listener.accept().await else {
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        };
        if open.load(Ordering::SeqCst) >= MAX_CONNECTIONS {
            refused_connection(&shared, RecordResult::RateLimited);
            let line = Refusal::new(RecordResult::RateLimited, "too many connections").line(None);
            let _ =
                tokio::time::timeout(LAST_LINE, stream.write_all(format!("{line}\n").as_bytes()))
                    .await;
            continue;
        }
        open.fetch_add(1, Ordering::SeqCst);
        let place = Place(Arc::clone(&open));
        let shared = Arc::clone(&shared);
        tokio::spawn(async move {
            let _place = place;
            connection(stream, shared).await;
        });
    }
}

/// One of the [`MAX_CONNECTIONS`], given back when its task ends, however it does.
struct Place(Arc<AtomicUsize>);

impl Drop for Place {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A connection the window knows of, until its task ends, however it does.
struct Registered {
    shared: Arc<Shared>,
    conn: Arc<Conn>,
}

impl Drop for Registered {
    fn drop(&mut self) {
        self.shared.close(&self.conn, RecordResult::Unavailable);
        (self.shared.wake)();
    }
}

/// Withdraws the requests the UI thread does not take in time.
async fn expire(shared: Arc<Shared>) {
    loop {
        match shared.next_deadline() {
            Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
            None => shared.queued_one.notified().await,
        }
        for pending in shared.expired(Instant::now()) {
            shared.withdraw(&pending);
        }
    }
}

/// Wakes the UI thread when the settings change, so that a revoked right closes a watch of an idle window.
async fn watch_settings(shared: Arc<Shared>) {
    let mut stamp = probe(&shared).await;
    loop {
        tokio::time::sleep(SETTINGS_WATCH).await;
        let next = probe(&shared).await;
        if next != stamp {
            stamp = next;
            (shared.wake)();
        }
    }
}

/// Looks at the settings on a blocking thread: the thread of the sockets waits for no file.
async fn probe(shared: &Arc<Shared>) -> Option<SettingsStamp> {
    let shared = Arc::clone(shared);
    tokio::task::spawn_blocking(move || SettingsStamp::probe(shared.settings.path()))
        .await
        .ok()
}

enum Read {
    Line(Vec<u8>),
    TooLong,
    End,
}

/// Reads one line of at most [`MAX_LINE_BYTES`]; an unfinished one at the end of the stream is no line.
async fn read_line<R: AsyncBufRead + Unpin>(reader: &mut R) -> Read {
    let mut line = Vec::new();
    loop {
        let Ok(available) = reader.fill_buf().await else {
            return Read::End;
        };
        if available.is_empty() {
            return Read::End;
        }
        let newline = available.iter().position(|b| *b == b'\n');
        let part = newline.map_or(available, |i| &available[..i]);
        if line.len() + part.len() > MAX_LINE_BYTES {
            return Read::TooLong;
        }
        line.extend_from_slice(part);
        let used = newline.map_or(available.len(), |i| i + 1);
        reader.consume(used);
        if newline.is_some() {
            return Read::Line(line);
        }
    }
}

fn refused_connection(shared: &Shared, result: RecordResult) {
    shared.recorder.line(RecordEntry::refusal(
        RecordEntry::now_ns(),
        std::process::id(),
        None,
        None,
        RecordOperation::Connect,
        Vec::new(),
        result,
    ));
}

/// Reads the first line and tells whose connection it is.
fn greet(shared: &Shared, line: &[u8]) -> Result<Conn, RecordResult> {
    let hello: Value = serde_json::from_slice(line).map_err(|_| RecordResult::Invalid)?;
    let token = hello
        .as_object()
        .filter(|hello| hello.len() == 2 && hello.get("hello").and_then(Value::as_u64) == Some(1))
        .and_then(|hello| hello.get("token"))
        .and_then(Value::as_str)
        .ok_or(RecordResult::Invalid)?;
    let settings = match shared.settings.load().map(|snapshot| snapshot.load) {
        Ok(SettingsLoad::Loaded(settings)) => settings,
        Ok(SettingsLoad::Missing) => return Err(RecordResult::SettingsMissing),
        Ok(SettingsLoad::Invalid(_)) | Err(_) => return Err(RecordResult::SettingsInvalid),
    };
    let agent = settings
        .authenticate(token)
        .ok_or(RecordResult::AuthFailed)?;
    let digest = settings
        .agent_token_digest(agent)
        .ok_or(RecordResult::AuthFailed)?;
    Ok(Conn::new(agent.clone(), digest.clone()))
}

async fn connection(stream: UnixStream, shared: Arc<Shared>) {
    let same_user = stream
        .peer_cred()
        .is_ok_and(|peer| peer.uid() == rustix::process::geteuid().as_raw());
    if !same_user {
        refused_connection(&shared, RecordResult::AuthFailed);
        return;
    }
    let (read, write) = stream.into_split();
    let mut reader = BufReader::new(read);
    let greeted = tokio::time::timeout(shared.limits.hello, read_line(&mut reader)).await;
    let conn = match greeted {
        // It reads the settings, so on a blocking thread.
        Ok(Read::Line(line)) => {
            let shared = Arc::clone(&shared);
            tokio::task::spawn_blocking(move || greet(&shared, &line))
                .await
                .unwrap_or(Err(RecordResult::SettingsInvalid))
        }
        _ => Err(RecordResult::Invalid),
    };
    let conn = match conn {
        Ok(conn) => Arc::new(conn),
        Err(result) => {
            refused_connection(&shared, result);
            return;
        }
    };
    shared.recorder.line(RecordEntry::connection(
        RecordEntry::now_ns(),
        std::process::id(),
        Some(conn.agent.clone()),
        RecordResult::Connected,
    ));
    locked(&shared.connections).push(Arc::clone(&conn));
    let _registered = Registered {
        shared: Arc::clone(&shared),
        conn: Arc::clone(&conn),
    };
    (shared.wake)();
    tokio::select! {
        () = conn.stop.notified() => {}
        () = write_lines(&conn, write) => {}
        () = read_requests(&shared, &conn, reader) => {}
    }
}

async fn write_lines(conn: &Conn, mut write: OwnedWriteHalf) {
    loop {
        let mut line = conn.next_line().await;
        line.push('\n');
        if write.write_all(line.as_bytes()).await.is_err() {
            return;
        }
        conn.sent();
    }
}

async fn read_requests(shared: &Shared, conn: &Arc<Conn>, mut reader: BufReader<OwnedReadHalf>) {
    loop {
        conn.room().await;
        let line = match read_line(&mut reader).await {
            Read::Line(line) => line,
            Read::TooLong => {
                refused_connection_of(shared, conn, RecordResult::Invalid);
                conn.complain(
                    None,
                    Refusal::new(RecordResult::Invalid, "a line is at most 1 MiB"),
                );
                let _ = tokio::time::timeout(LAST_LINE, conn.drained()).await;
                return;
            }
            Read::End => return,
        };
        // Without an id there is nothing to answer; a second hello ends the connection too.
        let request = serde_json::from_slice::<Value>(&line)
            .ok()
            .and_then(|value| match value {
                Value::Object(object) if !object.contains_key("hello") => {
                    let id = object.get("id").and_then(Value::as_u64)?;
                    Some((id, object))
                }
                _ => None,
            });
        let Some((id, object)) = request else {
            refused_connection_of(shared, conn, RecordResult::Invalid);
            return;
        };
        receive(shared, conn, id, Request::parse(id, object));
    }
}

fn refused_connection_of(shared: &Shared, conn: &Conn, result: RecordResult) {
    shared.recorder.line(RecordEntry::refusal(
        RecordEntry::now_ns(),
        std::process::id(),
        Some(conn.agent.clone()),
        None,
        RecordOperation::Unknown,
        Vec::new(),
        result,
    ));
}

fn receive(shared: &Shared, conn: &Arc<Conn>, id: u64, request: Result<Request, &'static str>) {
    let request = match request {
        Ok(request) => request,
        Err(message) => {
            refused_connection_of(shared, conn, RecordResult::Invalid);
            conn.complain(Some(id), Refusal::new(RecordResult::Invalid, message));
            return;
        }
    };
    if let Err(refusal) = conn.admit(id, request.verb == Verb::Watch) {
        shared.record_refusal(conn, &request, refusal.result);
        conn.complain(Some(id), refusal);
        return;
    }
    shared.push(Pending {
        conn: Arc::clone(conn),
        request,
        deadline: Instant::now() + shared.limits.request,
        held: false,
    });
}
