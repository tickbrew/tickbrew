//! One connection to the control socket of a running client: finds it, checks it before the token is sent, greets and
//! does one operation, or a session of them. Nothing is ever sent twice.

use std::{
    fs,
    io::{BufRead, Write},
    os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    net::{
        UnixStream,
        unix::{OwnedReadHalf, OwnedWriteHalf},
    },
    signal::unix::{SignalKind, signal},
    sync::mpsc,
    time::timeout,
};

use crate::client::{OK, REFUSED, TRANSPORT, UNAVAILABLE, UNKNOWN, USAGE, out_line};

/// The panic close left something open.
const NOT_EVERYTHING_CLOSED: i32 = 6;
/// What a program ended by SIGINT reports to a shell.
const INTERRUPTED: i32 = 130;
/// Longer than the 5 s after which the client withdraws a request its window has not taken.
const GREETING: Duration = Duration::from_secs(10);
/// Only for an answer that never comes: the client bounds its reads, and the panic close can take 30 s.
const ANSWER_LIMIT: Duration = Duration::from_secs(120);
/// How long a session that lost its connection waits for one more line of stdin, to say it was not sent.
const LAST_LINES: Duration = Duration::from_millis(500);

pub struct Call<'a> {
    pub verb: &'a str,
    pub path: &'a str,
    /// `None` for the `exec` that takes one body from each line of stdin.
    pub body: Option<Value>,
    pub token: &'a str,
    pub client: Option<u32>,
    /// Where the picture of a `read` of the frame goes.
    pub output: Option<&'a Path>,
}

pub fn run(call: Call<'_>) -> i32 {
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => return fail(TRANSPORT, &e.to_string()),
    };
    if call.verb == "watch"
        && let Err(e) = on_sigint(|| OK)
    {
        return fail(TRANSPORT, &format!("cannot wait for SIGINT: {e}"));
    }
    runtime.block_on(operate(call))
}

/// Ends the program at SIGINT with what `end` says, from a thread of its own: also while a write to stdout is blocked.
fn on_sigint(end: impl Fn() -> i32 + Send + 'static) -> std::io::Result<()> {
    let (ready, installed) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build();
        let runtime = match runtime {
            Ok(runtime) => runtime,
            Err(e) => return ready.send(Err(e)).unwrap_or_default(),
        };
        runtime.block_on(async {
            match signal(SignalKind::interrupt()) {
                Ok(mut interrupt) => {
                    let _ = ready.send(Ok(()));
                    if interrupt.recv().await.is_some() {
                        std::process::exit(end());
                    }
                }
                Err(e) => {
                    let _ = ready.send(Err(e));
                }
            }
        });
    });
    installed
        .recv()
        .unwrap_or_else(|_| Err(std::io::Error::other("the signal thread ended")))
}

fn fail(code: i32, message: &str) -> i32 {
    eprintln!("tickbrew control: {message}");
    code
}

struct Connection {
    lines: Lines<BufReader<OwnedReadHalf>>,
    write: OwnedWriteHalf,
}

enum Lost {
    /// The connection ended, or said nothing in time.
    NoAnswer(String),
    /// Something came that cannot be read.
    Unreadable(String),
}

impl Lost {
    fn cause(&self) -> &str {
        match self {
            Self::NoAnswer(cause) | Self::Unreadable(cause) => cause,
        }
    }
}

impl Connection {
    /// A write that fails is not told here: what the client sent before it closed says why, or the end of the stream.
    async fn send(&mut self, value: &Value) {
        let _ = self.write.write_all(format!("{value}\n").as_bytes()).await;
    }

    async fn next(&mut self) -> Result<Value, Lost> {
        match self.lines.next_line().await {
            Ok(Some(line)) => serde_json::from_str(&line)
                .map_err(|e| Lost::Unreadable(format!("the answer could not be read: {e}"))),
            Ok(None) => Err(Lost::NoAnswer(
                "no answer: the client closed the connection".to_owned(),
            )),
            Err(e) => Err(Lost::NoAnswer(format!("no answer: {e}"))),
        }
    }

    /// Sends a request and waits for its answer, at most `limit`.
    async fn ask(&mut self, request: &Value, limit: Duration) -> Result<Value, Lost> {
        timeout(limit, async {
            self.send(request).await;
            self.next().await
        })
        .await
        .unwrap_or_else(|_| Err(Lost::NoAnswer("no answer in time".to_owned())))
    }
}

/// The connection to the one client that answers, or to the one chosen. Before anything is sent the socket must be a
/// socket of this user, not a link, in a private directory, and its peer the same user.
async fn connect(chosen: Option<u32>) -> Result<Connection, i32> {
    const START: &str = "no running client was found; start it with `tickbrew-client --control`";
    let Some(dir) = std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .filter(|dir| dir.is_absolute())
    else {
        return Err(fail(UNAVAILABLE, "XDG_RUNTIME_DIR is not set"));
    };
    let dir = dir.join("tickbrew");
    let user = rustix::process::geteuid().as_raw();
    let meta = match std::fs::symlink_metadata(&dir) {
        Ok(meta) => meta,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(fail(UNAVAILABLE, START));
        }
        Err(e) => return Err(fail(UNAVAILABLE, &format!("{}: {e}", dir.display()))),
    };
    if !meta.is_dir() || meta.uid() != user || meta.mode() & 0o077 != 0 {
        let message = format!("{} is not a private directory of this user", dir.display());
        return Err(fail(UNAVAILABLE, &message));
    }
    let entries = std::fs::read_dir(&dir)
        .map_err(|e| fail(UNAVAILABLE, &format!("{}: {e}", dir.display())))?;
    let mut answering = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(pid) = name
            .to_str()
            .and_then(|name| name.strip_prefix("client-")?.strip_suffix(".sock"))
            .and_then(|pid| pid.parse::<u32>().ok())
        else {
            continue;
        };
        if chosen.is_some_and(|chosen| chosen != pid) {
            continue;
        }
        let path = entry.path();
        let own_socket = std::fs::symlink_metadata(&path)
            .is_ok_and(|meta| meta.file_type().is_socket() && meta.uid() == user);
        if !own_socket {
            continue;
        }
        // A stale socket refuses; it is passed over and left there.
        let Ok(Ok(stream)) = timeout(GREETING, UnixStream::connect(&path)).await else {
            continue;
        };
        if stream.peer_cred().is_ok_and(|peer| peer.uid() == user) {
            answering.push((pid, stream));
        }
    }
    if answering.len() > 1 {
        answering.sort_by_key(|(pid, _)| *pid);
        let pids: Vec<String> = answering.iter().map(|(pid, _)| pid.to_string()).collect();
        let message = format!(
            "several clients are running, process ids {}; choose one with --client <pid>",
            pids.join(", ")
        );
        return Err(fail(USAGE, &message));
    }
    let Some((_, stream)) = answering.pop() else {
        return Err(fail(UNAVAILABLE, START));
    };
    let (read, write) = stream.into_split();
    Ok(Connection {
        lines: BufReader::new(read).lines(),
        write,
    })
}

/// The exit code of an error of the contract.
fn error_code(error: &Value) -> i32 {
    match error["code"].as_str() {
        Some("unavailable" | "rate_limited") => UNAVAILABLE,
        _ => REFUSED,
    }
}

/// Prints an error of the contract and gives its exit code.
fn refused(error: &Value) -> i32 {
    eprintln!("{}", json!({"error": error}));
    error_code(error)
}

/// The exit code of what an `exec` was answered with: the confirmation of the panic close carries a verdict.
fn verdict_code(ok: &Value) -> i32 {
    match ok["verdict"].as_str() {
        Some("unknown") => UNKNOWN,
        Some("not_everything_closed") => NOT_EVERYTHING_CLOSED,
        Some("refused") => match ok["code"].as_str() {
            Some("engine_unavailable") => UNAVAILABLE,
            _ => REFUSED,
        },
        Some("nothing_sent") => UNAVAILABLE,
        _ => OK,
    }
}

/// Prints a line of an answer; what it was keeps its exit code when the line cannot be written.
fn answered(line: &Value, code: i32) -> (i32, bool) {
    match out_line(&line.to_string()) {
        Ok(()) => (code, true),
        Err(written) if code == OK => (written, false),
        Err(_) => (code, false),
    }
}

fn state_line(state: &str, path: &str) -> Value {
    json!({"state": state, "path": path})
}

/// From the first `exec` that is sent, SIGINT tells whether one is without its answer: the returned flag.
fn unknown_at_sigint(path: &str) -> std::io::Result<Arc<AtomicBool>> {
    let pending = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&pending);
    let path = path.to_owned();
    on_sigint(move || {
        if seen.swap(false, Ordering::SeqCst) {
            let _ = out_line(&state_line("unknown", &path).to_string());
            fail(UNKNOWN, "interrupted: the outcome is unknown")
        } else {
            INTERRUPTED
        }
    })?;
    Ok(pending)
}

/// The answer to an `exec` that was sent, unless SIGINT took it over, which then ends the program.
async fn take(
    connection: &mut Connection,
    request: &Value,
    pending: &AtomicBool,
) -> Result<Value, Lost> {
    pending.store(true, Ordering::SeqCst);
    let answer = connection.ask(request, ANSWER_LIMIT).await;
    if !pending.swap(false, Ordering::SeqCst) {
        std::future::pending::<()>().await;
    }
    answer
}

async fn operate(call: Call<'_>) -> i32 {
    let mut connection = match connect(call.client).await {
        Ok(connection) => connection,
        Err(code) => return code,
    };
    // A token is refused by closing, without a word. A read that needs no right tells that apart from an operation
    // whose answer was lost, before the operation is sent.
    connection
        .send(&json!({"hello": 1, "token": call.token}))
        .await;
    let greeting = json!({"id": 1, "op": "read", "path": "client:/", "body": {}});
    match connection.ask(&greeting, GREETING).await {
        Ok(answer) if answer.get("error").is_some() => return refused(&answer["error"]),
        Ok(_) => {}
        Err(Lost::Unreadable(cause)) => return fail(TRANSPORT, &cause),
        Err(Lost::NoAnswer(_)) => {
            return fail(
                REFUSED,
                "the client closed the connection or did not answer: it does not accept this token, or control.json \
                 is missing or invalid; nothing was sent",
            );
        }
    }
    let Some(body) = call.body else {
        return session(connection, call.path).await;
    };
    let request = json!({"id": 2, "op": call.verb, "path": call.path, "body": body});
    match call.verb {
        "watch" => watch(connection, &request).await,
        "exec" => exec(connection, &request, call.path).await,
        _ => match connection.ask(&request, ANSWER_LIMIT).await {
            Ok(answer) if answer.get("error").is_some() => refused(&answer["error"]),
            Ok(mut answer) => match call.output {
                Some(output) => save_picture(answer["ok"].take(), output),
                None => answered(&answer["ok"], OK).0,
            },
            Err(lost) => fail(TRANSPORT, lost.cause()),
        },
    }
}

/// Writes the PNG of an answer to a new file that only this user reads, and prints the rest of the answer.
fn save_picture(mut ok: Value, output: &Path) -> i32 {
    let png = ok
        .as_object_mut()
        .and_then(|ok| ok.remove("png"))
        .and_then(|png| base64_decode(png.as_str()?));
    let Some(png) = png else {
        return fail(TRANSPORT, "the answer has no picture");
    };
    let written = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(output)
        .and_then(|mut file| {
            let written = file
                // Whatever the umask took away.
                .set_permissions(fs::Permissions::from_mode(0o600))
                .and_then(|()| file.write_all(&png));
            // Half a picture is not left behind.
            written.inspect_err(|_| {
                let _ = fs::remove_file(output);
            })
        });
    match written {
        Ok(()) => answered(&ok, OK).0,
        Err(e) => fail(TRANSPORT, &format!("{}: {e}", output.display())),
    }
}

/// Base64 (RFC 4648) with its padding; `None` for anything else.
fn base64_decode(text: &str) -> Option<Vec<u8>> {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let text = text.as_bytes();
    let padding = text.iter().rev().take_while(|&&b| b == b'=').count();
    if !text.len().is_multiple_of(4) || padding > 2 {
        return None;
    }
    let mut bytes = Vec::with_capacity(text.len() / 4 * 3);
    let (mut group, mut bits) = (0u32, 0);
    for &b in &text[..text.len() - padding] {
        let value = ALPHABET.iter().position(|&a| a == b)?;
        group = (group << 6 | value as u32) & 0xffff;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            bytes.push((group >> bits) as u8);
        }
    }
    Some(bytes)
}

fn unknown(path: &str, lost: &Lost) -> i32 {
    // Whatever happens to stdout, the outcome is unknown.
    let _ = out_line(&state_line("unknown", path).to_string());
    fail(
        UNKNOWN,
        &format!(
            "{}; the outcome is unknown, and nothing is sent again",
            lost.cause()
        ),
    )
}

async fn exec(mut connection: Connection, request: &Value, path: &str) -> i32 {
    let pending = match unknown_at_sigint(path) {
        Ok(pending) => pending,
        Err(e) => return fail(TRANSPORT, &format!("cannot wait for SIGINT: {e}")),
    };
    match take(&mut connection, request, &pending).await {
        Ok(answer) if answer.get("error").is_some() => refused(&answer["error"]),
        Ok(answer) => answered(&answer["ok"], verdict_code(&answer["ok"])).0,
        Err(lost) => unknown(path, &lost),
    }
}

/// The lines of stdin, read on a thread that may be left waiting for one.
fn stdin_lines() -> mpsc::Receiver<Vec<u8>> {
    let (lines, received) = mpsc::channel(1);
    std::thread::spawn(move || {
        let mut stdin = std::io::stdin().lock();
        loop {
            let mut line = Vec::new();
            match stdin.read_until(b'\n', &mut line) {
                Ok(0) => return,
                Ok(_) => {
                    if lines.blocking_send(line).is_err() {
                        return;
                    }
                }
                Err(e) => {
                    eprintln!("tickbrew control: cannot read stdin: {e}");
                    return;
                }
            }
        }
    });
    received
}

/// Says of each line that is still to come that it was not sent. Returns how many there were.
async fn not_sent(lines: &mut mpsc::Receiver<Vec<u8>>, path: &str) -> usize {
    let mut count = 0;
    while let Ok(Some(_)) = timeout(LAST_LINES, lines.recv()).await {
        count += 1;
        if out_line(&state_line("not_sent", path).to_string()).is_err() {
            break;
        }
    }
    count
}

/// One `exec` for each line of stdin, on this connection, each sent only after the answer of the one before was
/// printed. One line of stdout for each; the exit code is that of the last, or 5 when an outcome stayed unknown.
async fn session(mut connection: Connection, path: &str) -> i32 {
    let pending = match unknown_at_sigint(path) {
        Ok(pending) => pending,
        Err(e) => return fail(TRANSPORT, &format!("cannot wait for SIGINT: {e}")),
    };
    let mut lines = stdin_lines();
    let mut code = OK;
    let mut id = 1;
    loop {
        // A connection that ended is seen before the next line is sent.
        let line = tokio::select! {
            biased;
            message = connection.next() => {
                let cause = match message {
                    Ok(message) => format!("the client said, unasked: {}", message["error"]),
                    Err(lost) => lost.cause().to_owned(),
                };
                eprintln!("tickbrew control: {cause}; the session ended");
                return if not_sent(&mut lines, path).await > 0 {
                    UNAVAILABLE
                } else {
                    TRANSPORT
                };
            }
            line = lines.recv() => line,
        };
        let Some(line) = line else {
            return code;
        };
        let body = serde_json::from_slice::<Value>(&line).ok();
        let (line, of_line) = match body.filter(Value::is_object) {
            None => {
                let message = "the line is not a JSON object; nothing was sent";
                (
                    json!({"error": {"code": "usage", "message": message}}),
                    USAGE,
                )
            }
            Some(body) => {
                id += 1;
                let request = json!({"id": id, "op": "exec", "path": path, "body": body});
                match take(&mut connection, &request, &pending).await {
                    Ok(mut answer) if answer.get("error").is_some() => {
                        let error = answer["error"].take();
                        let of_error = error_code(&error);
                        (json!({"error": error}), of_error)
                    }
                    Ok(mut answer) => {
                        let ok = answer["ok"].take();
                        let of_ok = verdict_code(&ok);
                        (ok, of_ok)
                    }
                    Err(lost) => {
                        let code = unknown(path, &lost);
                        not_sent(&mut lines, path).await;
                        return code;
                    }
                }
            }
        };
        let (of_line, written) = answered(&line, of_line);
        code = of_line;
        if !written {
            return code;
        }
    }
}

async fn watch(mut connection: Connection, request: &Value) -> i32 {
    connection.send(request).await;
    loop {
        let message = match connection.next().await {
            Ok(message) => message,
            Err(Lost::Unreadable(cause)) => return fail(TRANSPORT, &cause),
            Err(Lost::NoAnswer(_)) => {
                return fail(TRANSPORT, "the connection ended without a closing message");
            }
        };
        if message.get("error").is_some() {
            return refused(&message["error"]);
        }
        if let Some(reason) = message.get("closed") {
            let code = match reason.as_str() {
                Some("grant_revoked") => REFUSED,
                // Changes were lost.
                Some("lagged") => TRANSPORT,
                _ => OK,
            };
            return answered(&json!({"closed": reason}), code).0;
        }
        if let Err(code) = out_line(&message["event"].to_string()) {
            return code;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::base64_decode;

    /// The test vectors of RFC 4648 section 10.
    #[test]
    fn base64_has_the_vectors_of_rfc_4648() {
        for (plain, coded) in [
            ("", ""),
            ("f", "Zg=="),
            ("fo", "Zm8="),
            ("foo", "Zm9v"),
            ("foob", "Zm9vYg=="),
            ("fooba", "Zm9vYmE="),
            ("foobar", "Zm9vYmFy"),
        ] {
            assert_eq!(base64_decode(coded).as_deref(), Some(plain.as_bytes()));
        }
        for bad in ["Zg", "Zg=", "Z===", "Zm9v!A==", "Zg==Zm9v", "Zm=v"] {
            assert_eq!(base64_decode(bad), None, "{bad}");
        }
    }
}
