//! One connection to the control socket of a running client: finds it, checks it before the token is sent, greets and
//! does one operation. Nothing is ever sent twice.

use std::{
    os::unix::fs::{FileTypeExt, MetadataExt},
    path::PathBuf,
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
    time::timeout,
};

use crate::client::{OK, REFUSED, TRANSPORT, UNAVAILABLE, UNKNOWN, USAGE, out_line};

/// The panic close left something open.
const NOT_EVERYTHING_CLOSED: i32 = 6;
/// Longer than the 5 s after which the client withdraws a request its window has not taken.
const GREETING: Duration = Duration::from_secs(10);

pub struct Call<'a> {
    pub verb: &'a str,
    pub path: &'a str,
    pub body: Value,
    pub token: &'a str,
    pub client: Option<u32>,
    pub timeout: Duration,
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
        && let Err(e) = succeed_at_sigint()
    {
        return fail(TRANSPORT, &format!("cannot wait for SIGINT: {e}"));
    }
    runtime.block_on(operate(call))
}

/// Ends the program with success at SIGINT, from a thread of its own: also while a write to stdout is blocked.
fn succeed_at_sigint() -> std::io::Result<()> {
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
                        std::process::exit(OK);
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

impl Connection {
    /// A write that fails is not told here: what the client sent before it closed says why, or the end of the stream.
    async fn send(&mut self, value: &Value) {
        let _ = self.write.write_all(format!("{value}\n").as_bytes()).await;
    }

    /// The next message, `None` when there will be none.
    async fn next(&mut self) -> Option<Value> {
        let line = self.lines.next_line().await.ok()??;
        serde_json::from_str(&line).ok()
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

/// Prints an error of the contract and gives its exit code.
fn refused(error: &Value) -> i32 {
    eprintln!("{}", json!({"error": error}));
    match error["code"].as_str() {
        Some("unavailable" | "rate_limited") => UNAVAILABLE,
        _ => REFUSED,
    }
}

async fn operate(call: Call<'_>) -> i32 {
    let mut connection = match connect(call.client).await {
        Ok(connection) => connection,
        Err(code) => return code,
    };
    // A token is refused by closing, without a word. A read that needs no right tells that apart from an operation
    // whose answer was lost, before the operation is sent.
    let greeted = timeout(GREETING, async {
        connection
            .send(&json!({"hello": 1, "token": call.token}))
            .await;
        connection
            .send(&json!({"id": 1, "op": "read", "path": "client:/", "body": {}}))
            .await;
        connection.next().await
    })
    .await;
    match greeted {
        Ok(Some(answer)) if answer.get("error").is_some() => return refused(&answer["error"]),
        Ok(Some(_)) => {}
        Ok(None) => {
            return fail(
                REFUSED,
                "the client closed the connection: it does not accept this token, or control.json is missing or \
                 invalid; nothing was sent",
            );
        }
        Err(_) => return fail(UNAVAILABLE, "the client did not answer; nothing was sent"),
    }
    let request = json!({"id": 2, "op": call.verb, "path": call.path, "body": call.body});
    if call.verb == "watch" {
        return watch(connection, &request).await;
    }
    let answer = timeout(call.timeout, async {
        connection.send(&request).await;
        connection.next().await
    })
    .await
    .ok()
    .flatten();
    let exec = call.verb == "exec";
    let Some(answer) = answer else {
        if !exec {
            return fail(TRANSPORT, "the client gave no answer");
        }
        // Whatever happens to stdout, the outcome is unknown.
        let _ = out_line(&json!({"state": "unknown", "path": call.path}).to_string());
        return fail(
            UNKNOWN,
            "no answer: the outcome is unknown; nothing is sent again",
        );
    };
    if answer.get("error").is_some() {
        return refused(&answer["error"]);
    }
    let ok = &answer["ok"];
    let code = match ok["verdict"].as_str() {
        Some("unknown") if exec => UNKNOWN,
        Some("not_everything_closed") if exec => NOT_EVERYTHING_CLOSED,
        Some("refused") if exec => REFUSED,
        Some("nothing_sent") if exec => UNAVAILABLE,
        _ => OK,
    };
    match out_line(&ok.to_string()) {
        Err(written) if code == OK => written,
        _ => code,
    }
}

async fn watch(mut connection: Connection, request: &Value) -> i32 {
    connection.send(request).await;
    while let Some(message) = connection.next().await {
        if message.get("error").is_some() {
            return refused(&message["error"]);
        }
        if let Some(reason) = message.get("closed") {
            return match out_line(&json!({"closed": reason}).to_string()) {
                Err(code) => code,
                Ok(()) if reason == "grant_revoked" => REFUSED,
                Ok(()) => OK,
            };
        }
        if let Err(code) = out_line(&message["event"].to_string()) {
            return code;
        }
    }
    fail(TRANSPORT, "the connection ended without a closing message")
}
