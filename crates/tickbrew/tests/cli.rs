//! The CLI client (`tickbrew read|watch|exec`), driven through the binary against a real `tickbrew serve` with the
//! real engine, plus fake TCP servers for the lost-reply cases.

mod common;

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener},
    process::{Child, Command, Output, Stdio},
    sync::mpsc,
    time::{Duration, Instant},
};

use common::*;
use serde_json::{Value, json};

const ALICE: &str = "dev-alice";
const BOB: &str = "dev-bob";
const ORDERS: &str = "accounts/SIM-001/orders";

fn tickbrew(server: Option<SocketAddr>, token: Option<&str>, args: &[&str]) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_tickbrew"));
    cmd.args(args)
        .env_remove("TICKBREW_SERVER")
        .env_remove("TICKBREW_TOKEN")
        .stdin(Stdio::null());
    if let Some(addr) = server {
        cmd.env("TICKBREW_SERVER", format!("http://{addr}"));
    }
    if let Some(token) = token {
        cmd.env("TICKBREW_TOKEN", token);
    }
    cmd
}

fn run(cmd: &mut Command) -> Output {
    let out = cmd.output().expect("run tickbrew");
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(!err.contains("panicked"), "the CLI panicked: {err}");
    out
}

fn code(out: &Output) -> i32 {
    out.status.code().expect("exit code")
}

fn stdout_json(out: &Output) -> Value {
    let text = String::from_utf8_lossy(&out.stdout);
    assert_eq!(
        text.lines().count(),
        1,
        "one stdout line expected: {text:?}"
    );
    serde_json::from_str(text.trim()).unwrap()
}

fn stderr_json(out: &Output) -> Value {
    let text = String::from_utf8_lossy(&out.stderr);
    assert_eq!(
        text.lines().count(),
        1,
        "one stderr line expected: {text:?}"
    );
    serde_json::from_str(text.trim()).unwrap()
}

/// A long-running CLI process whose stdout lines arrive on a channel.
struct Stream {
    child: Child,
    lines: mpsc::Receiver<String>,
}

impl Stream {
    fn start(mut cmd: Command) -> Self {
        let mut child = cmd
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                let _ = tx.send(line);
            }
        });
        Self { child, lines }
    }

    fn next(&self) -> Value {
        let line = self
            .lines
            .recv_timeout(Duration::from_secs(30))
            .expect("a line within 30 s");
        serde_json::from_str(&line).unwrap_or_else(|_| panic!("not JSON: {line:?}"))
    }

    /// Order states for `command_id` until `last`, from `order_update` lines.
    fn states(&self, command_id: &str, last: &str) -> Vec<String> {
        let mut states = Vec::new();
        loop {
            let v = self.next();
            if v["type"] == "order_update" && v["order"]["command_id"] == command_id {
                let state = v["order"]["state"].as_str().unwrap().to_owned();
                states.push(state.clone());
                if state == last {
                    return states;
                }
            }
        }
    }

    fn wait(&mut self) -> (i32, String) {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                let mut err = String::new();
                self.child
                    .stderr
                    .take()
                    .unwrap()
                    .read_to_string(&mut err)
                    .unwrap();
                return (status.code().unwrap(), err);
            }
            assert!(Instant::now() < deadline, "the CLI did not exit");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn submit_json(price: &str) -> String {
    json!({"op":"submit","symbol":"SYN","side":"buy","order_type":"limit","quantity":"1","price":price})
        .to_string()
}

fn closed_port() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

#[test]
fn ac7_a_watch_through_a_pipe_sees_the_order_submitted_by_exec_and_read_reports_it() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let log = server.command_log();
    let addr = Some(server.addr);

    let watch = Stream::start(tickbrew(addr, Some(ALICE), &["watch", ORDERS]));
    assert_eq!(watch.next()["type"], "snapshot");

    // exec generates the command_id of a submit that lacks one; the response is one JSON line.
    let out = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &["exec", ORDERS, &submit_json("100.25")],
    ));
    assert_eq!(code(&out), 0, "{out:?}");
    assert!(out.stderr.is_empty(), "{out:?}");
    let reply = stdout_json(&out);
    let command_id = reply["order"]["command_id"]
        .as_str()
        .expect("command_id")
        .to_owned();
    assert_eq!(command_id.len(), 36, "a UUID: {command_id}");
    assert_eq!(command_id.as_bytes()[14], b'4', "a UUID v4: {command_id}");
    assert!(
        ["forwarded", "received", "submitted", "accepted", "filled"]
            .contains(&reply["order"]["state"].as_str().unwrap()),
        "{reply}"
    );

    // The watch, read line by line from a pipe, sees that order reach `filled`.
    let states = watch.states(&command_id, "filled");
    assert!(
        states.contains(&"accepted".to_owned()) && states.last().unwrap() == "filled",
        "{states:?}"
    );
    assert_eq!(lines_in(&log), 1);

    // read: one JSON line; with or without the leading slash the output is identical.
    let plain = run(&mut tickbrew(addr, Some(ALICE), &["read", ORDERS]));
    let slash = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &["read", "/accounts/SIM-001/orders"],
    ));
    assert_eq!((code(&plain), code(&slash)), (0, 0));
    assert_eq!(plain.stdout, slash.stdout);
    let snapshot = stdout_json(&plain);
    assert_eq!(snapshot["orders"][0]["command_id"], command_id);
    assert_eq!(snapshot["orders"][0]["state"], "filled");

    // A token file (trailing newline trimmed) and --server instead of the environment.
    let dir = tempfile::tempdir().unwrap();
    let token_file = dir.path().join("token");
    std::fs::write(&token_file, "dev-alice\n").unwrap();
    let url = format!("http://{}", server.addr);
    let out = run(&mut tickbrew(
        None,
        None,
        &[
            "read",
            "--server",
            &url,
            "--token-file",
            token_file.to_str().unwrap(),
            "accounts",
        ],
    ));
    assert_eq!(code(&out), 0, "{out:?}");
    assert_eq!(stdout_json(&out)["accounts"][0]["account"], "SIM-001");

    // exec reads the body from stdin, both with `-` and with no argument; an explicit command_id is kept.
    for (args, id, price) in [
        (vec!["exec", ORDERS, "-"], ID_B, "100.50"),
        (vec!["exec", ORDERS], ID_C, "100.75"),
    ] {
        let mut cmd = tickbrew(addr, Some(ALICE), &args);
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = cmd.spawn().unwrap();
        let mut body: Value = serde_json::from_str(&submit_json(price)).unwrap();
        body["command_id"] = id.into();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(body.to_string().as_bytes())
            .unwrap();
        let out = child.wait_with_output().unwrap();
        assert_eq!(code(&out), 0, "{out:?}");
        assert_eq!(stdout_json(&out)["order"]["command_id"], id);
    }
    assert_eq!(lines_in(&log), 3);
}

#[test]
fn refusals_exit_3_with_the_contract_error_on_stderr_and_nothing_on_stdout() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let log = server.command_log();
    let addr = Some(server.addr);

    // 401: no token (and an unknown token), for read, watch and exec.
    for args in [
        vec!["read", "accounts"],
        vec!["watch", "accounts/SIM-001/orders"],
        vec![
            "exec",
            "accounts/SIM-001",
            r#"{"op":"revoke","user":"bob"}"#,
        ],
    ] {
        let out = run(&mut tickbrew(addr, None, &args));
        assert_eq!(code(&out), 3, "{args:?}: {out:?}");
        assert!(out.stdout.is_empty(), "{args:?}");
        assert_eq!(
            stderr_json(&out)["error"]["code"],
            "unauthenticated",
            "{args:?}"
        );
    }
    let out = run(&mut tickbrew(addr, Some("nope"), &["read", "accounts"]));
    assert_eq!(
        (code(&out), stderr_json(&out)["error"]["code"].clone()),
        (3, json!("unauthenticated"))
    );

    // 403: bob has no grant on SIM-001; the engine receives nothing.
    let out = run(&mut tickbrew(
        addr,
        Some(BOB),
        &["exec", ORDERS, &submit_json("100.25")],
    ));
    assert_eq!(code(&out), 3, "{out:?}");
    assert!(out.stdout.is_empty());
    assert_eq!(stderr_json(&out)["error"]["code"], "forbidden");
    let out = run(&mut tickbrew(addr, Some(BOB), &["watch", ORDERS]));
    assert_eq!(
        (code(&out), stderr_json(&out)["error"]["code"].clone()),
        (3, json!("forbidden"))
    );
    assert!(out.stdout.is_empty());
    assert_eq!(lines_in(&log), 0);

    // 404 and 400 are refusals too.
    let out = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &["read", "market/XYZ/quotes"],
    ));
    assert_eq!(
        (code(&out), stderr_json(&out)["error"]["code"].clone()),
        (3, json!("not_found"))
    );
    let out = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &["exec", ORDERS, r#"{"op":"nonsense"}"#],
    ));
    assert_eq!(
        (code(&out), stderr_json(&out)["error"]["code"].clone()),
        (3, json!("invalid"))
    );
    assert!(out.stdout.is_empty());

    // watch closed by grant_revoked: the closing line is printed on stdout and the exit code is 3.
    let out = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &[
            "exec",
            "accounts/SIM-001",
            r#"{"op":"grant","user":"bob","rights":["read"]}"#,
        ],
    ));
    assert_eq!(code(&out), 0, "{out:?}");
    let mut bob = Stream::start(tickbrew(
        addr,
        Some(BOB),
        &["watch", "/accounts/SIM-001/orders"],
    ));
    assert_eq!(bob.next()["type"], "snapshot");
    let out = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &[
            "exec",
            "accounts/SIM-001",
            r#"{"op":"revoke","user":"bob"}"#,
        ],
    ));
    assert_eq!(code(&out), 0, "{out:?}");
    let closed = bob.next();
    assert_eq!(
        (closed["type"].clone(), closed["reason"].clone()),
        (json!("closed"), json!("grant_revoked"))
    );
    let (status, _) = bob.wait();
    assert_eq!(status, 3);
    assert!(
        bob.lines.try_recv().is_err(),
        "nothing after the closed line"
    );
}

#[test]
fn an_unreachable_server_is_exit_4_for_every_command() {
    let addr = closed_port();
    let url = format!("http://{addr}");
    for args in [
        vec!["read", "--server", &url, "accounts"],
        vec!["watch", "--server", &url, "accounts"],
        vec![
            "exec",
            "--server",
            &url,
            "accounts/SIM-001",
            r#"{"op":"revoke","user":"bob"}"#,
        ],
    ] {
        let out = run(&mut tickbrew(None, Some(ALICE), &args));
        assert_eq!(code(&out), 4, "{args:?}: {out:?}");
        assert!(
            out.stdout.is_empty(),
            "{args:?}: the Gateway never got it, so there is no unknown line"
        );
        assert!(!out.stderr.is_empty());
    }
}

#[test]
fn exec_with_the_engine_fault_is_unknown_exit_5_and_the_engine_sees_one_submit() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(Some("exit-after-receive"));
    let log = server.command_log();
    let addr = Some(server.addr);
    let mut body: Value = serde_json::from_str(&submit_json("99.75")).unwrap();
    body["command_id"] = ID_A.into();
    let body = body.to_string();

    let out = run(&mut tickbrew(addr, Some(ALICE), &["exec", ORDERS, &body]));
    assert_eq!(code(&out), 5, "{out:?}");
    assert_eq!(
        stdout_json(&out),
        json!({"state":"unknown","command_id":ID_A,"path":ORDERS})
    );
    assert_eq!(lines_in(&log), 1, "the engine log shows exactly one submit");

    // The same command_id again: the Gateway reports the order as unknown (200); still exit 5, still not resent.
    let out = run(&mut tickbrew(addr, Some(ALICE), &["exec", ORDERS, &body]));
    assert_eq!(code(&out), 5, "{out:?}");
    assert_eq!(stdout_json(&out)["command_id"], ID_A);
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(lines_in(&log), 1, "nothing was resent");

    // A new command is refused as not forwarded: exit 4, nothing on stdout.
    let out = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &["exec", ORDERS, &submit_json("99.75")],
    ));
    assert_eq!(code(&out), 4, "{out:?}");
    assert!(out.stdout.is_empty());
    assert_eq!(stderr_json(&out)["error"]["code"], "engine_unavailable");
    assert_eq!(lines_in(&log), 1);
}

/// A fake server that accepts one connection, reads the request head and then does `after`.
fn fake_server(
    after: impl FnOnce(std::net::TcpStream) + Send + 'static,
) -> (SocketAddr, mpsc::Receiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut head = String::new();
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                break;
            }
            head += &line;
        }
        let _ = tx.send(head);
        after(stream);
    });
    (addr, rx)
}

#[test]
fn a_lost_reply_or_an_expired_client_deadline_is_unknown_and_never_resent() {
    let body = r#"{"op":"submit","command_id":"0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0a","symbol":"SYN","side":"buy","order_type":"limit","quantity":"1","price":"1"}"#;
    let expected = json!({"state":"unknown","command_id":ID_A,"path":ORDERS});

    // The connection closes after the request head, without a reply.
    let (addr, head) = fake_server(drop);
    let out = run(&mut tickbrew(
        Some(addr),
        Some(ALICE),
        &["exec", ORDERS, body],
    ));
    assert_eq!(code(&out), 5, "{out:?}");
    assert_eq!(stdout_json(&out), expected);
    let head = head.recv().unwrap();
    assert!(
        head.starts_with("POST /v0/ns/accounts/SIM-001/orders HTTP/1.1"),
        "{head}"
    );
    assert!(
        head.to_lowercase()
            .contains("authorization: bearer dev-alice"),
        "{head}"
    );

    // The server never answers: the client deadline expires.
    let (addr, _head) = fake_server(|stream| {
        std::thread::sleep(Duration::from_secs(5));
        drop(stream);
    });
    let started = Instant::now();
    let out = run(&mut tickbrew(
        Some(addr),
        Some(ALICE),
        &["exec", "--timeout", "1", ORDERS, body],
    ));
    assert_eq!(code(&out), 5, "{out:?}");
    assert_eq!(stdout_json(&out), expected);
    assert!(started.elapsed() < Duration::from_secs(4));

    // read and watch report a lost reply as a transport failure (exit 1), without an unknown line.
    let (addr, _head) = fake_server(drop);
    let out = run(&mut tickbrew(
        Some(addr),
        Some(ALICE),
        &["read", "accounts"],
    ));
    assert_eq!(code(&out), 1, "{out:?}");
    assert!(out.stdout.is_empty());
}

#[test]
fn watch_ends_quietly_with_exit_0_when_stdout_is_closed() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let mut child = tickbrew(
        Some(server.addr),
        Some(ALICE),
        &["watch", "market/SYN/quotes"],
    )
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .unwrap();
    // The `| head -1` case: take one line, then close the read end of the pipe.
    let mut reader = BufReader::new(child.stdout.take().unwrap());
    let mut first = String::new();
    reader.read_line(&mut first).unwrap();
    assert!(first.contains(r#""type":"quote""#), "{first}");
    drop(reader);
    let mut watch = Stream {
        child,
        lines: mpsc::channel().1,
    };
    let (status, stderr) = watch.wait();
    assert_eq!(status, 0, "{stderr}");
    assert!(stderr.is_empty(), "no message and no panic: {stderr:?}");
}

#[test]
fn usage_errors_exit_2_with_a_message_and_usage_on_stderr() {
    let cases: Vec<(Vec<&str>, &str)> = vec![
        (
            vec!["read", "--token", "dev-alice", "accounts"],
            "TICKBREW_TOKEN",
        ),
        (
            vec!["watch", "--token=dev-alice", "accounts"],
            "--token-file",
        ),
        (
            vec!["exec", "--token", "x", "accounts/SIM-001", "{}"],
            "never accepted",
        ),
        (
            vec!["read", "--server", "https://127.0.0.1:7600", "accounts"],
            "TLS is not supported",
        ),
        (
            vec!["read", "--server", "ftp://x", "accounts"],
            "invalid server URL",
        ),
        (vec!["read"], "missing <path>"),
        (vec!["watch"], "usage: tickbrew watch"),
        (vec!["exec"], "usage: tickbrew exec"),
        (vec!["read", "--bogus", "accounts"], "unknown option"),
        (vec!["read", "accounts", "extra"], "unexpected argument"),
        (
            vec!["exec", "accounts/SIM-001", "not json"],
            "not valid JSON",
        ),
        (vec!["exec", "accounts/SIM-001", "[1]"], "JSON object"),
        (
            vec!["exec", "--timeout", "0", "accounts/SIM-001", "{}"],
            "--timeout",
        ),
        (
            vec!["read", "--token-file", "/nonexistent/token", "accounts"],
            "token file",
        ),
    ];
    for (args, expect) in cases {
        let out = run(&mut tickbrew(None, None, &args));
        assert_eq!(code(&out), 2, "{args:?}: {out:?}");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(err.contains(expect), "{args:?}: {err}");
        assert!(err.contains("usage: tickbrew"), "{args:?}: {err}");
        assert!(out.stdout.is_empty(), "{args:?}");
    }
}

#[test]
fn help_for_each_subcommand_documents_exit_codes_and_the_token_rule() {
    for command in ["read", "watch", "exec"] {
        let out = run(&mut tickbrew(None, None, &[command, "--help"]));
        assert_eq!(code(&out), 0);
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(
            text.starts_with(&format!("usage: tickbrew {command}")),
            "{text}"
        );
        for needle in ["--server", "TICKBREW_TOKEN", "--token-file", "exit codes"] {
            assert!(text.contains(needle), "{command}: {needle}");
        }
    }
    let out = run(&mut tickbrew(None, None, &["exec", "--help"]));
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("--timeout") && text.contains("unknown"));
}
