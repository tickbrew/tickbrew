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
use std::ffi::OsString;
use std::os::unix::ffi::OsStringExt;

const ALICE: &str = "dev-alice";
const BOB: &str = "dev-bob";
const ORDERS: &str = "adapter/sim/TickBrew/sim/SIM-001/orders";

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
    json!({"op":"submit","instrument":"cfd/SYN","side":"buy","order_type":"limit","quantity":"1","price":price})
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
        &["read", "/adapter/sim/TickBrew/sim/SIM-001/orders"],
    ));
    let canonical = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &["read", "adapter:/sim/TickBrew/sim/SIM-001/orders"],
    ));
    assert_eq!((code(&plain), code(&slash), code(&canonical)), (0, 0, 0));
    assert_eq!(plain.stdout, slash.stdout);
    assert_eq!(
        plain.stdout, canonical.stdout,
        "the canonical form reads the same object"
    );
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
            "search:?kind=account",
        ],
    ));
    assert_eq!(code(&out), 0, "{out:?}");
    assert_eq!(
        stdout_json(&out)["results"][0]["path"],
        "adapter:/sim/TickBrew/sim/SIM-001"
    );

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
        vec!["read", "users:/me"],
        vec!["watch", "adapter/sim/TickBrew/sim/SIM-001/orders"],
        vec![
            "exec",
            "adapter/sim/TickBrew/sim/SIM-001",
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
    let out = run(&mut tickbrew(addr, Some("nope"), &["read", "users:/me"]));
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
        &[
            "read",
            "adapter:/sim/TickBrew/sim/SIM-001/instruments/cfd/XYZ/quotes",
        ],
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
            "adapter/sim/TickBrew/sim/SIM-001",
            r#"{"op":"grant","user":"bob","rights":["read"]}"#,
        ],
    ));
    assert_eq!(code(&out), 0, "{out:?}");
    let mut bob = Stream::start(tickbrew(
        addr,
        Some(BOB),
        &["watch", "/adapter/sim/TickBrew/sim/SIM-001/orders"],
    ));
    assert_eq!(bob.next()["type"], "snapshot");
    let out = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &[
            "exec",
            "adapter/sim/TickBrew/sim/SIM-001",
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
        vec!["read", "--server", &url, "users:/me"],
        vec!["watch", "--server", &url, "users:/me"],
        vec![
            "exec",
            "--server",
            &url,
            "adapter/sim/TickBrew/sim/SIM-001",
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
    let body = r#"{"op":"submit","command_id":"0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0a","instrument":"cfd/SYN","side":"buy","order_type":"limit","quantity":"1","price":"1"}"#;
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
        head.starts_with("POST /v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders HTTP/1.1"),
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
        &["read", "users:/me"],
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
        &[
            "watch",
            "adapter:/sim/TickBrew/sim/SIM-001/instruments/cfd/SYN/quotes",
        ],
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
            vec!["read", "--token", "dev-alice", "users:/me"],
            "TICKBREW_TOKEN",
        ),
        (
            vec!["watch", "--token=dev-alice", "users:/me"],
            "--token-file",
        ),
        (
            vec![
                "exec",
                "--token",
                "x",
                "adapter/sim/TickBrew/sim/SIM-001",
                "{}",
            ],
            "never accepted",
        ),
        (
            vec!["read", "--server", "https://127.0.0.1:7600", "users:/me"],
            "TLS is not supported",
        ),
        (
            vec!["read", "--server", "ftp://x", "users:/me"],
            "invalid server URL",
        ),
        (vec!["read"], "missing <path>"),
        (vec!["watch"], "usage: tickbrew watch"),
        (vec!["exec"], "usage: tickbrew exec"),
        (vec!["read", "--bogus", "users:/me"], "unknown option"),
        (vec!["read", "users:/me", "extra"], "unexpected argument"),
        (
            vec!["exec", "adapter/sim/TickBrew/sim/SIM-001", "not json"],
            "not valid JSON",
        ),
        (
            vec!["exec", "adapter/sim/TickBrew/sim/SIM-001", "[1]"],
            "JSON object",
        ),
        (
            vec![
                "exec",
                "--timeout",
                "0",
                "adapter/sim/TickBrew/sim/SIM-001",
                "{}",
            ],
            "--timeout",
        ),
        (
            vec!["read", "--token-file", "/nonexistent/token", "users:/me"],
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
fn exec_takes_no_query_in_its_path_and_fails_before_any_connection() {
    for path in [
        "adapter/sim/TickBrew/sim/SIM-001/orders?x=1",
        "adapter:/sim/TickBrew/sim/SIM-001/orders?x=1",
        "search:?q=eur",
    ] {
        let out = run(&mut tickbrew(None, None, &["exec", path, "{}"]));
        assert_eq!(code(&out), 2, "{path}: {out:?}");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(err.contains("exec takes no query"), "{path}: {err}");
        assert!(err.contains("usage: tickbrew exec"), "{path}: {err}");
        assert!(out.stdout.is_empty(), "{path}: nothing on stdout");
    }
    // `read` and `watch` keep accepting a query: with no server to reach they fail later than a usage error.
    for command in ["read", "watch"] {
        let out = run(&mut tickbrew(
            Some("127.0.0.1:1".parse().unwrap()),
            Some(ALICE),
            &[command, "search:?q=eur"],
        ));
        assert_eq!(code(&out), 4, "{command}: {out:?}");
        assert!(
            !String::from_utf8_lossy(&out.stderr).contains("usage: tickbrew"),
            "{command}"
        );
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

/// A stdout whose read end is already closed: every write fails with EPIPE.
fn closed_stdout() -> Stdio {
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    Stdio::from(writer)
}

fn respond(status_line: &str, body: &str) -> impl FnOnce(std::net::TcpStream) + Send + 'static {
    let reply = format!(
        "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    move |mut stream| {
        let _ = stream.write_all(reply.as_bytes());
    }
}

const SUBMIT_ID: &str = r#"{"op":"submit","command_id":"0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0a","instrument":"cfd/SYN","side":"buy","order_type":"limit","quantity":"1","price":"1"}"#;

#[test]
fn unknown_outcome_is_exit_5_even_when_stdout_is_a_closed_pipe() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(Some("exit-after-receive"));
    let out = tickbrew(
        Some(server.addr),
        Some(ALICE),
        &["exec", ORDERS, &submit_json("99.75")],
    )
    .stdout(closed_stdout())
    .stderr(Stdio::piped())
    .output()
    .unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(!err.contains("panicked"), "{err}");
    assert_eq!(code(&out), 5, "{out:?}");
    // Lost reply on a fake server, too.
    let (addr, _head) = fake_server(drop);
    let out = tickbrew(Some(addr), Some(ALICE), &["exec", ORDERS, SUBMIT_ID])
        .stdout(closed_stdout())
        .output()
        .unwrap();
    assert_eq!(code(&out), 5, "{out:?}");
}

#[test]
fn invalid_servers_and_tokens_are_usage_errors_before_any_connection() {
    let servers = [
        ("http://:7600", "invalid server URL"),
        ("http://127.0.0.1:99999", "port"),
        ("http://127.0.0.1:abc", "port"),
        ("http://127.0.0.1:", "port"),
        ("http://a:b:7600", "invalid server URL"),
    ];
    for command in ["read", "watch", "exec"] {
        for (server, expect) in servers {
            let mut args = vec![
                command,
                "--server",
                server,
                "adapter/sim/TickBrew/sim/SIM-001",
            ];
            if command == "exec" {
                args.push("{}");
            }
            let out = run(&mut tickbrew(None, None, &args));
            assert_eq!(code(&out), 2, "{args:?}: {out:?}");
            let err = String::from_utf8_lossy(&out.stderr);
            assert!(err.contains(expect), "{args:?}: {err}");
            assert!(err.contains("usage: tickbrew"), "{args:?}: {err}");
            assert!(out.stdout.is_empty());
        }
        // A token outside RFC 7230 tchar, from the environment and from a file.
        let mut args = vec![command, "adapter/sim/TickBrew/sim/SIM-001"];
        if command == "exec" {
            args.push("{}");
        }
        let out = run(&mut tickbrew(Some(closed_port()), Some("bad token"), &args));
        assert_eq!(code(&out), 2, "{command}: {out:?}");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            err.contains("token") && err.contains("usage: tickbrew"),
            "{err}"
        );
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("token");
        std::fs::write(&file, "caf\u{e9}\n").unwrap();
        let mut args = vec![
            command,
            "--token-file",
            file.to_str().unwrap(),
            "adapter/sim/TickBrew/sim/SIM-001",
        ];
        if command == "exec" {
            args.push("{}");
        }
        let out = run(&mut tickbrew(Some(closed_port()), None, &args));
        assert_eq!(code(&out), 2, "{command}: {out:?}");
    }
}

#[test]
fn malformed_servers_are_usage_errors_with_the_same_message_for_every_command() {
    let bad = [
        "http://[bad]",
        "http://[bad]:7600",
        "http://[::1",
        "http://ho\u{1}st:7600",
        "http://ho\x7fst",
        "http://h\u{e9}st:7600",
        "http://127.0.0.1:+7600",
        "http://host:",
        "http://a[b]:7600",
        "http://bad]:7600",
        "http://a{b}:7600",
        "http://a\\b:7600",
        "http://a|b",
        "http://a^b",
        "http://a`b",
        "http://a<b>",
        "http://a\"b",
        "http://[fe80::1%eth0]:7600",
        "http://[fe80::1%25eth0]:7600",
        "http://[fe80::1%]:7600",
        "http://[fe80::1%4294967296]:7600",
    ];
    for server in bad {
        let mut messages = Vec::new();
        for command in ["read", "watch", "exec"] {
            for via_env in [false, true] {
                let mut args = vec![command, "adapter/sim/TickBrew/sim/SIM-001"];
                if command == "exec" {
                    args.push("{}");
                }
                let mut cmd = tickbrew(None, None, &args);
                if via_env {
                    cmd.env("TICKBREW_SERVER", server);
                } else {
                    cmd.args(["--server", server]);
                }
                let out = run(&mut cmd);
                assert_eq!(code(&out), 2, "{command} {server:?} env={via_env}: {out:?}");
                assert!(out.stdout.is_empty());
                let err = String::from_utf8_lossy(&out.stderr).into_owned();
                let first = err.lines().next().unwrap().to_owned();
                messages.push(first.replacen(&format!("tickbrew {command}:"), "tickbrew X:", 1));
            }
        }
        assert!(
            messages.iter().all(|m| m == &messages[0]),
            "{server:?}: {messages:?}"
        );
    }
}

#[test]
fn well_formed_servers_still_connect_for_read_watch_and_exec() {
    for server in [
        "HTTP://127.0.0.1:{port}",
        "http://127.0.0.1:{port}/",
        "http://localhost:{port}",
        "http://LocalHost:{port}",
    ] {
        for command in ["read", "watch", "exec"] {
            let port = closed_port().port();
            let server = server.replace("{port}", &port.to_string());
            let mut args = vec![
                command,
                "--server",
                &server,
                "adapter/sim/TickBrew/sim/SIM-001",
            ];
            if command == "exec" {
                args.push("{}");
            }
            let out = run(&mut tickbrew(None, None, &args));
            assert_eq!(code(&out), 4, "{command} {server}: {out:?}");
        }
    }
    for server in [
        "http://[::1]:1",
        "http://[fe80::1%1]:1",
        "http://127.0.0.1:0",
        "http://127.0.0.1:65535",
    ] {
        for command in ["read", "watch", "exec"] {
            let mut args = vec![
                command,
                "--server",
                server,
                "adapter/sim/TickBrew/sim/SIM-001",
            ];
            if command == "exec" {
                args.push("{}");
            }
            let out = run(&mut tickbrew(None, None, &args));
            assert_ne!(code(&out), 2, "{command} {server}: {out:?}");
        }
    }
    // A host without a port defaults to 80; it parses (the connection may fail, but never exit 2).
    let out = run(&mut tickbrew(
        None,
        None,
        &["read", "--server", "http://localhost/", "users:/me"],
    ));
    assert_ne!(code(&out), 2, "{out:?}");
}

#[test]
fn a_non_utf8_token_in_the_environment_is_a_usage_error_and_never_printed() {
    use std::os::unix::ffi::OsStrExt;
    for command in ["read", "watch", "exec"] {
        let mut args = vec![command, "adapter/sim/TickBrew/sim/SIM-001"];
        if command == "exec" {
            args.push("{}");
        }
        let mut cmd = tickbrew(Some(closed_port()), None, &args);
        cmd.env("TICKBREW_TOKEN", std::ffi::OsStr::from_bytes(b"sec\xffret"));
        let out = run(&mut cmd);
        assert_eq!(code(&out), 2, "{command}: {out:?}");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            err.contains("TICKBREW_TOKEN is not valid UTF-8") && err.contains("usage: tickbrew"),
            "{err}"
        );
        assert!(!err.contains("sec"), "the token must not be printed: {err}");
        assert!(out.stdout.is_empty());
    }
    // Unset and empty still mean no token.
    let mut cmd = tickbrew(Some(closed_port()), None, &["read", "users:/me"]);
    cmd.env("TICKBREW_TOKEN", "");
    assert_eq!(code(&run(&mut cmd)), 4);
}

#[test]
fn a_non_utf8_server_in_the_environment_is_a_usage_error() {
    use std::os::unix::ffi::OsStrExt;
    for command in ["read", "watch", "exec"] {
        let mut args = vec![command, "adapter/sim/TickBrew/sim/SIM-001"];
        if command == "exec" {
            args.push("{}");
        }
        let mut cmd = tickbrew(None, None, &args);
        cmd.env(
            "TICKBREW_SERVER",
            std::ffi::OsStr::from_bytes(b"http://\xff"),
        );
        let out = run(&mut cmd);
        assert_eq!(code(&out), 2, "{command}: {out:?}");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            err.contains("TICKBREW_SERVER is not valid UTF-8") && err.contains("usage: tickbrew"),
            "{err}"
        );
        assert!(out.stdout.is_empty());
    }
    // Empty still means the default (127.0.0.1:7600 is not served here, so never exit 2).
    let mut cmd = tickbrew(None, None, &["read", "users:/me"]);
    cmd.env("TICKBREW_SERVER", "");
    assert_ne!(code(&run(&mut cmd)), 2);
}

#[test]
fn an_explicit_server_or_token_file_wins_over_a_non_utf8_environment_variable() {
    use std::os::unix::ffi::OsStrExt;
    let bad = std::ffi::OsStr::from_bytes(b"\xff");
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("token");
    std::fs::write(&file, "file-token\n").unwrap();
    for command in ["read", "watch", "exec"] {
        let addr = closed_port();
        let server = format!("http://{addr}");
        let mut args = vec![
            command,
            "--server",
            &server,
            "adapter/sim/TickBrew/sim/SIM-001",
        ];
        if command == "exec" {
            args.push("{}");
        }
        let mut cmd = tickbrew(None, None, &args);
        cmd.env("TICKBREW_SERVER", bad);
        let out = run(&mut cmd);
        assert_eq!(code(&out), 4, "{command}: {out:?}");
        assert!(!String::from_utf8_lossy(&out.stderr).contains("TICKBREW_SERVER"));

        let mut args = vec![
            command,
            "--token-file",
            file.to_str().unwrap(),
            "adapter/sim/TickBrew/sim/SIM-001",
        ];
        if command == "exec" {
            args.push("{}");
        }
        let mut cmd = tickbrew(Some(addr), None, &args);
        cmd.env("TICKBREW_TOKEN", bad);
        let out = run(&mut cmd);
        assert_eq!(code(&out), 4, "{command}: {out:?}");
        assert!(!String::from_utf8_lossy(&out.stderr).contains("TICKBREW_TOKEN"));
    }
}

/// A closed stdout must not stop the server: scripts that stop reading the `listening on` line keep a live serve.
#[test]
fn serve_keeps_running_when_stdout_is_closed() {
    struct Kill(std::process::Child);
    impl Drop for Kill {
        fn drop(&mut self) {
            // Its engine outlives a killed server: both are ended.
            common::kill_server(&mut self.0);
        }
    }
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let addr = closed_port();
    let child = tickbrew(None, None, &["serve"])
        .args(["--listen", &addr.to_string()])
        .arg("--runtime-dir")
        .arg(dir.path().join("rt"))
        .arg("--state-dir")
        .arg(dir.path().join("rt").join("state"))
        .arg("--engine-log")
        .arg(dir.path().join("engine.log"))
        .stdout(closed_stdout())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut child = Kill(child);
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            panic!("serve exited with {status} after its stdout was closed");
        }
        if let Ok(mut conn) = std::net::TcpStream::connect(addr) {
            conn.write_all(b"GET /v1/whoami HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
                .unwrap();
            let mut reply = String::new();
            let _ = conn.read_to_string(&mut reply);
            assert!(reply.starts_with("HTTP/1.1 401"), "{reply}");
            break;
        }
        assert!(Instant::now() < deadline, "serve never listened");
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(
        child.0.try_wait().unwrap().is_none(),
        "serve is still alive"
    );
}

#[test]
fn serve_help_ends_quietly_with_exit_0_when_stdout_is_closed() {
    let out = tickbrew(None, None, &["serve", "--help"])
        .stdout(closed_stdout())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert!(out.stderr.is_empty(), "{out:?}");
}

#[test]
fn an_empty_token_file_means_no_token() {
    let dir = tempfile::tempdir().unwrap();
    let empty = dir.path().join("empty");
    std::fs::write(&empty, "\n").unwrap();
    let (addr, head) = fake_server(respond(
        "401 Unauthorized",
        r#"{"error":{"code":"unauthorized","message":"x"}}"#,
    ));
    let out = run(&mut tickbrew(
        Some(addr),
        Some("env-token"),
        &["read", "--token-file", empty.to_str().unwrap(), "users:/me"],
    ));
    assert_eq!(code(&out), 3, "{out:?}");
    let head = head.recv().unwrap().to_lowercase();
    assert!(!head.contains("authorization"), "anonymous request: {head}");
}

/// Linux only: macOS (APFS) refuses a file name that is not valid UTF-8.
#[cfg(target_os = "linux")]
#[test]
fn a_non_utf8_token_file_path_is_accepted() {
    let dir = tempfile::tempdir().unwrap();
    let odd = dir.path().join(OsString::from_vec(b"tok\xffen".to_vec()));
    std::fs::write(&odd, "file-token\n").unwrap();
    let (addr, head) = fake_server(respond(
        "401 Unauthorized",
        r#"{"error":{"code":"unauthorized","message":"x"}}"#,
    ));
    let mut cmd = tickbrew(Some(addr), None, &["read", "users:/me"]);
    cmd.arg("--token-file").arg(&odd);
    let out = run(&mut cmd);
    assert_eq!(code(&out), 3, "{out:?}");
    assert!(
        head.recv()
            .unwrap()
            .to_lowercase()
            .contains("authorization: bearer file-token")
    );
}

#[test]
fn a_missing_option_value_and_an_invalid_one_have_distinct_messages() {
    let cases: Vec<(Vec<&str>, &str)> = vec![
        (
            vec!["read", "users:/me", "--server"],
            "--server needs a value",
        ),
        (
            vec!["exec", "x", "{}", "--timeout"],
            "--timeout needs a value",
        ),
        (
            vec!["exec", "--timeout", "abc", "x", "{}"],
            "invalid --timeout",
        ),
        (
            vec!["read", "--server", "nonsense", "users:/me"],
            "invalid server URL",
        ),
    ];
    for (args, expect) in cases {
        let out = run(&mut tickbrew(None, None, &args));
        assert_eq!(code(&out), 2, "{args:?}");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(err.contains(expect), "{args:?}: {err}");
    }
    let mut cmd = tickbrew(None, None, &["read", "users:/me", "--server"]);
    cmd.arg(OsString::from_vec(b"http://\xff".to_vec()));
    let out = run(&mut cmd);
    assert_eq!(code(&out), 2);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("--server is not valid UTF-8")
            || err.contains("of --server is not valid UTF-8"),
        "{err}"
    );
    assert!(!err.contains("needs a value"), "{err}");
}

#[test]
fn only_a_contract_engine_unavailable_503_is_exit_4() {
    let contract = r#"{"error":{"code":"engine_unavailable","message":"down"}}"#;
    let (addr, _h) = fake_server(respond("503 Service Unavailable", contract));
    let out = run(&mut tickbrew(
        Some(addr),
        Some(ALICE),
        &["exec", ORDERS, SUBMIT_ID],
    ));
    assert_eq!(code(&out), 4, "{out:?}");
    assert!(out.stdout.is_empty());

    // Any other 503 (a proxy, say) is an unexpected reply: unknown for exec, transport failure for read.
    let (addr, _h) = fake_server(respond("503 Service Unavailable", "busy"));
    let out = run(&mut tickbrew(
        Some(addr),
        Some(ALICE),
        &["exec", ORDERS, SUBMIT_ID],
    ));
    assert_eq!(code(&out), 5, "{out:?}");
    assert_eq!(
        stdout_json(&out),
        json!({"state":"unknown","command_id":ID_A,"path":ORDERS})
    );
    let (addr, _h) = fake_server(respond("503 Service Unavailable", "busy"));
    let out = run(&mut tickbrew(
        Some(addr),
        Some(ALICE),
        &["read", "users:/me"],
    ));
    assert_eq!(code(&out), 1, "{out:?}");
    assert!(out.stdout.is_empty());
}

#[test]
fn a_watch_handshake_failure_after_connecting_is_exit_1_and_the_subprotocol_is_checked() {
    // The connection closes right after the upgrade request.
    let (addr, _h) = fake_server(drop);
    let out = run(&mut tickbrew(
        Some(addr),
        Some(ALICE),
        &["watch", "users:/me"],
    ));
    assert_eq!(code(&out), 1, "{out:?}");
    assert!(out.stdout.is_empty());

    // A garbage reply.
    let (addr, _h) = fake_server(|mut s| {
        let _ = s.write_all(b"not http at all\r\n\r\n");
    });
    let out = run(&mut tickbrew(
        Some(addr),
        Some(ALICE),
        &["watch", "users:/me"],
    ));
    assert_eq!(code(&out), 1, "{out:?}");

    // A valid upgrade that selects another subprotocol.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let ws = tungstenite::accept_hdr(
            stream,
            |_: &tungstenite::handshake::server::Request,
             mut response: tungstenite::handshake::server::Response| {
                response
                    .headers_mut()
                    .insert("Sec-WebSocket-Protocol", "other.v9".parse().unwrap());
                Ok(response)
            },
        );
        if let Ok(mut ws) = ws {
            let _ = ws.send(tungstenite::Message::text(
                r#"{"type":"closed","reason":"x"}"#,
            ));
            std::thread::sleep(Duration::from_secs(1));
        }
    });
    let out = run(&mut tickbrew(
        Some(addr),
        Some(ALICE),
        &["watch", "users:/me"],
    ));
    assert_eq!(code(&out), 1, "{out:?}");
    assert!(out.stdout.is_empty(), "{out:?}");

    // Nothing listens: still exit 4 (known not connected).
    let out = run(&mut tickbrew(
        Some(closed_port()),
        Some(ALICE),
        &["watch", "users:/me"],
    ));
    assert_eq!(code(&out), 4, "{out:?}");
}

#[test]
fn help_ends_quietly_with_exit_0_when_stdout_is_closed() {
    for args in [
        vec!["--help"],
        vec!["read", "--help"],
        vec!["watch", "--help"],
        vec!["exec", "--help"],
        vec!["clx", "--help"],
        vec!["engine-stop", "--help"],
        vec!["engine-stop", "-h"],
        vec!["engine-config", "--help"],
        vec!["engine-config", "-h"],
    ] {
        let out = tickbrew(None, None, &args)
            .stdout(closed_stdout())
            .stderr(Stdio::piped())
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(0), "{args:?}: {out:?}");
        assert!(out.stderr.is_empty(), "{args:?}: {out:?}");
    }
}

#[test]
fn engine_stop_is_listed_and_its_help_says_its_options_and_exit_statuses() {
    let help = |args: &[&str]| {
        let out = run(&mut tickbrew(None, None, args));
        assert_eq!(code(&out), 0, "{out:?}");
        assert!(out.stderr.is_empty(), "{out:?}");
        String::from_utf8(out.stdout).unwrap()
    };
    let text = help(&["engine-stop", "--help"]);
    for needle in [
        "usage: tickbrew engine-stop",
        "--runtime-dir <dir>",
        "--state-dir <dir>",
        "--engine-socket <path>",
        "SIGTERM",
        "exit status:",
        "0 the engine ended, or there was none",
        "1 ",
        "2 wrong arguments",
    ] {
        assert!(text.contains(needle), "help lacks {needle:?}: {text}");
    }
    assert!(help(&["--help"]).contains("engine-stop"));
    assert!(help(&["serve", "--help"]).contains("tickbrew engine-stop"));
}

#[test]
fn engine_config_is_listed_and_its_help_says_its_options_and_exit_statuses() {
    let help = |args: &[&str]| {
        let out = run(&mut tickbrew(None, None, args));
        assert_eq!(code(&out), 0, "{out:?}");
        assert!(out.stderr.is_empty(), "{out:?}");
        String::from_utf8(out.stdout).unwrap()
    };
    let text = help(&["engine-config", "--help"]);
    for needle in [
        "usage: tickbrew engine-config --config <file> --output <path>",
        "never users, tokens, administrators or owners",
        "0600",
        "exit status:",
        "0 written",
        "1 a passing failure",
        "2 wrong arguments or configuration",
    ] {
        assert!(text.contains(needle), "help lacks {needle:?}: {text}");
    }
    assert!(help(&["--help"]).contains("engine-config"));
}

#[test]
fn a_denied_order_is_printed_with_its_reason_and_exits_6() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let out = run(&mut tickbrew(
        Some(server.addr),
        Some(ALICE),
        // Far beyond the 1,000,000 USD of SIM-001: NautilusTrader's risk engine denies it.
        &[
            "exec",
            ORDERS,
            &json!({"op":"submit","instrument":"cfd/SYN","side":"buy","order_type":"limit",
                    "quantity":"100000000","price":"99.75"})
            .to_string(),
        ],
    ));
    assert_eq!(code(&out), 6, "{out:?}");
    let line = stdout_json(&out);
    assert_eq!(line["order"]["state"], "denied");
    assert_eq!(
        line["order"]["reason"],
        "NOTIONAL_EXCEEDS_FREE_BALANCE: free=1000000.00 USD, notional=9975000000.00 USD"
    );
    assert!(out.stderr.is_empty(), "{out:?}");
    // An accepted order still exits 0.
    let out = run(&mut tickbrew(
        Some(server.addr),
        Some(ALICE),
        &["exec", ORDERS, &submit_json("99.75")],
    ));
    assert_eq!(code(&out), 0, "{out:?}");
}

#[test]
fn exec_help_lists_exit_6_and_puts_timeout_under_the_options() {
    let out = run(&mut tickbrew(None, None, &["exec", "--help"]));
    let text = String::from_utf8_lossy(&out.stdout);
    let timeout = text.find("--timeout <secs>").expect("--timeout documented");
    let codes = text.find("exit codes:").expect("exit codes");
    let token_file = text.find("--token-file <path>").unwrap();
    assert!(token_file < timeout && timeout < codes, "{text}");
    assert!(
        text.contains("6 the order was denied") && text.contains("5 unknown"),
        "{text}"
    );
}

/// S2: through the CLI, an unknown account id is refused exactly like another user's account (exit 3, same
/// stderr once the id is replaced), for read, exec and watch.
#[test]
fn cli_read_exec_watch_same_exit_for_unknown_and_foreign_account() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let addr = Some(server.addr);
    let submit = submit_json("100.25");
    let outcome = |id: &str, kind: usize| {
        let target = format!("adapter/sim/TickBrew/sim/{id}");
        let orders = format!("adapter/sim/TickBrew/sim/{id}/orders");
        let args: Vec<&str> = match kind {
            0 => vec!["read", &target],
            1 => vec!["exec", &orders, &submit],
            _ => vec!["watch", &orders],
        };
        let out = run(&mut tickbrew(addr, Some(BOB), &args));
        (
            code(&out),
            out.stdout.is_empty(),
            String::from_utf8_lossy(&out.stderr).replace(id, "<ID>"),
        )
    };
    for kind in 0..3 {
        let known = outcome("SIM-001", kind);
        let unknown = outcome("NOPE-999", kind);
        assert_eq!(known.0, 3, "kind {kind}: {known:?}");
        assert!(known.1, "kind {kind}: nothing on stdout");
        assert_eq!(known, unknown, "kind {kind}");
    }
}

const ORDER_PATH_ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0a";

fn order_path() -> String {
    format!("{ORDERS}/{ORDER_PATH_ID}")
}

fn limit_json(id: &str) -> String {
    let mut body: Value = serde_json::from_str(&submit_json("99.75")).unwrap();
    body["command_id"] = id.into();
    body.to_string()
}

/// A server that answers each connection, in turn, with the next of `replies` (`status line`, `body`), and sends
/// every request head and body down the channel.
fn sequence_server(
    replies: Vec<(&'static str, String)>,
) -> (SocketAddr, mpsc::Receiver<(String, String)>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for (status, body) in replies {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut head = String::new();
            let mut length = 0usize;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                    break;
                }
                if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = v.trim().parse().unwrap_or(0);
                }
                head += &line;
            }
            let mut sent = vec![0u8; length];
            let _ = reader.read_exact(&mut sent);
            let _ = tx.send((head, String::from_utf8_lossy(&sent).into_owned()));
            let reply = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(reply.as_bytes());
        }
    });
    (addr, rx)
}

#[test]
fn cancel_and_modify_are_followed_and_print_the_order_and_the_command() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let log = server.command_log();
    let addr = Some(server.addr);
    let out = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &["exec", ORDERS, &limit_json(ID_A)],
    ));
    assert_eq!(code(&out), 0, "{out:?}");
    let path = format!("{ORDERS}/{ID_A}");

    // Modify without a command_id: one is generated; the command is followed to `applied`.
    let out = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &[
            "exec",
            &path,
            r#"{"op":"modify","quantity":"3","price":"99.50"}"#,
        ],
    ));
    assert_eq!(code(&out), 0, "{out:?}");
    let line = stdout_json(&out);
    assert_eq!(line["command"]["state"], "applied", "{line}");
    assert_eq!(line["command"]["op"], "modify");
    assert!(
        line["command"]["command_id"].as_str().unwrap().len() == 36,
        "{line}"
    );
    assert_eq!(
        (&line["order"]["quantity"], &line["order"]["price"]),
        (&json!("3"), &json!("99.50"))
    );
    assert!(out.stderr.is_empty(), "{out:?}");

    // A modify off the quantity grid is refused by the Gateway (400): exit 3, nothing on stdout.
    let out = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &["exec", &path, r#"{"op":"modify","quantity":"0.5"}"#],
    ));
    assert_eq!(
        code(&out),
        3,
        "a quantity off the grid is refused (400): {out:?}"
    );
    assert!(out.stdout.is_empty());

    // Cancel: applied, exit 0, the order is `canceled`.
    let out = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &["exec", &path, r#"{"op":"cancel"}"#],
    ));
    assert_eq!(code(&out), 0, "{out:?}");
    let line = stdout_json(&out);
    assert_eq!(line["order"]["state"], "canceled", "{line}");
    assert_eq!(line["command"]["state"], "applied");
    assert_eq!(line["command"]["op"], "cancel");

    // A terminal order refuses another cancel: exit 3, the contract error on stderr, nothing forwarded.
    let before = lines_in(&log);
    let out = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &["exec", &path, r#"{"op":"cancel"}"#],
    ));
    assert_eq!(code(&out), 3, "{out:?}");
    assert!(out.stdout.is_empty());
    assert_eq!(stderr_json(&out)["error"]["code"], "conflict");
    assert_eq!(lines_in(&log), before);
}

#[test]
fn a_modify_rejected_by_nautilustrader_exits_6_with_its_reason() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let addr = Some(server.addr);
    let stop =
        json!({"op":"submit","command_id":ID_A,"instrument":"cfd/SYN","side":"buy","order_type":"stop",
                      "quantity":"1","trigger_price":"101.00"})
        .to_string();
    let out = run(&mut tickbrew(addr, Some(ALICE), &["exec", ORDERS, &stop]));
    assert_eq!(code(&out), 0, "{out:?}");
    let path = format!("{ORDERS}/{ID_A}");
    server.wait_order(ALICE, "SIM-001", ID_A, |o| o["state"] == "accepted");
    let out = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &["exec", &path, r#"{"op":"modify","trigger_price":"100.25"}"#],
    ));
    assert_eq!(code(&out), 6, "{out:?}");
    let line = stdout_json(&out);
    assert_eq!(line["command"]["state"], "rejected", "{line}");
    assert!(
        line["command"]["reason"]
            .as_str()
            .unwrap()
            .contains("was in the market"),
        "{line}"
    );
    assert_eq!(line["order"]["state"], "accepted");
    assert!(out.stderr.is_empty(), "{out:?}");
}

/// A cancel or modify reply carries both `order` and `command`; it is followed as a command whatever the
/// order state is (`unknown`, `forwarded`, `received`), never as a submit.
#[test]
fn a_command_reply_is_followed_as_a_command_even_when_the_order_is_unknown_or_not_yet_received() {
    for (order_state, op) in [
        ("unknown", "cancel"),
        ("received", "cancel"),
        ("forwarded", "modify"),
    ] {
        let command = |state: &str| json!({"command_id": ID_B, "op": op, "state": state});
        let order = |state: &str, command_state: &str| json!({"command_id": ORDER_PATH_ID, "state": state, "commands": [command(command_state)]});
        let first =
            json!({"order": order(order_state, "forwarded"), "command": command("forwarded")})
                .to_string();
        let followed = json!({"order": order(order_state, "applied")}).to_string();
        let (addr, requests) = sequence_server(vec![("202 Accepted", first), ("200 OK", followed)]);
        let body = json!({"op": op, "command_id": ID_B, "quantity": "2"}).to_string();
        let out = run(&mut tickbrew(
            Some(addr),
            Some(ALICE),
            &["exec", &order_path(), &body],
        ));
        assert_eq!(code(&out), 0, "{order_state} {op}: {out:?}");
        let line = stdout_json(&out);
        assert_eq!(line["command"]["state"], "applied", "{line}");
        assert_eq!(line["order"]["state"], order_state, "{line}");
        let (post, _) = requests.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(post.starts_with("POST "), "{post}");
        let (get, _) = requests.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(get.starts_with("GET "), "{get}");
        assert!(requests.try_recv().is_err(), "nothing was resent");
    }
}

#[test]
fn a_command_that_never_resolves_is_unknown_exit_5_and_is_never_resent() {
    let order = |command: Value| json!({"order": {"command_id": ORDER_PATH_ID, "state": "accepted", "commands": [command]}});
    let command = |state: &str, extra: Value| {
        let mut c = json!({"command_id": ID_B, "op": "cancel", "state": state});
        c.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        c
    };
    let forwarded = {
        let c = command("forwarded", json!({}));
        json!({"order": order(c.clone())["order"], "command": c}).to_string()
    };
    // The reply of the POST says `forwarded`; the follow-up read shows `unknown`.
    let unknown = order(command(
        "unknown",
        json!({"unknown_reason":"deadline_expired"}),
    ))
    .to_string();
    let (addr, requests) = sequence_server(vec![
        ("202 Accepted", forwarded.clone()),
        ("200 OK", unknown),
    ]);
    let body = json!({"op":"cancel","command_id":ID_B}).to_string();
    let out = run(&mut tickbrew(
        Some(addr),
        Some(ALICE),
        &["exec", &order_path(), &body],
    ));
    assert_eq!(code(&out), 5, "{out:?}");
    assert_eq!(
        stdout_json(&out),
        json!({"state":"unknown","command_id":ID_B,"path":order_path()})
    );
    let (first, sent) = requests.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(first.starts_with("POST "), "{first}");
    assert_eq!(
        serde_json::from_str::<Value>(&sent).unwrap()["op"],
        "cancel"
    );
    let (second, _) = requests.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(second.starts_with("GET "), "following only reads: {second}");
    assert!(requests.try_recv().is_err(), "nothing was resent");

    // A command that ends `superseded` is an outcome: printed, exit 6.
    let superseded = order(command("superseded", json!({}))).to_string();
    let (addr, _requests) =
        sequence_server(vec![("202 Accepted", forwarded), ("200 OK", superseded)]);
    let out = run(&mut tickbrew(
        Some(addr),
        Some(ALICE),
        &["exec", &order_path(), &body],
    ));
    assert_eq!(code(&out), 6, "{out:?}");
    assert_eq!(stdout_json(&out)["command"]["state"], "superseded");
}

#[test]
fn exec_help_documents_cancel_and_modify() {
    let out = run(&mut tickbrew(None, None, &["exec", "--help"]));
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("cancel") && text.contains("modify"), "{text}");
    assert!(text.contains("forwarded/received/pending"), "{text}");
    assert!(
        text.contains("6 the order was denied") && text.contains("5 unknown"),
        "{text}"
    );
}

// ---- positions (gateway-v1 T4: S8, S9) ----

const POSITIONS: &str = "adapter/sim/TickBrew/sim/SIM-001/positions";

#[test]
fn exec_help_documents_position_close_and_refused_orders() {
    let out = run(&mut tickbrew(None, None, &["exec", "--help"]));
    assert_eq!(code(&out), 0);
    let help = String::from_utf8_lossy(&out.stdout);
    for needle in [
        "close",
        "without command_id",
        "adapter:/<account>/positions/<position_id>",
        "forwarded/received",
        "refused by the engine",
    ] {
        assert!(help.contains(needle), "exec help lacks {needle}: {help}");
    }
    assert!(
        help.lines()
            .any(|line| line.contains("6 the order") && line.contains("refused")),
        "{help}"
    );
}

#[test]
fn exec_exits_6_when_a_followed_close_or_submit_is_refused() {
    let position_path = format!("{POSITIONS}/P-1");
    let close = json!({"op":"close", "command_id":ID_A}).to_string();
    let submit = limit_json(ID_A);
    for (path, body, reason) in [
        (
            position_path.as_str(),
            close.as_str(),
            "not_owned: external position",
        ),
        (ORDERS, submit.as_str(), "invalid_value: order refused"),
    ] {
        let forwarded = json!({"order":{"command_id":ID_A,"state":"forwarded"}});
        let refused = json!({"command_id":ID_A,"state":"refused", "reason":reason});
        let (follow_path, reply) = if path == ORDERS {
            (ORDERS.to_string(), json!({"orders":[refused.clone()]}))
        } else {
            (format!("{ORDERS}/{ID_A}"), json!({"order":refused.clone()}))
        };
        let (addr, requests) = sequence_server(vec![
            ("202 Accepted", forwarded.to_string()),
            ("200 OK", reply.to_string()),
        ]);
        let out = run(&mut tickbrew(
            Some(addr),
            Some(ALICE),
            &["exec", path, body],
        ));
        assert_eq!(code(&out), 6, "{out:?}");
        assert_eq!(stdout_json(&out), json!({"order":refused}));
        let (post, sent) = requests.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(
            post.starts_with(&format!("POST /v1/ns/{path} HTTP/1.1")),
            "{post}"
        );
        assert_eq!(
            serde_json::from_str::<Value>(&sent).unwrap(),
            serde_json::from_str::<Value>(body).unwrap()
        );
        let (poll, _) = requests.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(
            poll.starts_with(&format!("GET /v1/ns/{follow_path} HTTP/1.1")),
            "{poll}"
        );
        assert!(requests.recv_timeout(Duration::from_secs(5)).is_err());
    }
}

fn market_json(side: &str, quantity: &str) -> String {
    json!({"op":"submit","instrument":"cfd/SYN","side":side,"order_type":"market","quantity":quantity})
        .to_string()
}

#[test]
fn cli_close_position_generates_a_command_id_and_follows_the_closing_order() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let addr = Some(server.addr);
    let mut watch = server.ws(&format!("/v1/ns/{POSITIONS}"), ALICE);
    watch.next_of_type("snapshot", Duration::from_secs(10));
    let opened = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &["exec", ORDERS, &market_json("buy", "3")],
    ));
    assert_eq!(code(&opened), 0, "{opened:?}");
    let update = watch.next_of_type("position_update", Duration::from_secs(10));
    let position_id = update["position"]["position_id"].as_str().unwrap();
    let path = format!("{POSITIONS}/{position_id}");
    let out = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &["exec", &path, r#"{"op":"close"}"#],
    ));
    assert_eq!(code(&out), 0, "{out:?}");
    let reply = stdout_json(&out);
    let id = reply["order"]["command_id"].as_str().unwrap();
    assert!(tickbrew_proto::is_uuid(id));
    assert_eq!(reply["order"]["closes_position"], position_id);
    let order = server.wait_order(ALICE, "SIM-001", id, |o| o["state"] == "filled");
    assert_eq!(order["filled_quantity"], "3");
    let update = watch.next_of_type("position_update", Duration::from_secs(10));
    assert_eq!(update["position"]["state"], "closed");
    assert_eq!(update["position"]["position_id"], position_id);
}

#[test]
fn read_and_watch_work_on_the_positions_path() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let addr = Some(server.addr);

    let empty = run(&mut tickbrew(addr, Some(ALICE), &["read", POSITIONS]));
    assert_eq!(code(&empty), 0, "{empty:?}");
    assert_eq!(stdout_json(&empty), json!({"positions": []}));

    let watch = Stream::start(tickbrew(addr, Some(ALICE), &["watch", POSITIONS]));
    assert_eq!(watch.next(), json!({"type": "snapshot", "positions": []}));

    let out = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &["exec", ORDERS, &market_json("buy", "3")],
    ));
    assert_eq!(code(&out), 0, "{out:?}");
    let update = loop {
        let v = watch.next();
        if v["type"] == "position_update" {
            break v;
        }
    };
    let position = &update["position"];
    assert_eq!(
        (
            position["path"].clone(),
            position["symbol"].clone(),
            position["state"].clone(),
            position["side"].clone(),
            position["quantity"].clone(),
            position["avg_px_open"].clone(),
        ),
        (
            json!("adapter:/sim/TickBrew/sim/SIM-001"),
            json!("SYN"),
            json!("open"),
            json!("long"),
            json!("3"),
            json!("100.25")
        )
    );

    // read with and without the leading slash prints the same one line, and it is the position the watch showed.
    let plain = run(&mut tickbrew(addr, Some(ALICE), &["read", POSITIONS]));
    let slash = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &["read", "/adapter/sim/TickBrew/sim/SIM-001/positions"],
    ));
    assert_eq!((code(&plain), code(&slash)), (0, 0));
    assert_eq!(plain.stdout, slash.stdout);
    assert_eq!(stdout_json(&plain), json!({"positions": [position]}));

    // Without the read right: exit 3 with the contract error, for read and for watch, as for orders.
    let out = run(&mut tickbrew(addr, Some(BOB), &["read", POSITIONS]));
    assert_eq!(code(&out), 3, "{out:?}");
    assert!(out.stdout.is_empty());
    assert_eq!(stderr_json(&out)["error"]["code"], "forbidden");
    let mut denied = Stream::start(tickbrew(addr, Some(BOB), &["watch", POSITIONS]));
    assert_eq!(denied.wait().0, 3);
}

#[test]
fn read_and_watch_help_list_the_resources_including_positions() {
    for command in ["read", "watch"] {
        let out = run(&mut tickbrew(None, None, &[command, "--help"]));
        assert_eq!(code(&out), 0);
        assert!(out.stderr.is_empty(), "{out:?}");
        let text = String::from_utf8_lossy(&out.stdout);
        for path in [
            "adapter:/",
            "adapter:/<account>/orders",
            "adapter:/<account>/positions",
            "adapter:/<account>/raw_positions",
            "adapter:/<account>/positions/<position_id>",
            "adapter:/<account>/balance",
            "adapter:/<account>/link",
            "adapter:/<account>/instruments/<kind>/<symbol>/quotes",
            "search:?q=",
            "users:/me",
        ] {
            assert!(text.contains(path), "{command} help lacks {path}: {text}");
        }
        assert!(
            text.lines().any(|line| {
                line.contains("adapter:/<account>/raw_positions")
                    && line.contains("the broker's own positions, also with netting")
                    && line.contains("watch: as positions")
            }),
            "{command} help: {text}"
        );
        assert!(
            text.lines().any(|line| {
                line.contains("adapter:/<account>/link")
                    && line
                        .contains("whether the engine's broker link is up and its picture current")
                    && line.contains("watch: every change")
            }),
            "{command} help: {text}"
        );
        assert!(
            text.lines().any(
                |line| line.contains("adapter:/<account>/positions/<position_id>")
                    && line.contains("exec only")
            ),
            "{command} help: {text}"
        );
        assert!(
            text.lines().any(
                |line| line.contains("adapter:/<account>/orders/<order command_id>")
                    && line.contains("one order (watch: snapshot, then order_update)")
            ),
            "{command} help: {text}"
        );
        // Accounts answer 404 on watch: the help says they are read only.
        for line in text.lines().filter(|l| {
            let t = l.trim_start();
            t.starts_with("adapter:/ ") || t.starts_with("adapter:/<account> ")
        }) {
            assert!(line.contains("(read only)"), "{command} help: {line}");
        }
    }
}

// ---- stop moved or placed into the market (gateway-v1 T6: S12, S9) ----

/// A stop whose trigger (100.25) is in the market at the script's constant 100.00 bid / 100.25 ask.
fn in_market_stop_json(id: &str, choice: Option<&str>) -> String {
    let mut body = json!({"op":"submit","command_id":id,"instrument":"cfd/SYN","side":"buy","order_type":"stop",
                          "quantity":"2","trigger_price":"100.25"});
    if let Some(choice) = choice {
        body["stop_in_market"] = choice.into();
    }
    body.to_string()
}

#[test]
fn a_converted_submit_follows_the_market_order_prints_both_and_exits_with_the_market_orders_code() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let addr = Some(server.addr);
    let out = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &["exec", ORDERS, &in_market_stop_json(ID_A, Some("market"))],
    ));
    assert_eq!(code(&out), 0, "{out:?}");
    let line = stdout_json(&out);
    let market_id = format!("{ID_A}.m");
    assert_eq!(line["order"]["command_id"], ID_A, "{line}");
    assert_eq!(line["order"]["state"], "rejected", "{line}");
    assert_eq!(line["order"]["converted_to"], market_id);
    assert_eq!(line["market_order"]["command_id"], market_id);
    assert_eq!(line["market_order"]["state"], "filled", "{line}");
    assert_eq!(line["market_order"]["converted_from"], ID_A);
    assert!(
        line.get("command").is_none(),
        "a submit has no command: {line}"
    );
    assert!(out.stderr.is_empty(), "{out:?}");
    // Without the field and without settings the choice is `reject`: exit 6, the order alone, as today.
    let out = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &["exec", ORDERS, &in_market_stop_json(ID_B, None)],
    ));
    assert_eq!(code(&out), 6, "{out:?}");
    let line = stdout_json(&out);
    assert_eq!(line["order"]["state"], "rejected", "{line}");
    assert!(line.get("market_order").is_none(), "{line}");
    // An explicit `reject` too.
    let out = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &["exec", ORDERS, &in_market_stop_json(ID_C, Some("reject"))],
    ));
    assert_eq!(code(&out), 6, "{out:?}");
    // An invalid choice is refused by the Gateway: exit 3, nothing on stdout.
    let out = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &["exec", ORDERS, &in_market_stop_json(ID_D, Some("convert"))],
    ));
    assert_eq!(code(&out), 3, "{out:?}");
    assert!(out.stdout.is_empty());
    assert_eq!(stderr_json(&out)["error"]["code"], "invalid");
}

#[test]
fn a_converted_modify_prints_the_command_and_the_market_order_for_both_routes() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let addr = Some(server.addr);
    let exec = |path: &str, body: String| {
        let out = run(&mut tickbrew(addr, Some(ALICE), &["exec", path, &body]));
        assert_eq!(code(&out), 0, "{out:?}");
        stdout_json(&out)
    };
    // Cancel first: an entry stop (flat) moved into the market.
    exec(
        ORDERS,
        json!({"op":"submit","command_id":ID_A,"instrument":"cfd/SYN","side":"buy","order_type":"stop",
               "quantity":"2","trigger_price":"101.00"})
        .to_string(),
    );
    server.wait_order(ALICE, "SIM-001", ID_A, |o| o["state"] == "accepted");
    let line = exec(
        &format!("{ORDERS}/{ID_A}"),
        json!({"op":"modify","command_id":ID_B,"trigger_price":"100.25","stop_in_market":"market"})
            .to_string(),
    );
    assert_eq!(line["command"]["command_id"], ID_B, "{line}");
    assert_eq!(line["command"]["state"], "converted", "{line}");
    assert_eq!(line["market_order"]["command_id"], format!("{ID_A}.m"));
    assert_eq!(
        (
            line["market_order"]["state"].clone(),
            line["market_order"]["quantity"].clone(),
            line["market_order"]["reduce_only"].clone()
        ),
        (json!("filled"), json!("2"), json!(false)),
        "{line}"
    );
    assert_eq!(line["order"]["converted_to"], format!("{ID_A}.m"));
    // Together: the position is long 2 now (the buy above filled); a sell stop of 2 moved into the market.
    exec(
        ORDERS,
        json!({"op":"submit","command_id":ID_C,"instrument":"cfd/SYN","side":"sell","order_type":"stop",
               "quantity":"2","trigger_price":"99.00"})
        .to_string(),
    );
    server.wait_order(ALICE, "SIM-001", ID_C, |o| o["state"] == "accepted");
    let line = exec(
        &format!("{ORDERS}/{ID_C}"),
        json!({"op":"modify","command_id":ID_D,"trigger_price":"100.00","stop_in_market":"market"})
            .to_string(),
    );
    assert_eq!(line["command"]["state"], "converted", "{line}");
    assert_eq!(line["market_order"]["command_id"], format!("{ID_C}.m"));
    assert_eq!(
        (
            line["market_order"]["state"].clone(),
            line["market_order"]["reduce_only"].clone()
        ),
        (json!("filled"), json!(true)),
        "{line}"
    );
    // With `reject` the same modify exits 6 as today, with the command rejected and no market order.
    exec(
        ORDERS,
        json!({"op":"submit","command_id":"0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0e","instrument":"cfd/SYN","side":"buy",
               "order_type":"stop","quantity":"1","trigger_price":"102.00"})
        .to_string(),
    );
    server.wait_order(
        ALICE,
        "SIM-001",
        "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0e",
        |o| o["state"] == "accepted",
    );
    let out = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &[
            "exec",
            &format!("{ORDERS}/0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0e"),
            r#"{"op":"modify","trigger_price":"100.25","stop_in_market":"reject"}"#,
        ],
    ));
    assert_eq!(code(&out), 6, "{out:?}");
    let line = stdout_json(&out);
    assert_eq!(line["command"]["state"], "rejected", "{line}");
    assert!(line.get("market_order").is_none(), "{line}");
}

#[test]
fn an_aborted_conversion_prints_the_command_with_its_reason_and_exits_6() {
    let command = |state: &str, reason: Value| {
        json!({"command_id": ID_B, "op": "modify", "state": state, "reason": reason,
               "requested": {"quantity": null, "price": null, "trigger_price": "100.00", "stop_in_market": "market"}})
    };
    let order = |command: Value, converted_to: Value| {
        json!({"command_id": ORDER_PATH_ID, "state": "filled", "order_type": "stop",
               "converted_to": converted_to, "commands": [command]})
    };
    let reply =
        |order: Value, command: Value| json!({"order": order, "command": command}).to_string();
    let (addr, requests) = sequence_server(vec![
        (
            "202 Accepted",
            reply(
                order(command("forwarded", Value::Null), Value::Null),
                command("forwarded", Value::Null),
            ),
        ),
        (
            "200 OK",
            json!({"order": order(command("rejected", json!("in the market")), Value::Null)})
                .to_string(),
        ),
        (
            "200 OK",
            json!({"order": order(command("converted", Value::Null), Value::Null)}).to_string(),
        ),
        (
            "200 OK",
            json!({"order": order(command("converted", json!("stop_filled")), Value::Null)})
                .to_string(),
        ),
    ]);
    let body = json!({"op": "modify", "command_id": ID_B, "trigger_price": "100.00", "stop_in_market": "market"}).to_string();
    let out = run(&mut tickbrew(
        Some(addr),
        Some(ALICE),
        &["exec", &order_path(), &body],
    ));
    assert_eq!(code(&out), 6, "{out:?}");
    let line = stdout_json(&out);
    assert_eq!(line["command"]["state"], "converted", "{line}");
    assert_eq!(line["command"]["reason"], "stop_filled");
    assert!(line.get("market_order").is_none(), "{line}");
    assert!(line["order"]["converted_to"].is_null());
    let methods: Vec<_> =
        std::iter::from_fn(|| requests.recv_timeout(Duration::from_millis(300)).ok())
            .map(|(head, _)| head.split_whitespace().next().unwrap().to_owned())
            .collect();
    assert_eq!(methods, ["POST", "GET", "GET", "GET"], "nothing was resent");
}

#[test]
fn a_rejected_modify_that_is_never_converted_exits_6_after_a_short_wait() {
    // The request's choice is `market` but NautilusTrader refused for another reason: no `conversion` follows.
    let command = |state: &str| {
        json!({"command_id": ID_B, "op": "modify", "state": state, "reason": "some other refusal",
               "requested": {"quantity": "9", "price": null, "trigger_price": null, "stop_in_market": "market"}})
    };
    let order = |state: &str| {
        json!({"command_id": ORDER_PATH_ID, "state": "accepted", "order_type": "stop",
               "converted_to": null, "commands": [command(state)]})
    };
    let mut replies = vec![(
        "202 Accepted",
        json!({"order": order("forwarded"), "command": command("forwarded")}).to_string(),
    )];
    replies.extend((0..30).map(|_| ("200 OK", json!({"order": order("rejected")}).to_string())));
    let (addr, _requests) = sequence_server(replies);
    let body =
        json!({"op": "modify", "command_id": ID_B, "quantity": "9", "stop_in_market": "market"})
            .to_string();
    let started = Instant::now();
    let out = run(&mut tickbrew(
        Some(addr),
        Some(ALICE),
        &["exec", &order_path(), &body],
    ));
    assert_eq!(code(&out), 6, "{out:?}");
    assert_eq!(stdout_json(&out)["command"]["state"], "rejected");
    assert!(
        started.elapsed() < Duration::from_secs(8),
        "the wait is short"
    );
}

/// The requests a sequence server received, as HTTP methods, after the CLI exited.
fn methods_of(requests: &mpsc::Receiver<(String, String)>) -> Vec<String> {
    std::iter::from_fn(|| requests.recv_timeout(Duration::from_millis(300)).ok())
        .map(|(head, _)| head.split_whitespace().next().unwrap().to_owned())
        .collect()
}

#[test]
fn a_read_failure_while_waiting_for_a_conversion_after_a_submit_is_unknown_exit_5() {
    // The stop was refused with the choice `market`, so the CLI waits for the conversion; the Gateway then stops
    // answering. The outcome of the order is unknown, not a plain rejection.
    let stop = json!({"command_id": ORDER_PATH_ID, "state": "rejected", "order_type": "stop",
                      "stop_in_market": "market", "converted_to": null, "commands": []});
    let (addr, requests) =
        sequence_server(vec![("202 Accepted", json!({"order": stop}).to_string())]);
    let body = in_market_stop_json(ORDER_PATH_ID, Some("market"));
    let out = run(&mut tickbrew(
        Some(addr),
        Some(ALICE),
        &["exec", ORDERS, &body],
    ));
    assert_eq!(code(&out), 5, "{out:?}");
    assert_eq!(
        stdout_json(&out),
        json!({"state": "unknown", "command_id": ORDER_PATH_ID, "path": ORDERS})
    );
    assert!(!out.stderr.is_empty(), "a note on stderr: {out:?}");
    assert_eq!(methods_of(&requests), ["POST"], "nothing was resent");
}

#[test]
fn a_rejected_modify_waits_for_a_conversion_only_for_stop_orders() {
    let command = |state: &str| {
        json!({"command_id": ID_B, "op": "modify", "state": state, "reason": "refused",
               "requested": {"quantity": "9", "price": null, "trigger_price": null, "stop_in_market": "market"}})
    };
    let order = |order_type: &str, state: &str| {
        json!({"command_id": ORDER_PATH_ID, "state": "accepted", "order_type": order_type,
               "converted_to": null, "commands": [command(state)]})
    };
    for order_type in ["limit", "market"] {
        let mut replies = vec![(
            "202 Accepted",
            json!({"order": order(order_type, "forwarded"), "command": command("forwarded")})
                .to_string(),
        )];
        replies.extend((0..30).map(|_| {
            (
                "200 OK",
                json!({"order": order(order_type, "rejected")}).to_string(),
            )
        }));
        let (addr, requests) = sequence_server(replies);
        let body =
            json!({"op": "modify", "command_id": ID_B, "quantity": "9", "stop_in_market": "market"})
                .to_string();
        let out = run(&mut tickbrew(
            Some(addr),
            Some(ALICE),
            &["exec", &order_path(), &body],
        ));
        assert_eq!(code(&out), 6, "{order_type}: {out:?}");
        assert_eq!(stdout_json(&out)["command"]["state"], "rejected");
        assert_eq!(
            methods_of(&requests),
            ["POST", "GET"],
            "{order_type}: no wait for a conversion that cannot come"
        );
    }
}

#[test]
fn a_stop_that_becomes_unknown_ends_the_conversion_wait_with_exit_5() {
    let command = |state: &str, reason: Value| {
        json!({"command_id": ID_B, "op": "modify", "state": state, "reason": reason,
               "requested": {"quantity": null, "price": null, "trigger_price": "100.00", "stop_in_market": "market"}})
    };
    let order = |order_state: &str, command: Value| {
        json!({"command_id": ORDER_PATH_ID, "state": order_state, "order_type": "stop",
               "unknown_reason": "engine_link_lost", "converted_to": null, "commands": [command]})
    };
    for waiting in [
        command("rejected", json!("in the market")),
        command("converted", Value::Null),
    ] {
        let mut replies = vec![(
            "202 Accepted",
            json!({"order": order("accepted", command("forwarded", Value::Null)),
                       "command": command("forwarded", Value::Null)})
            .to_string(),
        )];
        // The Gateway keeps answering: only the CLI's own decision can end the wait.
        replies.extend((0..30).map(|_| {
            (
                "200 OK",
                json!({"order": order("unknown", waiting.clone())}).to_string(),
            )
        }));
        let (addr, requests) = sequence_server(replies);
        let body = json!({"op": "modify", "command_id": ID_B, "trigger_price": "100.00", "stop_in_market": "market"})
            .to_string();
        let out = run(&mut tickbrew(
            Some(addr),
            Some(ALICE),
            &["exec", &order_path(), &body],
        ));
        assert_eq!(code(&out), 5, "{waiting}: {out:?}");
        assert_eq!(
            stdout_json(&out),
            json!({"state": "unknown", "command_id": ID_B, "path": order_path()})
        );
        assert!(!out.stderr.is_empty(), "a note on stderr: {out:?}");
        assert_eq!(methods_of(&requests), ["POST", "GET"], "nothing was resent");
    }
}

#[test]
fn exec_help_documents_custody_stop_in_market_and_the_aborted_conversion() {
    let out = run(&mut tickbrew(None, None, &["exec", "--help"]));
    assert_eq!(code(&out), 0);
    let text = String::from_utf8_lossy(&out.stdout);
    for needle in [
        "limit, stop or stop_limit submit",
        "\"custody\": \"venue\" (default) or \"local\"",
        "OrderEmulator",
        "bid/ask reaches its price or trigger",
        "\"stop_in_market\" does not apply to local custody",
        "stop_in_market",
        "market_order",
        "<order command_id>.m",
        "aborted",
    ] {
        assert!(text.contains(needle), "help lacks {needle}: {text}");
    }
}

/// A local order is held by the engine: a submit followed until it leaves `forwarded`/`received` ends normally
/// (exit 0) on `emulated`, with the order printed, and so does a cancel of it.
#[test]
fn a_local_submit_ends_on_emulated_with_exit_0_and_its_cancel_is_followed() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let addr = Some(server.addr);
    // The script holds 100.00 / 100.25: a buy limit far below stays held.
    let body = json!({"op":"submit","command_id":ID_A,"instrument":"cfd/SYN","side":"buy",
                      "order_type":"limit","quantity":"1","price":"90.00","custody":"local"})
    .to_string();
    let out = run(&mut tickbrew(addr, Some(ALICE), &["exec", ORDERS, &body]));
    assert_eq!(code(&out), 0, "{out:?}");
    let line = stdout_json(&out);
    assert_eq!(line["order"]["state"], "emulated", "{line}");
    assert_eq!(line["order"]["custody"], "local", "{line}");
    assert_eq!(line["order"]["stop_in_market"], Value::Null, "{line}");
    assert!(out.stderr.is_empty(), "{out:?}");
    let path = format!("{ORDERS}/{ID_A}");
    let out = run(&mut tickbrew(
        addr,
        Some(ALICE),
        &["exec", &path, r#"{"op":"cancel"}"#],
    ));
    assert_eq!(code(&out), 0, "{out:?}");
    let line = stdout_json(&out);
    assert_eq!(line["command"]["state"], "applied", "{line}");
    assert_eq!(line["order"]["state"], "canceled", "{line}");
    assert_eq!(line["order"]["custody"], "local", "{line}");
}

/// `released` is a working state like `emulated`: the follow ends and the exit code is 0.
#[test]
fn a_submit_answered_released_ends_with_exit_0() {
    let order = |state: &str| json!({"order": {"command_id": ID_A, "state": state, "custody": "venue", "commands": []}});
    let (addr, _requests) = sequence_server(vec![("202 Accepted", order("released").to_string())]);
    let out = run(&mut tickbrew(
        Some(addr),
        Some(ALICE),
        &["exec", ORDERS, &limit_json(ID_A)],
    ));
    assert_eq!(code(&out), 0, "{out:?}");
    assert_eq!(stdout_json(&out)["order"]["state"], "released");
    assert!(out.stderr.is_empty(), "{out:?}");
}

// ---- panic close (phase 2 T4b: S6, S2) ----
const CLX_ACCOUNT: &str = "adapter:/sim/TickBrew/sim/SIM-001";

fn clx_lines(out: &Output) -> Vec<Value> {
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect()
}

#[test]
fn clx_closes_positions_cancels_orders_and_requires_confirmation() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let out = run(&mut tickbrew(
        Some(server.addr),
        Some(ALICE),
        &["exec", ORDERS, &market_json("buy", "1")],
    ));
    assert_eq!(code(&out), 0, "{out:?}");
    let (status, _) = server.submit(ALICE, "SIM-001", ID_B, "90.00");
    assert_eq!(status, 202);
    server.wait_order(ALICE, "SIM-001", ID_B, |o| o["state"] == "accepted");
    let before = lines_in(&server.command_log());
    let out = run(&mut tickbrew(
        Some(server.addr),
        Some(ALICE),
        &["clx", CLX_ACCOUNT],
    ));
    assert_eq!(code(&out), 7, "{out:?}");
    assert!(out.stdout.is_empty());
    assert!(String::from_utf8_lossy(&out.stderr).contains("--yes"));
    assert_eq!(lines_in(&server.command_log()), before);
    let mut child = tickbrew(Some(server.addr), Some(ALICE), &["clx", CLX_ACCOUNT])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // A nonterminal is refused before stdin is read, so the child may already have exited.
    if let Err(error) = child.stdin.take().unwrap().write_all(b"yes\n") {
        assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe, "{error}");
    }
    let out = child.wait_with_output().unwrap();
    assert_eq!(code(&out), 7, "{out:?}");
    assert!(out.stdout.is_empty());
    assert!(String::from_utf8_lossy(&out.stderr).contains("--yes"));
    assert_eq!(lines_in(&server.command_log()), before);
    let positions = run(&mut tickbrew(
        Some(server.addr),
        Some(ALICE),
        &["read", POSITIONS],
    ));
    assert!(
        stdout_json(&positions)["positions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["state"] == "open")
    );
    let out = run(&mut tickbrew(
        Some(server.addr),
        Some(ALICE),
        &["clx", "--yes", CLX_ACCOUNT],
    ));
    assert_eq!(code(&out), 0, "{out:?}");
    assert!(out.stderr.is_empty(), "{out:?}");
    let lines = clx_lines(&out);
    assert_eq!(lines.len(), 3, "{lines:?}");
    assert_eq!(lines[0]["outcome"], "canceled");
    assert_eq!(lines[1]["outcome"], "closed");
    for line in &lines[..2] {
        assert_eq!(line["account"], CLX_ACCOUNT);
    }
    let id = lines[2]["command_id"].as_str().unwrap();
    assert_eq!(uuid::Uuid::parse_str(id).unwrap().get_version_num(), 4);
    assert_eq!(
        lines[2],
        json!({"type":"clx_done", "command_id":id,
        "accounts":[CLX_ACCOUNT], "complete":true, "counts":{"canceled":1,"closed":1}})
    );
    let positions = run(&mut tickbrew(
        Some(server.addr),
        Some(ALICE),
        &["read", POSITIONS],
    ));
    assert!(
        !stdout_json(&positions)["positions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["state"] == "open")
    );
}

/// Only stdin is a terminal: stdout and stderr remain separate pipes for exact assertions.
#[test]
fn clx_terminal_confirmation_accepts_only_trimmed_case_insensitive_yes() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    for (answer, confirmed) in [
        ("no\n", false),
        ("\n", false),
        ("\x04", false),
        ("yes\n", true),
        (" YES \n", true),
    ] {
        let out = run(&mut tickbrew(
            Some(server.addr),
            Some(ALICE),
            &["exec", ORDERS, &market_json("buy", "1")],
        ));
        assert_eq!(code(&out), 0, "{out:?}");
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let positions = run(&mut tickbrew(
                Some(server.addr),
                Some(ALICE),
                &["read", POSITIONS],
            ));
            assert_eq!(code(&positions), 0, "{positions:?}");
            assert!(positions.stderr.is_empty(), "{positions:?}");
            if stdout_json(&positions)["positions"]
                .as_array()
                .unwrap()
                .iter()
                .any(|p| p["state"] == "open")
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for an open position: {positions:?}"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
        let before = lines_in(&server.command_log());
        // Python's standard library provides openpty without adding a Cargo dependency.
        // Canonical-mode Ctrl-D on an empty line produces EOF while the master stays open.
        let out = Command::new("python3")
            .args([
                "-c",
                r#"
import os, pty, subprocess, sys
master, slave = pty.openpty()
try:
    assert os.isatty(slave)
    os.write(master, sys.argv[2].encode())
    result = subprocess.run([sys.argv[1], "clx", sys.argv[3]], stdin=slave,
                            capture_output=True, timeout=30)
    sys.stdout.buffer.write(result.stdout)
    sys.stderr.buffer.write(result.stderr)
finally:
    os.close(slave)
    os.close(master)
sys.exit(result.returncode)
"#,
                env!("CARGO_BIN_EXE_tickbrew"),
                answer,
                CLX_ACCOUNT,
            ])
            .env("TICKBREW_SERVER", format!("http://{}", server.addr))
            .env("TICKBREW_TOKEN", ALICE)
            .stdin(Stdio::null())
            .output()
            .expect("python3 with the pty module is required for the PTY confirmation test");
        assert_eq!(
            code(&out),
            if confirmed { 0 } else { 7 },
            "{answer:?}: {out:?}"
        );
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(err.contains("Type yes to confirm:"), "{err}");
        assert!(err.contains(CLX_ACCOUNT), "{err}");
        assert!(!err.contains("panicked"), "{err}");
        if confirmed {
            let lines = clx_lines(&out);
            assert_eq!(lines.len(), 2, "{lines:?}");
            assert_eq!(lines[0]["outcome"], "closed");
            assert_eq!(lines[0]["account"], CLX_ACCOUNT);
            assert_eq!(lines[1]["type"], "clx_done");
            assert_eq!(lines[1]["complete"], true);
            assert_eq!(lines[1]["counts"], json!({"closed":1}));
            assert!(!err.contains("not confirmed"), "{err}");
        } else {
            assert!(out.stdout.is_empty(), "{out:?}");
            assert!(
                err.contains("nothing was sent") && err.contains("--yes"),
                "{err}"
            );
            assert_eq!(lines_in(&server.command_log()), before);
        }
        let log = std::fs::read_to_string(server.command_log()).unwrap();
        let sent: Vec<Value> = log
            .lines()
            .skip(before)
            .map(|s| serde_json::from_str(s).unwrap())
            .collect();
        assert_eq!(
            sent.iter().filter(|v| v["type"] == "panic_close").count(),
            usize::from(confirmed),
            "{sent:?}"
        );
        let positions = run(&mut tickbrew(
            Some(server.addr),
            Some(ALICE),
            &["read", POSITIONS],
        ));
        assert_eq!(code(&positions), 0, "{positions:?}");
        assert!(positions.stderr.is_empty(), "{positions:?}");
        assert_eq!(
            stdout_json(&positions)["positions"]
                .as_array()
                .unwrap()
                .iter()
                .any(|p| p["state"] == "open"),
            !confirmed
        );
        if !confirmed {
            let out = run(&mut tickbrew(
                Some(server.addr),
                Some(ALICE),
                &["clx", "--yes", CLX_ACCOUNT],
            ));
            assert_eq!(code(&out), 0, "{out:?}");
        }
    }
}

/// Inspect the actual engine process launched by serve; no broker session is needed.
#[cfg(target_os = "linux")]
#[test]
fn serve_passes_fault_switch_environment_to_the_engine_child() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let child = tickbrew(None, None, &["serve", "--listen", "127.0.0.1:0"])
        .arg("--runtime-dir")
        .arg(dir.path().join("rt"))
        .arg("--state-dir")
        .arg(dir.path().join("rt").join("state"))
        .arg("--engine-log")
        .arg(dir.path().join("engine.log"))
        .env("TICKBREW_FAULT_SWITCHES", "1")
        .env("TICKBREW_FAULT_LINK_DELAY_SECS", "17")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // Server's Drop terminates and reaps serve, which also reaps its engine.
    let mut server = Server {
        child,
        addr: closed_port(),
        dir,
    };
    let stdout = server.child.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let _ = tx.send(line.unwrap());
        }
    });
    let line = rx
        .recv_timeout(Duration::from_secs(180))
        .expect("serve readiness");
    server.addr = line
        .strip_prefix("tickbrew: listening on http://")
        .expect("listening line")
        .parse()
        .unwrap();
    let children = children_of(server.pid());
    assert_eq!(children.len(), 1, "one engine child: {children:?}");
    let child = &children[0];
    let cmdline = std::fs::read(format!("/proc/{child}/cmdline")).unwrap();
    assert_eq!(
        cmdline.split(|b| *b == 0).nth(1),
        Some(b"engine".as_slice())
    );
    let environment = std::fs::read(format!("/proc/{child}/environ")).unwrap();
    for expected in [
        b"TICKBREW_FAULT_SWITCHES=1".as_slice(),
        b"TICKBREW_FAULT_LINK_DELAY_SECS=17".as_slice(),
    ] {
        assert!(
            environment
                .split(|b| *b == 0)
                .any(|entry| entry == expected),
            "missing {}",
            String::from_utf8_lossy(expected)
        );
    }
    let out = run(&mut tickbrew(
        Some(server.addr),
        Some(ALICE),
        &["read", POSITIONS],
    ));
    assert_eq!(code(&out), 0, "{out:?}");
    assert!(out.stderr.is_empty(), "{out:?}");
    assert!(stdout_json(&out)["positions"].is_array());
    server.terminate();
    reader.join().unwrap();
}

#[test]
fn clx_all_selects_only_the_callers_accounts() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let out = run(&mut tickbrew(
        Some(server.addr),
        Some(ALICE),
        &["clx", "--yes", "--all"],
    ));
    assert_eq!(code(&out), 0, "{out:?}");
    assert!(out.stderr.is_empty());
    let done = stdout_json(&out);
    assert_eq!(done["type"], "clx_done");
    assert_eq!(done["accounts"], json!([CLX_ACCOUNT]));
    assert_eq!(done["complete"], true);
    assert_eq!(done["counts"], json!({}));
}

#[test]
fn clx_usage_and_help() {
    for args in [
        vec!["clx"],
        vec!["clx", "--all", CLX_ACCOUNT],
        vec!["clx", "--bogus"],
        vec!["clx", "--yes=false", CLX_ACCOUNT],
        vec!["clx", "--yes", "adapter:/"],
        vec!["clx", "--yes", ORDERS],
    ] {
        let out = run(&mut tickbrew(None, None, &args));
        assert_eq!(code(&out), 2, "{out:?}");
        assert!(out.stdout.is_empty());
        assert!(String::from_utf8_lossy(&out.stderr).contains("usage: tickbrew clx"));
    }
    let out = run(&mut tickbrew(None, None, &["clx", "--help"]));
    assert_eq!(code(&out), 0, "{out:?}");
    assert!(out.stderr.is_empty());
    let help = String::from_utf8_lossy(&out.stdout);
    for word in [
        "--all",
        "--yes",
        "--timeout",
        "30",
        "21",
        "confirmation",
        "clx_done",
        "7 not confirmed",
        "5 unknown",
        "6 rejected",
    ] {
        assert!(help.contains(word), "missing {word}: {help}");
    }
    let exits = help.split_once("exit codes:\n").unwrap().1;
    assert_eq!(
        exits
            .lines()
            .filter(|line| line.starts_with("  0 "))
            .count(),
        1,
        "{help}"
    );
    for n in 3..=7 {
        assert!(
            exits
                .lines()
                .any(|line| line.starts_with(&format!("  {n} "))),
            "{help}"
        );
    }
    for option in ["--all", "--yes"] {
        let line = help
            .lines()
            .find(|line| line.trim_start().starts_with(option))
            .unwrap();
        assert_eq!(
            line.find(if option == "--all" {
                "every account"
            } else {
                "skip both the settings read and confirmation"
            }),
            Some(24),
            "{line}"
        );
    }
    assert!(help.contains(r#"{"state":"unknown","command_id":"<id>","path":"<path>"}"#));
    assert!(help.contains("lost reply prints only that unknown line"));
    for query in ["?foo=bar", "?foo=a/b"] {
        let path = format!("{CLX_ACCOUNT}{query}");
        let out = run(&mut tickbrew(None, None, &["clx", "--yes", &path]));
        assert_eq!(code(&out), 2);
        assert!(out.stdout.is_empty());
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("clx takes no query (?...) in its path"),
            "{out:?}"
        );
    }
    let out = run(&mut tickbrew(None, None, &["--help"]));
    assert!(String::from_utf8_lossy(&out.stdout).contains("clx"));
}

#[test]
fn clx_engine_link_loss_is_unknown_and_sent_once() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(Some("exit-after-receive"));
    let out = run(&mut tickbrew(
        Some(server.addr),
        Some(ALICE),
        &["clx", "--yes", CLX_ACCOUNT],
    ));
    assert_eq!(code(&out), 5, "{out:?}");
    let lines = clx_lines(&out);
    let done = lines.iter().find(|l| l["type"] == "clx_done").unwrap();
    assert_eq!(done["complete"], false);
    assert!(done["reason"].is_string());
    assert_eq!(
        lines.first().unwrap(),
        &json!({"state":"unknown","command_id":done["command_id"],
        "path":"adapter/sim/TickBrew/sim/SIM-001"})
    );
    assert!(String::from_utf8_lossy(&out.stderr).contains("nothing was resent"));
    let log = std::fs::read_to_string(server.command_log()).unwrap();
    let commands: Vec<Value> = log
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(commands.len(), 1, "{commands:?}");
    assert_eq!(commands[0]["type"], "panic_close");
}

#[test]
fn clx_http_reply_output_and_transport_mapping() {
    // Each server handles one complete request and is joined before the next case.
    for (status, complete, outcomes, expected) in [
        ("200 OK", true, vec!["canceled", "closed", "filled"], 0),
        ("200 OK", true, vec!["rejected", "not_closed"], 6),
        ("200 OK", true, vec!["rejected", "unknown"], 5),
        ("200 OK", false, vec![], 5),
        ("403 Forbidden", true, vec![], 3),
        ("503 Unavailable", true, vec![], 4),
        ("lost", true, vec![], 5),
        ("timeout", true, vec![], 5),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let worker = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut head = String::new();
            let mut length = 0;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" {
                    break;
                }
                if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = v.trim().parse::<usize>().unwrap();
                }
                head += &line;
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            let sent: Value = serde_json::from_slice(&body).unwrap();
            assert!(head.starts_with("POST /v1/ns/adapter HTTP/1.1"), "{head}");
            assert!(
                head.to_lowercase()
                    .contains("authorization: bearer dev-alice")
            );
            assert_eq!(sent["op"], "panic_close");
            assert_eq!(sent.as_object().unwrap().len(), 2);
            assert_eq!(
                uuid::Uuid::parse_str(sent["command_id"].as_str().unwrap())
                    .unwrap()
                    .get_version_num(),
                4
            );
            let results: Vec<Value> = outcomes
                .iter()
                .map(|o| {
                    json!({"outcome":o,"target":"position",
                "target_id":"P-1","reason":"venue's exact reason","extra":{"unchanged":true}})
                })
                .collect();
            let reply = json!({"command_id":sent["command_id"],"accounts":[CLX_ACCOUNT],
                "complete":complete,"results":results,"reason":"summary reason"});
            if status == "timeout" {
                std::thread::sleep(Duration::from_millis(150));
            }
            if status != "lost" && status != "timeout" {
                let body = if status.starts_with("403") {
                    json!({"error":{"code":"forbidden"}})
                } else if status.starts_with("503") {
                    json!({"error":{"code":"engine_unavailable"}})
                } else {
                    reply.clone()
                }
                .to_string();
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
            }
            (sent, reply)
        });
        let out = run(&mut tickbrew(
            Some(addr),
            Some(ALICE),
            &["clx", "--yes", "--all", "--timeout", "0.1"],
        ));
        let (sent, reply) = worker.join().unwrap();
        assert_eq!(code(&out), expected, "{status}: {out:?}");
        if expected == 3 || expected == 4 {
            assert!(out.stdout.is_empty());
            assert_eq!(
                stderr_json(&out)["error"]["code"],
                if expected == 3 {
                    "forbidden"
                } else {
                    "engine_unavailable"
                }
            );
            continue;
        }
        let mut lines = clx_lines(&out);
        if expected == 5 {
            assert_eq!(
                lines.remove(0),
                json!({"state":"unknown","command_id":sent["command_id"],"path":"adapter"})
            );
            assert!(String::from_utf8_lossy(&out.stderr).contains("nothing was resent"));
        } else {
            assert!(out.stderr.is_empty());
        }
        if status == "lost" || status == "timeout" {
            assert!(lines.is_empty());
            continue;
        }
        let done = lines.pop().unwrap();
        assert_eq!(lines, *reply["results"].as_array().unwrap());
        let mut counts = serde_json::Map::new();
        for r in &lines {
            let count = counts
                .entry(r["outcome"].as_str().unwrap())
                .or_insert(json!(0));
            *count = json!(count.as_u64().unwrap() + 1);
        }
        assert_eq!(
            done,
            json!({"type":"clx_done","command_id":sent["command_id"],
            "accounts":[CLX_ACCOUNT],"complete":complete,"counts":counts,"reason":"summary reason"})
        );
    }
    let out = run(&mut tickbrew(
        Some(closed_port()),
        Some(ALICE),
        &["clx", "--yes", "--all"],
    ));
    assert_eq!(code(&out), 4, "{out:?}");
    assert!(out.stdout.is_empty());
    assert!(String::from_utf8_lossy(&out.stderr).contains("nothing was sent"));
}

#[test]
fn clx_preserves_outcomes_when_stdout_fails() {
    for (complete, outcome, expected) in [
        (false, "", 5),
        (false, "closed", 5),
        (true, "unknown", 5),
        (true, "rejected", 6),
        (true, "not_closed", 6),
        (true, "closed", 0),
    ] {
        for mode in ["closed", "read_all", "full"] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let worker = std::thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut length = 0;
                loop {
                    let mut line = String::new();
                    assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                    if line == "\r\n" {
                        break;
                    }
                    if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        length = value.trim().parse::<usize>().unwrap();
                    }
                }
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                let sent: Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(sent["op"], "panic_close");
                // Failure cases use a preclosed pipe or /dev/full, independent of output size.
                let result = json!({"outcome":outcome,"reason":"fixture reason"});
                let body = json!({"command_id":sent["command_id"], "accounts":[CLX_ACCOUNT],
                    "complete":complete,"results":if outcome.is_empty() { vec![] } else { vec![result.clone(),result] }}).to_string();
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
                listener
            });
            let mut cmd = tickbrew(Some(addr), Some(ALICE), &["clx", "--yes", CLX_ACCOUNT]);
            cmd.stderr(Stdio::piped());
            cmd.stdout(match mode {
                "closed" => closed_stdout(),
                "full" => Stdio::from(
                    std::fs::OpenOptions::new()
                        .write(true)
                        .open("/dev/full")
                        .unwrap(),
                ),
                _ => Stdio::piped(),
            });
            let mut child = cmd.spawn().unwrap();
            if mode == "read_all" {
                // Control case preserves the first-line assertion without racing a later write.
                let reader = BufReader::new(child.stdout.take().unwrap());
                let lines: Vec<Value> = reader
                    .lines()
                    .map(|line| serde_json::from_str(&line.unwrap()).unwrap())
                    .collect();
                let first = &lines[0];
                assert_eq!(
                    first[if expected == 5 { "state" } else { "outcome" }],
                    if expected == 5 { "unknown" } else { outcome }
                );
                assert_eq!(lines.last().unwrap()["type"], "clx_done");
                assert_eq!(lines.last().unwrap()["complete"], complete);
                let start = usize::from(expected == 5);
                let results = &lines[start..lines.len() - 1];
                assert_eq!(results.len(), if outcome.is_empty() { 0 } else { 2 });
                for result in results {
                    assert_eq!(
                        result,
                        &json!({"outcome":outcome,"reason":"fixture reason"})
                    );
                }
            }
            let out = child.wait_with_output().unwrap();
            let listener = worker.join().unwrap();
            listener.set_nonblocking(true).unwrap();
            assert!(
                matches!(listener.accept(), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock),
                "nothing was resent"
            );
            let expected = if expected == 0 && mode == "full" {
                1
            } else {
                expected
            };
            assert_eq!(code(&out), expected, "{complete} {outcome} {mode}: {out:?}");
            assert!(out.stdout.is_empty());
            let err = String::from_utf8_lossy(&out.stderr);
            if expected == 5 {
                assert!(err.contains("nothing was resent"));
            }
            if mode == "full" {
                assert!(err.contains("cannot write to stdout"));
            } else if expected != 5 {
                assert!(err.is_empty(), "{err}");
            }
        }
    }
}

#[test]
fn clx_engine_link_loss_keeps_exit_5_with_closed_stdout() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(Some("exit-after-receive"));
    let out = tickbrew(
        Some(server.addr),
        Some(ALICE),
        &["clx", "--yes", CLX_ACCOUNT],
    )
    .stdout(closed_stdout())
    .stderr(Stdio::piped())
    .output()
    .unwrap();
    assert_eq!(code(&out), 5, "{out:?}");
    assert!(out.stdout.is_empty());
    assert!(String::from_utf8_lossy(&out.stderr).contains("nothing was resent"));
    let log = std::fs::read_to_string(server.command_log()).unwrap();
    let commands: Vec<Value> = log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(commands.len(), 1, "{commands:?}");
    assert_eq!(commands[0]["type"], "panic_close");
}

/// A local Gateway stub that records every request, including unexpected retries.
fn settings_stub(
    args: &[&str],
    reply: impl Fn(&str, &Value) -> (&'static str, Value) + Send + 'static,
) -> (Output, Vec<(String, Value)>) {
    settings_stub_raw(args, move |method, body| {
        let (status, response) = reply(method, body);
        (status, response.to_string())
    })
}

fn settings_stub_raw(
    args: &[&str],
    reply: impl Fn(&str, &Value) -> (&'static str, String) + Send + 'static,
) -> (Output, Vec<(String, Value)>) {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let addr = listener.local_addr().unwrap();
    let done = Arc::new(AtomicBool::new(false));
    let stopped = done.clone();
    let worker = std::thread::spawn(move || {
        let mut requests = Vec::new();
        loop {
            let (mut stream, _) = match listener.accept() {
                Ok(s) => s,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    if stopped.load(Ordering::SeqCst) {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(2));
                    continue;
                }
                Err(e) => panic!("accept: {e}"),
            };
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut first = String::new();
            reader.read_line(&mut first).unwrap();
            let mut length = 0;
            let mut headers = String::new();
            loop {
                let mut line = String::new();
                assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                if let Some(n) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = n.trim().parse::<usize>().unwrap();
                }
                headers += &line;
            }
            assert!(
                headers
                    .to_ascii_lowercase()
                    .contains("authorization: bearer dev-alice")
            );
            let mut bytes = vec![0; length];
            reader.read_exact(&mut bytes).unwrap();
            let body = if bytes.is_empty() {
                Value::Null
            } else {
                serde_json::from_slice(&bytes).unwrap()
            };
            let (status, response) = reply(first.trim(), &body);
            requests.push((first.trim().to_owned(), body));
            write!(
                stream,
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",
                response.len()
            )
            .unwrap();
        }
        requests
    });
    let out = run(&mut tickbrew(Some(addr), Some(ALICE), args));
    done.store(true, Ordering::SeqCst);
    (out, worker.join().unwrap())
}

#[test]
fn settings_exec_generates_uuid_v4_and_preserves_supplied_id() {
    for id in [None, Some("7F1E0000-0000-4000-8000-000000000001")] {
        let mut body = json!({"op":"set","settings":{"warnings_confirm":"off"}});
        if let Some(id) = id {
            body["command_id"] = id.into();
        }
        let (out, requests) = settings_stub(
            &[
                "exec",
                &format!("{CLX_ACCOUNT}/settings"),
                &body.to_string(),
            ],
            |_, sent| {
                (
                    "200 OK",
                    json!({"command_id":sent["command_id"],"persisted":true,"settings":{"warnings_confirm":{"value":"off","default":false}},"path":CLX_ACCOUNT}),
                )
            },
        );
        assert_eq!(code(&out), 0, "{out:?}");
        assert!(out.stderr.is_empty(), "{out:?}");
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].0,
            "POST /v1/ns/adapter/sim/TickBrew/sim/SIM-001/settings HTTP/1.1"
        );
        let sent = &requests[0].1;
        let actual = sent["command_id"].as_str().expect("generated command_id");
        let uuid = uuid::Uuid::parse_str(actual).unwrap();
        assert_eq!(uuid.get_version_num(), 4);
        assert_eq!(uuid.get_variant(), uuid::Variant::RFC4122);
        if let Some(id) = id {
            assert_eq!(actual, id);
        }
        body["command_id"] = actual.into();
        assert_eq!(*sent, body);
        assert_eq!(
            stdout_json(&out),
            json!({"command_id":actual,"persisted":true,"settings":{"warnings_confirm":{"value":"off","default":false}},"path":CLX_ACCOUNT})
        );
    }
}

#[test]
fn settings_exec_maps_replies_and_keeps_other_500_unknown() {
    let id = "7f1e0000-0000-4000-8000-000000000001";
    let path = format!("{CLX_ACCOUNT}/settings");
    for (status, response, expected) in [
        (
            "202 Accepted",
            json!({"command_id":id,"state":"unknown","path":CLX_ACCOUNT,"reason":"no answer from the engine; nothing was resent"}),
            5,
        ),
        (
            "500 Internal Server Error",
            json!({"error":{"code":"settings_not_saved","message":"cannot save settings"}}),
            3,
        ),
        (
            "500 Internal Server Error",
            json!({"error":{"code":"other","message":"unexpected failure"}}),
            5,
        ),
        (
            "400 Bad Request",
            json!({"error":{"code":"invalid","message":"unknown setting"}}),
            3,
        ),
        (
            "200 OK",
            json!({"command_id":id,"path":CLX_ACCOUNT,"persisted":true,"settings":{"warnings_confirm":{"value":"off","default":false}}}),
            0,
        ),
    ] {
        let response_copy = response.clone();
        let body = json!({"op":"set","command_id":id,"settings":{"warnings_confirm":"off"}});
        let (out, requests) = settings_stub(&["exec", &path, &body.to_string()], move |_, _| {
            (status, response_copy.clone())
        });
        assert_eq!(code(&out), expected, "{status}: {out:?}");
        assert_eq!(
            requests,
            vec![(
                "POST /v1/ns/adapter/sim/TickBrew/sim/SIM-001/settings HTTP/1.1".into(),
                body
            )]
        );
        match expected {
            0 => {
                assert_eq!(stdout_json(&out), response);
                assert!(out.stderr.is_empty());
            }
            3 => {
                assert!(out.stdout.is_empty());
                assert_eq!(stderr_json(&out), response);
            }
            5 => {
                assert_eq!(
                    stdout_json(&out),
                    json!({"state":"unknown","command_id":id,"path":"adapter/sim/TickBrew/sim/SIM-001/settings"})
                );
                assert!(String::from_utf8_lossy(&out.stderr).contains("nothing was resent"));
            }
            _ => unreachable!(),
        }
    }
}

#[test]
fn settings_clx_confirmation_follows_warnings_and_read_failures() {
    for (status, settings) in [
        (
            "200 OK",
            json!({"settings":{"warnings_confirm":{"value":"off","default":false},"warnings_popup":{"value":"on","default":true}},"path":CLX_ACCOUNT,"persisted":true}),
        ),
        (
            "200 OK",
            json!({"settings":{"warnings_confirm":{"value":"on","default":true},"warnings_popup":{"value":"off","default":false}}}),
        ),
        ("403 Forbidden", json!({"error":{"code":"forbidden"}})),
        ("404 Not Found", json!({"error":{"code":"not_found"}})),
        ("200 OK", json!({"settings":{}})),
        ("200 OK", json!("not JSON")),
    ] {
        for all in [false, true] {
            for yes in [false, true] {
                let mut args = vec!["clx", if all { "--all" } else { CLX_ACCOUNT }];
                if yes {
                    args.push("--yes");
                }
                let settings_copy = settings.clone();
                let (out, requests) = settings_stub_raw(&args, move |method, sent| {
                    if method.starts_with("GET ") {
                        return (
                            status,
                            settings_copy
                                .as_str()
                                .map(str::to_owned)
                                .unwrap_or_else(|| settings_copy.to_string()),
                        );
                    }
                    (
                        "200 OK",
                        json!({"command_id":sent["command_id"],"accounts":[CLX_ACCOUNT],"complete":true,"results":[]}).to_string(),
                    )
                });
                let proceeds = yes
                    || (!all
                        && status == "200 OK"
                        && settings["settings"]["warnings_confirm"]["value"] == "off");
                assert_eq!(
                    code(&out),
                    if proceeds { 0 } else { 7 },
                    "{status}, {settings}, all={all}, yes={yes}: {out:?}"
                );
                let gets: Vec<_> = requests
                    .iter()
                    .filter(|(r, _)| r.starts_with("GET "))
                    .collect();
                if !all && !yes {
                    assert_eq!(gets.len(), 1);
                    assert_eq!(
                        gets[0].0,
                        "GET /v1/ns/adapter/sim/TickBrew/sim/SIM-001/settings HTTP/1.1"
                    );
                    assert_eq!(gets[0].1, Value::Null);
                    assert!(requests[0].0.starts_with("GET "));
                } else {
                    assert!(gets.is_empty(), "{gets:?}");
                }
                let posts: Vec<_> = requests
                    .iter()
                    .filter(|(r, _)| r.starts_with("POST "))
                    .collect();
                assert_eq!(posts.len(), usize::from(proceeds));
                if proceeds {
                    assert_eq!(
                        posts[0].0,
                        format!(
                            "POST /v1/ns/{} HTTP/1.1",
                            if all {
                                "adapter"
                            } else {
                                "adapter/sim/TickBrew/sim/SIM-001"
                            }
                        )
                    );
                    let id = posts[0].1["command_id"].as_str().unwrap();
                    assert_eq!(uuid::Uuid::parse_str(id).unwrap().get_version_num(), 4);
                    assert_eq!(posts[0].1, json!({"op":"panic_close","command_id":id}));
                    assert_eq!(
                        stdout_json(&out),
                        json!({"type":"clx_done","command_id":id,"accounts":[CLX_ACCOUNT],"complete":true,"counts":{}})
                    );
                    assert!(out.stderr.is_empty(), "{out:?}");
                } else {
                    assert!(out.stdout.is_empty());
                    assert_eq!(
                        String::from_utf8_lossy(&out.stderr),
                        "tickbrew clx: not confirmed; nothing was sent; pass --yes to confirm\n"
                    );
                }
            }
        }
    }
    for yes in [false, true] {
        let addr = closed_port();
        let mut args = vec!["clx", CLX_ACCOUNT];
        if yes {
            args.push("--yes");
        }
        let out = run(&mut tickbrew(Some(addr), Some(ALICE), &args));
        assert_eq!(code(&out), if yes { 4 } else { 7 }, "{out:?}");
        assert!(out.stdout.is_empty());
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(err.contains(if yes {
            "nothing was sent"
        } else {
            "not confirmed; nothing was sent; pass --yes"
        }));
    }
}

#[test]
fn settings_help_describes_ids_confirmation_and_exit_codes() {
    for (command, needles) in [
        ("read", vec!["adapter:/<account>/settings"]),
        ("watch", vec!["adapter:/<account>/settings"]),
        (
            "exec",
            vec![
                "settings set",
                "adapter:/<account>/settings",
                r#"{"op":"set","settings":{...}}"#,
                "UUID v4",
                "500 settings_not_saved",
                "settings set answered 202",
                "state",
                "unknown",
            ],
        ),
        (
            "clx",
            vec![
                "/settings",
                "warnings_confirm",
                "off",
                "read fails",
                "--all asks unless --yes",
                "--yes skips both the settings read and confirmation",
            ],
        ),
    ] {
        let out = run(&mut tickbrew(None, None, &[command, "--help"]));
        assert_eq!(code(&out), 0);
        assert!(out.stderr.is_empty());
        let text = String::from_utf8_lossy(&out.stdout);
        for needle in needles {
            assert!(
                text.contains(needle),
                "{command} help lacks {needle}: {text}"
            );
        }
    }
}

#[test]
fn settings_stalled_read_bounds_confirmation_delay() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let worker = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(40)))
            .unwrap();
        let mut request = String::new();
        stream.read_to_string(&mut request).unwrap();
        (listener, request)
    });
    let start = Instant::now();
    let out = run(&mut tickbrew(
        Some(addr),
        Some(ALICE),
        &["clx", CLX_ACCOUNT],
    ));
    let elapsed = start.elapsed();
    let (listener, request) = worker.join().unwrap();
    listener.set_nonblocking(true).unwrap();
    assert!(
        matches!(listener.accept(), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock),
        "no CLX or retry was sent"
    );
    assert!(
        request.starts_with("GET /v1/ns/adapter/sim/TickBrew/sim/SIM-001/settings HTTP/1.1\r\n"),
        "{request}"
    );
    assert!(!request.contains("panic_close"), "{request}");
    assert_eq!(code(&out), 7, "{out:?}");
    assert!(out.stdout.is_empty());
    assert_eq!(
        String::from_utf8_lossy(&out.stderr),
        "tickbrew clx: not confirmed; nothing was sent; pass --yes to confirm\n"
    );
    eprintln!("stalled settings read: {elapsed:?}");
    assert!(
        elapsed < Duration::from_secs(3),
        "confirmation took {elapsed:?}"
    );
}

#[test]
fn settings_warnings_confirm_off_allows_clx_against_real_server() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let out = run(&mut tickbrew(
        Some(server.addr),
        Some(ALICE),
        &[
            "exec",
            &format!("{CLX_ACCOUNT}/settings"),
            r#"{"op":"set","settings":{"warnings_confirm":"off"}}"#,
        ],
    ));
    assert_eq!(code(&out), 0, "{out:?}");
    assert!(out.stderr.is_empty());
    let reply = stdout_json(&out);
    assert_eq!(reply["path"], "adapter:/sim/TickBrew/sim/SIM-001");
    assert_eq!(reply["persisted"], true);
    assert_eq!(
        reply["settings"]["warnings_confirm"],
        json!({"value":"off","default":false})
    );
    let out = run(&mut tickbrew(
        Some(server.addr),
        Some(ALICE),
        &["clx", CLX_ACCOUNT],
    ));
    assert_eq!(code(&out), 0, "{out:?}");
    assert!(out.stderr.is_empty());
    let summary = stdout_json(&out);
    let log = std::fs::read_to_string(server.command_log()).unwrap();
    let commands: Vec<Value> = log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(commands.len(), 2, "{commands:?}");
    assert_eq!(commands[0]["type"], "set_account_settings");
    assert_eq!(commands[0]["command_id"], reply["command_id"]);
    assert_eq!(commands[1]["type"], "panic_close");
    assert_eq!(
        summary,
        json!({"type":"clx_done","command_id":commands[1]["command_id"],"accounts":["adapter:/sim/TickBrew/sim/SIM-001"],"complete":true,"counts":{}})
    );
}

#[test]
fn settings_unrecognized_accepted_exec_reply_is_unknown() {
    for (path, body) in [
        (
            format!("{CLX_ACCOUNT}/settings"),
            json!({"op":"set","command_id":ID_A,"settings":{"warnings_confirm":"off"}}),
        ),
        (
            ORDERS.to_owned(),
            json!({"op":"submit","command_id":ID_A,"instrument":"cfd/SYN","side":"buy","order_type":"market","quantity":"1"}),
        ),
    ] {
        let (out, requests) = settings_stub(&["exec", &path, &body.to_string()], |_, _| {
            ("202 Accepted", json!({"accepted":true}))
        });
        let wire_path = path.replace("adapter:/", "adapter/");
        assert_eq!(
            requests,
            vec![(format!("POST /v1/ns/{wire_path} HTTP/1.1"), body)]
        );
        assert_eq!(code(&out), 5, "{out:?}");
        assert_eq!(
            stdout_json(&out),
            json!({"state":"unknown","command_id":ID_A,"path":wire_path})
        );
        assert_eq!(
            String::from_utf8_lossy(&out.stderr),
            "tickbrew exec: the outcome is unknown; nothing was resent\n"
        );
    }
}

#[test]
fn netting_exec_follows_status_including_restored_plans_and_maps_exits() {
    for plan in [Value::Null, json!({"origin":"submit"})] {
        for (status, exit) in [("filled", 0), ("incomplete", 6), ("unknown", 5)] {
            for op in ["submit", "close", "keep"] {
                let path = if op == "submit" {
                    ORDERS.to_owned()
                } else {
                    format!("{POSITIONS}/virtual-SYN")
                };
                let body = json!({"op":op,"command_id":ID_A,"side":"long"}).to_string();
                let working = json!({"command_id":ID_A,"state":"filled",
                    "netting":{"plan":plan,"status":"working","legs":[]}});
                let terminal = json!({"command_id":ID_A,"state":"filled",
                    "netting":{"plan":plan,"status":status,"legs":[]}});
                let wrap = |order: Value| {
                    if op == "submit" {
                        json!({"orders":[order]})
                    } else {
                        json!({"order":order})
                    }
                };
                let (addr, requests) = sequence_server(vec![
                    (
                        "202 Accepted",
                        json!({"order":{"command_id":ID_A,"state":"forwarded"}}).to_string(),
                    ),
                    ("200 OK", wrap(working).to_string()),
                    ("200 OK", wrap(terminal.clone()).to_string()),
                ]);
                let out = run(&mut tickbrew(
                    Some(addr),
                    Some(ALICE),
                    &["exec", &path, &body],
                ));
                assert_eq!(code(&out), exit, "{op} {status} {plan}: {out:?}");
                if exit == 5 {
                    assert_eq!(
                        stdout_json(&out),
                        json!({"state":"unknown","command_id":ID_A,"path":path})
                    );
                    assert!(String::from_utf8_lossy(&out.stderr).contains("unknown"));
                } else {
                    assert_eq!(stdout_json(&out), json!({"order":terminal}));
                    assert!(out.stderr.is_empty(), "{out:?}");
                }
                let sent: Vec<_> = requests.iter().collect();
                assert_eq!(sent.len(), 3);
                assert_eq!(
                    serde_json::from_str::<Value>(&sent[0].1).unwrap(),
                    serde_json::from_str::<Value>(&body).unwrap()
                );
                let follow = if op == "submit" {
                    ORDERS.to_owned()
                } else {
                    format!("{ORDERS}/{ID_A}")
                };
                for (head, body) in &sent[1..] {
                    assert!(
                        head.starts_with(&format!("GET /v1/ns/{follow} HTTP/1.1")),
                        "{head}"
                    );
                    assert!(body.is_empty());
                }
            }
        }
    }
}

#[test]
fn netting_keep_generates_uuid_and_preserves_explicit_id() {
    for supplied in [false, true] {
        let body = if supplied {
            json!({"op":"keep","command_id":ID_A,"side":"short"})
        } else {
            json!({"op":"keep","side":"short"})
        };
        let order = json!({"state":"filled","netting":{"plan":null,"status":"filled","legs":[]}});
        let (addr, requests) =
            sequence_server(vec![("202 Accepted", json!({"order":order}).to_string())]);
        let out = run(&mut tickbrew(
            Some(addr),
            Some(ALICE),
            &[
                "exec",
                &format!("{POSITIONS}/virtual-SYN"),
                &body.to_string(),
            ],
        ));
        assert_eq!(code(&out), 0, "{out:?}");
        assert_eq!(stdout_json(&out), json!({"order":order}));
        assert!(out.stderr.is_empty());
        let (_, body) = requests.recv_timeout(Duration::from_secs(2)).unwrap();
        let sent: Value = serde_json::from_str(&body).unwrap();
        let id = sent["command_id"].as_str().expect("keep command id");
        assert!(tickbrew_proto::is_uuid(id));
        if supplied {
            assert_eq!(id, ID_A);
        }
        assert_eq!(sent, json!({"op":"keep","command_id":id,"side":"short"}));
        assert!(requests.recv_timeout(Duration::from_secs(2)).is_err());
    }
}

#[test]
fn netting_panic_close_submit_refusal_uses_existing_exit_6() {
    let order = json!({"command_id":ID_A,"state":"refused","reason":"invalid_state: a panic close is in progress on SIM-001"});
    let (addr, requests) = sequence_server(vec![
        (
            "202 Accepted",
            json!({"order":{"command_id":ID_A,"state":"forwarded"}}).to_string(),
        ),
        ("200 OK", json!({"orders":[order]}).to_string()),
    ]);
    let out = run(&mut tickbrew(
        Some(addr),
        Some(ALICE),
        &["exec", ORDERS, &limit_json(ID_A)],
    ));
    assert_eq!(code(&out), 6, "{out:?}");
    assert_eq!(stdout_json(&out), json!({"order":order}));
    assert!(out.stderr.is_empty());
    assert_eq!(requests.iter().count(), 2);
}

#[test]
fn netting_help_documents_statuses_and_virtual_position_examples() {
    let out = run(&mut tickbrew(None, None, &["exec", "--help"]));
    assert_eq!(code(&out), 0);
    assert!(out.stderr.is_empty());
    let text = String::from_utf8(out.stdout).unwrap();
    for needle in [
        "keep",
        "netting.status",
        "filled",
        "incomplete",
        "unknown",
        "tickbrew read adapter:/sim/TickBrew/sim/SIM-001/positions",
        r#"'{"op":"close"}'"#,
        r#"'{"op":"keep","side":"long"}'"#,
    ] {
        assert!(text.contains(needle), "help lacks {needle}: {text}");
    }
}

#[test]
fn engine_status_and_start_help_and_usage_errors() {
    // Top-level help lists both commands.
    let top = run(&mut tickbrew(None, None, &["--help"]));
    assert_eq!(code(&top), 0);
    let top_text = String::from_utf8_lossy(&top.stdout);
    assert!(top_text.contains("engine-status"), "{top_text}");
    assert!(top_text.contains("engine-start"), "{top_text}");

    // Read and watch help list engine:/.
    for cmd in ["read", "watch"] {
        let out = run(&mut tickbrew(None, None, &[cmd, "--help"]));
        assert_eq!(code(&out), 0);
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(text.contains("engine:/"), "{cmd}: {text}");
    }

    // Subcommand help for engine-status and engine-start.
    for (cmd, extra_needle) in [("engine-status", "--json"), ("engine-start", "--timeout")] {
        let out = run(&mut tickbrew(None, None, &[cmd, "--help"]));
        assert_eq!(code(&out), 0, "{cmd}: {out:?}");
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(
            text.starts_with(&format!("usage: tickbrew {cmd}")),
            "{cmd}: {text}"
        );
        for needle in [
            "--server",
            "TICKBREW_TOKEN",
            "--token-file",
            "exit codes",
            "engine:/",
            extra_needle,
        ] {
            assert!(text.contains(needle), "{cmd} lacks {needle}: {text}");
        }
        // Closed stdout ends quietly with exit 0.
        let mut closed = tickbrew(None, None, &[cmd, "--help"]);
        closed.stdout(closed_stdout());
        let out = run(&mut closed);
        assert_eq!(code(&out), 0, "{cmd} --help closed stdout: {out:?}");
    }

    // Usage errors exit 2 without opening a connection.
    for args in [
        &["engine-status", "extra"][..],
        &["engine-start", "extra"][..],
        &["engine-status", "--token", "dev-alice"][..],
        &["engine-start", "--token", "dev-alice"][..],
        &["engine-status", "--unknown"][..],
        &["engine-start", "--unknown"][..],
        &["engine-start", "--timeout", "0"][..],
        &["engine-status", "--server", "https://127.0.0.1:7600"][..],
    ] {
        let out = run(&mut tickbrew(None, None, args));
        assert_eq!(code(&out), 2, "args={args:?}: {out:?}");
        assert!(out.stdout.is_empty(), "args={args:?}: {out:?}");
    }
}

#[test]
fn engine_status_cli_reads_engine_and_maps_exit_codes() {
    let payload = json!({
        "path": "engine:/",
        "state": "running",
        "exits": [],
        "next_start_at": null,
        "can_start": true,
    });

    // Both `engine-status` and `engine-status --json` read GET /v1/ns/engine and print JSON.
    for args in [&["engine-status"][..], &["engine-status", "--json"][..]] {
        let (addr, requests) = sequence_server(vec![("200 OK", payload.to_string())]);
        let out = run(&mut tickbrew(Some(addr), Some(ALICE), args));
        assert_eq!(code(&out), 0, "args={args:?}: {out:?}");
        assert!(out.stderr.is_empty(), "{out:?}");
        assert_eq!(stdout_json(&out), payload);
        let (req, body) = requests.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(req.starts_with("GET /v1/ns/engine "), "{req}");
        assert!(body.is_empty(), "{body}");
    }

    // 401 -> exit 3, error JSON on stderr, stdout empty.
    let err_401 = json!({"error":{"code":"unauthenticated","message":"missing bearer token"}});
    let (addr, _) = sequence_server(vec![("401 Unauthorized", err_401.to_string())]);
    let out = run(&mut tickbrew(Some(addr), None, &["engine-status"]));
    assert_eq!(code(&out), 3, "{out:?}");
    assert!(out.stdout.is_empty());
    assert_eq!(stderr_json(&out), err_401);

    // 503 engine_unavailable -> exit 4.
    let err_503 = json!({"error":{"code":"engine_unavailable","message":"down"}});
    let (addr, _) = sequence_server(vec![("503 Service Unavailable", err_503.to_string())]);
    let out = run(&mut tickbrew(Some(addr), Some(ALICE), &["engine-status"]));
    assert_eq!(code(&out), 4, "{out:?}");
    assert!(out.stdout.is_empty());
    assert_eq!(stderr_json(&out), err_503);

    // Unreachable server -> exit 4.
    let out = run(&mut tickbrew(
        Some(closed_port()),
        Some(ALICE),
        &["engine-status"],
    ));
    assert_eq!(code(&out), 4, "{out:?}");
    assert!(out.stdout.is_empty());

    // Unexpected 500 -> exit 1 (transport).
    let (addr, _) = sequence_server(vec![("500 Internal Server Error", "boom".to_owned())]);
    let out = run(&mut tickbrew(Some(addr), Some(ALICE), &["engine-status"]));
    assert_eq!(code(&out), 1, "{out:?}");
    assert!(out.stdout.is_empty());
}

#[test]
fn engine_start_cli_posts_start_and_maps_exit_codes() {
    let started = json!({
        "path": "engine:/",
        "state": "starting",
        "exits": [],
        "next_start_at": null,
        "can_start": true,
    });

    // 200 OK -> sends POST /v1/ns/engine with exact {"op":"start"} and exits 0.
    let (addr, requests) = sequence_server(vec![("200 OK", started.to_string())]);
    let out = run(&mut tickbrew(Some(addr), Some(ALICE), &["engine-start"]));
    assert_eq!(code(&out), 0, "{out:?}");
    assert!(out.stderr.is_empty(), "{out:?}");
    assert_eq!(stdout_json(&out), started);
    let (req, body) = requests.recv_timeout(Duration::from_secs(2)).unwrap();
    assert!(req.starts_with("POST /v1/ns/engine "), "{req}");
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap(),
        json!({"op": "start"})
    );

    // 403 forbidden and 409 conflict -> exit 3, error JSON on stderr, stdout empty.
    for (status_line, code_str, msg) in [
        ("403 Forbidden", "forbidden", "bob may not access /engine"),
        ("409 Conflict", "conflict", "engine is already running"),
    ] {
        let err = json!({"error":{"code":code_str,"message":msg}});
        let (addr, _) = sequence_server(vec![(status_line, err.to_string())]);
        let out = run(&mut tickbrew(Some(addr), Some(BOB), &["engine-start"]));
        assert_eq!(code(&out), 3, "{status_line}: {out:?}");
        assert!(out.stdout.is_empty());
        assert_eq!(stderr_json(&out), err);
    }

    // Unreachable server -> exit 4.
    let out = run(&mut tickbrew(
        Some(closed_port()),
        Some(ALICE),
        &["engine-start"],
    ));
    assert_eq!(code(&out), 4, "{out:?}");
    assert!(out.stdout.is_empty());

    // Lost reply after sending -> exit 5 with unknown line on stdout.
    let (addr, _) = fake_server(|stream| {
        drop(stream);
    });
    let out = run(&mut tickbrew(Some(addr), Some(ALICE), &["engine-start"]));
    assert_eq!(code(&out), 5, "{out:?}");
    assert_eq!(stdout_json(&out)["state"], "unknown");
}
