//! Black-box tests: a real `tickbrew serve` (with a real engine child, or a stub engine socket) driven over
//! HTTP and WebSocket. Scratch state lives in `tempfile` directories under the system temp dir.

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
    os::unix::net::{UnixListener, UnixStream},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{Mutex, mpsc},
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use tickbrew_proto::{EngineMessage, InstrumentInfo, OrderEventKind, encode_engine};
use tungstenite::{Message, client::IntoClientRequest};

/// Real engines are heavy (a full NautilusTrader node): tests that start one run one at a time.
static SERIAL: Mutex<()> = Mutex::new(());

const ID_A: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0a";
const ID_B: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0b";
const ID_C: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0c";
const ID_D: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0d";

struct Server {
    child: Child,
    addr: SocketAddr,
    dir: tempfile::TempDir,
}

impl Server {
    /// Starts `tickbrew serve` on an ephemeral port and waits for its `listening on` line.
    fn start(extra: &[String]) -> Self {
        Self::start_in(tempfile::tempdir().unwrap(), extra)
    }

    fn start_in(dir: tempfile::TempDir, extra: &[String]) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
            .arg("serve")
            .args(["--listen", "127.0.0.1:0"])
            .arg("--runtime-dir")
            .arg(dir.path().join("rt"))
            .arg("--engine-log")
            .arg(dir.path().join("engine.log"))
            .args(extra)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn tickbrew serve");
        let stdout = child.stdout.take().unwrap();
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                let _ = tx.send(line);
            }
        });
        let deadline = Instant::now() + Duration::from_secs(180);
        let addr = loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let line = rx
                .recv_timeout(left)
                .unwrap_or_else(|_| panic!("serve never reported its address; see engine.log"));
            if let Some(a) = line.strip_prefix("tickbrew: listening on http://") {
                break a.parse().unwrap();
            }
        };
        Self { child, addr, dir }
    }

    /// A real engine with a scripted series and a command log.
    fn real(fault: Option<&str>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("script.txt");
        std::fs::write(&script, "100.00\n".repeat(2000)).unwrap();
        let log = dir.path().join("commands.ndjson");
        let mut args: Vec<String> = [
            "--script",
            script.to_str().unwrap(),
            "--interval-ms",
            "100",
            "--command-log",
            log.to_str().unwrap(),
        ]
        .iter()
        .flat_map(|a| ["--engine-arg".to_owned(), (*a).to_owned()])
        .collect();
        if let Some(f) = fault {
            args.extend(["--engine-arg".into(), "--fault".into()]);
            args.extend(["--engine-arg".into(), f.into()]);
        }
        Self::start_in(dir, &args)
    }

    fn command_log(&self) -> PathBuf {
        self.dir.path().join("commands.ndjson")
    }

    fn pid(&self) -> u32 {
        self.child.id()
    }

    fn get(&self, path: &str, token: Option<&str>) -> (u16, Value) {
        http(self.addr, "GET", path, token, None)
    }

    fn post(&self, path: &str, token: &str, body: &Value) -> (u16, Value) {
        http(
            self.addr,
            "POST",
            path,
            Some(token),
            Some(&body.to_string()),
        )
    }

    fn ws(&self, path: &str, token: &str) -> Ws {
        Ws::open(self.addr, path, token).expect("websocket handshake")
    }

    fn submit(&self, token: &str, account: &str, command_id: &str, price: &str) -> (u16, Value) {
        self.post(
            &format!("/v0/ns/accounts/{account}/orders"),
            token,
            &json!({"op":"submit","command_id":command_id,"symbol":"SYN","side":"buy",
                    "order_type":"limit","quantity":"1","price":price}),
        )
    }

    /// Polls the order list until `pred` holds for the order with `command_id`.
    fn wait_order(
        &self,
        token: &str,
        account: &str,
        command_id: &str,
        pred: impl Fn(&Value) -> bool,
    ) -> Value {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let (_, body) = self.get(&format!("/v0/ns/accounts/{account}/orders"), Some(token));
            if let Some(order) = body["orders"]
                .as_array()
                .and_then(|o| o.iter().find(|o| o["command_id"] == command_id))
                && pred(order)
            {
                return order.clone();
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {command_id}: {body}"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn terminate(&mut self) {
        let _ = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status();
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if self.child.try_wait().unwrap().is_some() {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            self.terminate();
        }
    }
}

/// Minimal HTTP/1.1 client: one request, `Connection: close`.
fn http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Option<&str>,
) -> (u16, Value) {
    let auth = token.map(|t| ("Authorization", format!("Bearer {t}")));
    http_with(
        addr,
        method,
        path,
        auth.as_ref().map(|(k, v)| (*k, v.as_str())).as_slice(),
        body,
    )
}

/// Like [`http`] with arbitrary request headers.
fn http_with(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<&str>,
) -> (u16, Value) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    let mut request = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
    for (k, v) in headers {
        request += &format!("{k}: {v}\r\n");
    }
    if let Some(b) = body {
        request += &format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n",
            b.len()
        );
    }
    request += "\r\n";
    request += body.unwrap_or("");
    stream.write_all(request.as_bytes()).unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let text = String::from_utf8_lossy(&raw);
    let (head, body) = text.split_once("\r\n\r\n").expect("http response");
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (
        status,
        serde_json::from_str(body.trim()).unwrap_or(Value::Null),
    )
}

#[derive(Debug)]
enum Frame {
    Json(Value),
    Close(Option<u16>),
    Timeout,
    End,
}

struct Ws {
    socket: tungstenite::WebSocket<tungstenite::stream::MaybeTlsStream<TcpStream>>,
}

impl Ws {
    fn open(addr: SocketAddr, path: &str, token: &str) -> Result<Self, tungstenite::Error> {
        Self::open_with(addr, path, Some(&format!("tickbrew.v0, bearer.{token}")))
    }

    fn open_with(
        addr: SocketAddr,
        path: &str,
        protocols: Option<&str>,
    ) -> Result<Self, tungstenite::Error> {
        let mut request = format!("ws://{addr}{path}").into_client_request().unwrap();
        if let Some(p) = protocols {
            request
                .headers_mut()
                .insert("Sec-WebSocket-Protocol", p.parse().unwrap());
        }
        let (socket, response) = tungstenite::connect(request)?;
        assert_eq!(
            response.headers().get("Sec-WebSocket-Protocol").unwrap(),
            "tickbrew.v0",
            "the server selects tickbrew.v0"
        );
        Ok(Self { socket })
    }

    fn next(&mut self, timeout: Duration) -> Frame {
        let tcp = match self.socket.get_mut() {
            tungstenite::stream::MaybeTlsStream::Plain(s) => s,
            _ => unreachable!(),
        };
        tcp.set_read_timeout(Some(timeout)).unwrap();
        loop {
            match self.socket.read() {
                Ok(Message::Text(t)) => {
                    return Frame::Json(serde_json::from_str(t.as_str()).unwrap());
                }
                Ok(Message::Close(frame)) => return Frame::Close(frame.map(|f| u16::from(f.code))),
                Ok(_) => {}
                Err(tungstenite::Error::Io(e))
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    return Frame::Timeout;
                }
                Err(_) => return Frame::End,
            }
        }
    }

    /// Next JSON frame whose `type` is `ty` within `timeout`.
    fn next_of_type(&mut self, ty: &str, timeout: Duration) -> Value {
        let deadline = Instant::now() + timeout;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match self.next(left.max(Duration::from_millis(1))) {
                Frame::Json(v) if v["type"] == ty => return v,
                Frame::Json(_) => {}
                other => panic!("expected a {ty} frame, got {other:?}"),
            }
        }
    }

    /// Order states seen in `order_update` frames for `command_id` until `last` appears.
    fn order_states(&mut self, command_id: &str, last: &str, timeout: Duration) -> Vec<String> {
        let deadline = Instant::now() + timeout;
        let mut states = Vec::new();
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match self.next(left.max(Duration::from_millis(1))) {
                Frame::Json(v)
                    if v["type"] == "order_update" && v["order"]["command_id"] == command_id =>
                {
                    let state = v["order"]["state"].as_str().unwrap().to_owned();
                    states.push(state.clone());
                    if state == last {
                        return states;
                    }
                }
                Frame::Json(_) => {}
                other => panic!("expected order updates, got {other:?} after {states:?}"),
            }
        }
    }
}

fn pss_kib(pid: u32) -> u64 {
    let text = std::fs::read_to_string(format!("/proc/{pid}/smaps_rollup")).unwrap();
    text.lines()
        .find_map(|l| l.strip_prefix("Pss:"))
        .and_then(|v| v.trim().trim_end_matches("kB").trim().parse().ok())
        .expect("Pss line")
}

fn lines_in(path: &Path) -> usize {
    std::fs::read_to_string(path).map_or(0, |t| t.lines().filter(|l| !l.trim().is_empty()).count())
}

fn states_of(order: &Value) -> Vec<String> {
    order["history"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["state"].as_str().unwrap().to_owned())
        .collect()
}

fn children_of(pid: u32) -> Vec<u32> {
    std::fs::read_to_string(format!("/proc/{pid}/task/{pid}/children"))
        .unwrap_or_default()
        .split_whitespace()
        .filter_map(|p| p.parse().ok())
        .collect()
}

#[test]
fn real_engine_authentication_orders_grants_and_market() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut server = Server::real(None);
    let log = server.command_log();
    let alice = "dev-alice";
    let bob = "dev-bob";

    // Authentication: 401 without a token, with an unknown token, and with a `?token=` query.
    assert_eq!(server.get("/v0/whoami", None).0, 401);
    let (status, body) = server.get("/v0/ns/accounts", None);
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (401, Some("unauthenticated"))
    );
    assert_eq!(server.get("/v0/ns/accounts", Some("nope")).0, 401);
    assert_eq!(server.get("/v0/ns/accounts?token=dev-alice", None).0, 401);
    assert_eq!(
        server.get("/v0/ns/accounts?token=dev-alice", Some(alice)).0,
        401
    );
    assert_eq!(
        server.get("/v0/whoami", Some(alice)),
        (200, json!({"user": "alice"}))
    );
    assert!(matches!(
        Ws::open(server.addr, "/v0/ns/market/SYN/quotes?token=dev-alice", "nope"),
        Err(tungstenite::Error::Http(r)) if r.status() == 401
    ));

    // /market/SYN/quotes: read and watch work for every authenticated user.
    let mut quotes = server.ws("/v0/ns/market/SYN/quotes", bob);
    let quote = quotes.next_of_type("quote", Duration::from_secs(10));
    for key in ["bid", "ask", "bid_size", "ask_size"] {
        assert!(quote[key].is_string(), "{key} is a decimal string: {quote}");
    }
    assert_eq!(quote["symbol"], "SYN");
    assert!(quote["ts_event"].is_u64());
    let (status, last) = server.get("/v0/ns/market/SYN/quotes", Some(bob));
    assert_eq!(status, 200);
    assert!(last["bid"].is_string() && last["ts_event"].is_u64() && last.get("type").is_none());
    assert_eq!(server.get("/v0/ns/market/XYZ/quotes", Some(bob)).0, 404);
    std::thread::sleep(Duration::from_secs(1));
    eprintln!(
        "PSS tickbrew serve (idle, one watch open): {} KiB",
        pss_kib(server.pid())
    );

    // AC6a: bob has no grant on SIM-001: watch and exec are 403 and the engine receives 0 commands.
    assert!(matches!(
        Ws::open(server.addr, "/v0/ns/accounts/SIM-001/orders", bob),
        Err(tungstenite::Error::Http(r)) if r.status() == 403
    ));
    let (status, body) = server.submit(bob, "SIM-001", ID_A, "99.75");
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (403, Some("forbidden"))
    );
    assert_eq!(
        server.get("/v0/ns/accounts/SIM-001/orders", Some(bob)).0,
        403
    );
    assert_eq!(
        server
            .post(
                "/v0/ns/accounts/SIM-001",
                bob,
                &json!({"op":"grant","user":"bob","rights":["read"]})
            )
            .0,
        403
    );
    assert_eq!(lines_in(&log), 0, "the engine received no command from bob");

    // AC3: alice's buy limit goes forwarded -> received -> submitted -> accepted -> filled.
    let mut watch = server.ws("/v0/ns/accounts/SIM-001/orders", alice);
    let snapshot = watch.next_of_type("snapshot", Duration::from_secs(5));
    assert_eq!(snapshot["orders"], json!([]));
    let (status, body) = server.submit(alice, "SIM-001", ID_A, "100.25");
    assert_eq!(status, 202, "{body}");
    assert_eq!(body["order"]["state"], "forwarded");
    assert_eq!(body["order"]["command_id"], ID_A);
    let states = watch.order_states(ID_A, "filled", Duration::from_secs(30));
    assert_eq!(
        states,
        ["forwarded", "received", "submitted", "accepted", "filled"]
    );
    let order = server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "filled");
    assert_eq!(
        states_of(&order),
        ["forwarded", "received", "submitted", "accepted", "filled"]
    );
    assert!(order["fill"]["price"].is_string(), "{order}");
    assert!(order["fill"]["ts_event"].is_u64() && order["fill"]["quantity"] == "1");
    assert!(order["client_order_id"].as_str().unwrap().starts_with("O-"));
    assert!(order["venue_order_id"].is_string());
    assert_eq!(
        (order["late"].clone(), order["unknown_reason"].clone()),
        (json!(false), Value::Null)
    );
    assert!(
        order["history"][2]["ts_event"].is_u64(),
        "submitted carries ts_event: {order}"
    );
    assert_eq!(lines_in(&log), 1);

    // A repeated command_id, in any case, returns the existing order and is never forwarded again.
    let (status, again) = server.submit(alice, "SIM-001", ID_A, "100.25");
    assert_eq!(
        (status, again["order"]["command_id"].clone()),
        (200, json!(ID_A))
    );
    let (status, upper) = server.submit(alice, "SIM-001", &ID_A.to_uppercase(), "100.25");
    assert_eq!(
        (status, upper["order"]["command_id"].clone()),
        (200, json!(ID_A))
    );
    assert_eq!(upper["order"]["state"], "filled");
    assert_eq!(lines_in(&log), 1, "duplicates are not forwarded");

    // Value rules are enforced before anything is forwarded.
    for body in [
        json!({"op":"submit","command_id":"not-a-uuid","symbol":"SYN","side":"buy","order_type":"limit","quantity":"1","price":"99.75"}),
        json!({"op":"submit","command_id":ID_D,"symbol":"SYN","side":"hold","order_type":"limit","quantity":"1","price":"99.75"}),
        json!({"op":"submit","command_id":ID_D,"symbol":"SYN","side":"buy","order_type":"limit","quantity":"1","price":99.75}),
        json!({"op":"nonsense"}),
    ] {
        let (status, err) = server.post("/v0/ns/accounts/SIM-001/orders", alice, &body);
        assert_eq!(
            (status, err["error"]["code"].as_str()),
            (400, Some("invalid")),
            "{body}"
        );
    }
    assert_eq!(lines_in(&log), 1);

    // AC4: NautilusTrader's own denial reason is shown.
    let (status, _) = server.submit(alice, "SIM-001", ID_B, "99.755");
    assert_eq!(status, 202);
    let denied = server.wait_order(alice, "SIM-001", ID_B, |o| o["state"] == "denied");
    assert_eq!(
        denied["reason"],
        "PRICE_PRECISION_EXCEEDS_MAXIMUM: field=PRICE, price=99.755, precision=3, max_precision=2"
    );
    assert_eq!(states_of(&denied), ["forwarded", "received", "denied"]);
    assert_eq!(lines_in(&log), 2);

    // Grants: execute grants are not supported; only the owner can grant.
    let (status, err) = server.post(
        "/v0/ns/accounts/SIM-001",
        alice,
        &json!({"op":"grant","user":"bob","rights":["execute"]}),
    );
    assert_eq!(
        (status, err["error"]["code"].as_str()),
        (400, Some("grant_not_supported"))
    );
    let (status, err) = server.post(
        "/v0/ns/accounts/SIM-001",
        alice,
        &json!({"op":"grant","user":"bob","rights":["read","execute"]}),
    );
    assert_eq!(
        (status, err["error"]["code"].as_str()),
        (400, Some("grant_not_supported"))
    );
    assert_eq!(
        server.get("/v0/ns/accounts/SIM-001/orders", Some(bob)).0,
        403,
        "a refused grant grants nothing"
    );

    // AC6b: alice grants bob `read`; bob sees alice's order updates live, and his submit is still 403.
    let (status, _) = server.post(
        "/v0/ns/accounts/SIM-001",
        alice,
        &json!({"op":"grant","user":"bob","rights":["read"]}),
    );
    assert_eq!(status, 200);
    let (status, info) = server.get("/v0/ns/accounts/SIM-001", Some(alice));
    assert_eq!(status, 200);
    assert_eq!(
        info,
        json!({"account":"SIM-001","owner":"alice","grants":[{"user":"bob","rights":["read"]}]})
    );
    let (_, info) = server.get("/v0/ns/accounts/SIM-001", Some(bob));
    assert_eq!(
        info,
        json!({"account":"SIM-001","owner":"alice"}),
        "grants are only shown to the owner"
    );
    let (_, list) = server.get("/v0/ns/accounts", Some(bob));
    assert_eq!(
        list,
        json!({"accounts":[
            {"account":"SIM-001","owner":"alice","rights":["read"]},
            {"account":"SIM-002","owner":"bob","rights":["read","execute"]},
        ]})
    );
    let mut bob_watch = server.ws("/v0/ns/accounts/SIM-001/orders", bob);
    let snapshot = bob_watch.next_of_type("snapshot", Duration::from_secs(5));
    assert_eq!(
        snapshot["orders"].as_array().unwrap().len(),
        2,
        "bob sees alice's earlier orders"
    );
    let (status, _) = server.submit(alice, "SIM-001", ID_C, "99.75");
    assert_eq!(status, 202);
    let states = bob_watch.order_states(ID_C, "accepted", Duration::from_secs(30));
    assert_eq!(
        states,
        ["forwarded", "received", "submitted", "accepted"],
        "bob sees alice's order live"
    );
    let (status, _) = server.submit(bob, "SIM-001", ID_D, "99.75");
    assert_eq!(status, 403, "read does not allow exec");
    let (status, _) = server.post(
        "/v0/ns/accounts/SIM-001",
        bob,
        &json!({"op":"grant","user":"bob","rights":["read"]}),
    );
    assert_eq!(status, 403, "grantees cannot re-grant");
    let (status, _) = server.post(
        "/v0/ns/accounts/SIM-001",
        bob,
        &json!({"op":"revoke","user":"bob"}),
    );
    assert_eq!(status, 403, "grantees cannot revoke");
    assert_eq!(
        lines_in(&log),
        3,
        "bob's refused submit never reached the engine"
    );
    // bob's own account is separate: his order does not reach alice's watch.
    let (status, _) = server.submit(bob, "SIM-002", ID_D, "99.75");
    assert_eq!(status, 202);
    server.wait_order(bob, "SIM-002", ID_D, |o| o["state"] == "accepted");
    assert_eq!(lines_in(&log), 4);
    assert_eq!(
        server.get("/v0/ns/accounts/SIM-002/orders", Some(alice)).0,
        403
    );

    // AC6c: alice revokes; bob's watch is told and closed with 4403 within 1 s.
    let started = Instant::now();
    let (status, _) = server.post(
        "/v0/ns/accounts/SIM-001",
        alice,
        &json!({"op":"revoke","user":"bob"}),
    );
    assert_eq!(status, 200);
    let mut seen = Vec::new();
    let close = loop {
        match bob_watch.next(Duration::from_secs(2)) {
            Frame::Json(v) if v["type"] == "closed" => seen.push(v),
            Frame::Json(_) => {}
            Frame::Close(code) => break code,
            other => panic!("expected the watch to close, got {other:?}"),
        }
    };
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "closed within 1 s: {:?}",
        started.elapsed()
    );
    assert_eq!(seen, [json!({"type":"closed","reason":"grant_revoked"})]);
    assert_eq!(close, Some(4403));
    assert_eq!(
        server.get("/v0/ns/accounts/SIM-001/orders", Some(bob)).0,
        403
    );
    // alice's own watch is unaffected.
    let (status, _) = server.get("/v0/ns/accounts/SIM-001/orders", Some(alice));
    assert_eq!(status, 200);

    // Stop: the engine child dies with the Gateway.
    let engines = children_of(server.pid());
    assert_eq!(engines.len(), 1, "one engine child: {engines:?}");
    eprintln!(
        "PSS tickbrew serve (after activity): {} KiB",
        pss_kib(server.pid())
    );
    server.terminate();
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        !Path::new(&format!("/proc/{}", engines[0])).exists(),
        "engine child was killed"
    );
}

#[test]
fn engine_killed_after_receive_is_unknown_and_logged_once() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(Some("exit-after-receive"));
    let log = server.command_log();
    let (status, body) = server.submit("dev-alice", "SIM-001", ID_A, "99.75");
    assert_eq!(
        (status, body["order"]["state"].clone()),
        (202, json!("forwarded"))
    );
    let order = server.wait_order("dev-alice", "SIM-001", ID_A, |o| o["state"] == "unknown");
    assert_eq!(order["unknown_reason"], "engine_link_lost");
    assert_eq!(order["late"], false);
    assert_eq!(lines_in(&log), 1, "the engine log shows exactly one submit");
    // Nothing is resent: the same command_id returns the unknown order, a new one is refused as not forwarded.
    let (status, again) = server.submit("dev-alice", "SIM-001", ID_A, "99.75");
    assert_eq!(
        (status, again["order"]["state"].clone()),
        (200, json!("unknown"))
    );
    let (status, err) = server.submit("dev-alice", "SIM-001", ID_B, "99.75");
    assert_eq!(
        (status, err["error"]["code"].as_str()),
        (503, Some("engine_unavailable"))
    );
    assert_eq!(lines_in(&log), 1);
    let (_, orders) = server.get("/v0/ns/accounts/SIM-001/orders", Some("dev-alice"));
    assert_eq!(
        orders["orders"].as_array().unwrap().len(),
        1,
        "the refused submit created no order"
    );
}

/// A stub engine: says `hello`, records `submit_order` lines and never answers unless told to.
struct Stub {
    commands: mpsc::Receiver<Value>,
    writer: UnixStream,
}

impl Stub {
    fn start(socket: &Path) -> (UnixListener, mpsc::Receiver<Stub>) {
        let listener = UnixListener::bind(socket).unwrap();
        let accept = listener.try_clone().unwrap();
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let Ok((stream, _)) = accept.accept() else {
                return;
            };
            let mut writer = stream.try_clone().unwrap();
            let hello = EngineMessage::Hello {
                engine: "stub".into(),
                version: "0".into(),
                nautilus: "0".into(),
                accounts: vec!["SIM-001".into(), "SIM-002".into()],
                instruments: vec![InstrumentInfo {
                    symbol: "SYN".into(),
                    tick_size: "0.25".into(),
                    price_precision: 2,
                    quote_currency: "USD".into(),
                }],
            };
            writeln!(writer, "{}", encode_engine(&hello).unwrap()).unwrap();
            let (ctx, crx) = mpsc::channel();
            tx.send(Stub {
                commands: crx,
                writer,
            })
            .unwrap();
            for line in BufReader::new(stream).lines().map_while(Result::ok) {
                let value: Value = serde_json::from_str(&line).unwrap();
                if value["type"] == "submit_order" {
                    let _ = ctx.send(value);
                }
            }
        });
        (listener, rx)
    }

    fn send(&mut self, msg: &EngineMessage) {
        writeln!(self.writer, "{}", encode_engine(msg).unwrap()).unwrap();
    }
}

#[test]
fn unanswered_order_becomes_unknown_after_the_deadline_and_a_late_event_resolves_it() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("stub.sock");
    let (_listener, stubs) = Stub::start(&socket);
    let server = Server::start(&[
        "--no-spawn-engine".into(),
        "--engine-socket".into(),
        socket.to_str().unwrap().into(),
    ]);
    let mut stub = stubs.recv_timeout(Duration::from_secs(10)).unwrap();
    let alice = "dev-alice";

    let submitted = Instant::now();
    let (status, body) = server.submit(alice, "SIM-001", ID_A, "99.75");
    assert_eq!(
        (status, body["order"]["state"].clone()),
        (202, json!("forwarded"))
    );
    let forwarded = stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(forwarded["command_id"], ID_A);
    // `command_received` is not an order state: it does not satisfy the deadline.
    stub.send(&EngineMessage::CommandReceived {
        command_id: ID_A.into(),
        client_order_id: "O-1".into(),
        duplicate: false,
    });
    let order = server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "received");
    assert_eq!(order["client_order_id"], "O-1");
    assert!(
        submitted.elapsed() < Duration::from_secs(3),
        "still before the deadline"
    );

    let order = server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "unknown");
    assert!(submitted.elapsed() >= Duration::from_secs(3));
    assert_eq!(order["unknown_reason"], "deadline_expired");
    assert_eq!(order["late"], false);
    assert!(
        stub.commands.try_recv().is_err(),
        "the command was never resent"
    );

    // A late authoritative event resolves the unknown order and marks it late.
    stub.send(&EngineMessage::OrderEvent {
        event: OrderEventKind::Accepted,
        command_id: ID_A.into(),
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        client_order_id: "O-1".into(),
        venue_order_id: Some("SIM1-1".into()),
        last_px: None,
        last_qty: None,
        reason: None,
        ts_event: 1_765_000_000_000_000_000,
        ts_init: 1_765_000_000_000_000_000,
    });
    let order = server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "accepted");
    assert_eq!(order["late"], true);
    assert_eq!(order["venue_order_id"], "SIM1-1");
    assert_eq!(
        order["history"].as_array().unwrap().last().unwrap()["ts_event"],
        1_765_000_000_000_000_000u64
    );
    assert!(
        stub.commands.try_recv().is_err(),
        "nothing was resent after the late event"
    );

    // An engine `error` for a command makes it `refused` with the code and message.
    let (status, _) = server.submit(alice, "SIM-001", ID_B, "99.75");
    assert_eq!(status, 202);
    stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    stub.send(&EngineMessage::Error {
        command_id: Some(ID_B.into()),
        code: tickbrew_proto::ErrorCode::UnknownSymbol,
        message: "no such symbol".into(),
    });
    let order = server.wait_order(alice, "SIM-001", ID_B, |o| o["state"] == "refused");
    assert_eq!(order["reason"], "unknown_symbol: no such symbol");
}

fn http_status(r: &Result<Ws, tungstenite::Error>) -> Option<u16> {
    match r {
        Err(tungstenite::Error::Http(r)) => Some(r.status().as_u16()),
        _ => None,
    }
}

fn uuid(n: u32) -> String {
    format!("0b9c3f2e-5d4a-4e1b-9c7a-{n:012x}")
}

#[test]
fn authentication_table_account_scoped_command_ids_paths_and_oversized_submits() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let log = server.command_log();
    let (alice, bob) = ("dev-alice", "dev-bob");
    let addr = server.addr;

    // 401 table over HTTP.
    let bearer = |t: &str| format!("Bearer {t}");
    let cases: Vec<(&str, Vec<(&str, String)>)> = vec![
        ("/v0/ns/accounts", vec![]),
        ("/v0/ns/accounts?token=dev-alice", vec![]),
        (
            "/v0/ns/accounts?token=dev-alice",
            vec![("Authorization", bearer(alice))],
        ),
        (
            "/v0/ns/accounts?x=1&token=",
            vec![("Authorization", bearer(alice))],
        ),
        (
            "/v0/ns/accounts",
            vec![("Authorization", bearer("unknown"))],
        ),
        ("/v0/ns/accounts", vec![("Authorization", "Bearer ".into())]),
        (
            "/v0/ns/accounts",
            vec![("Authorization", "Basic dev-alice".into())],
        ),
        // A `bearer.` subprotocol only authenticates a WebSocket upgrade, never a plain GET.
        (
            "/v0/ns/accounts",
            vec![(
                "Sec-WebSocket-Protocol",
                "tickbrew.v0, bearer.dev-alice".into(),
            )],
        ),
        (
            "/v0/whoami",
            vec![(
                "Sec-WebSocket-Protocol",
                "tickbrew.v0, bearer.dev-alice".into(),
            )],
        ),
    ];
    for (path, headers) in &cases {
        let headers: Vec<(&str, &str)> = headers.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let (status, body) = http_with(addr, "GET", path, &headers, None);
        assert_eq!(
            (status, body["error"]["code"].as_str()),
            (401, Some("unauthenticated")),
            "{path} {headers:?}"
        );
    }
    let (status, _) = http_with(
        addr,
        "POST",
        "/v0/ns/accounts/SIM-001/orders",
        &[],
        Some("{\"op\":\"submit\"}"),
    );
    assert_eq!(status, 401);

    // 401 table over WebSocket.
    let watch = "/v0/ns/accounts/SIM-001/orders";
    for (path, protocols) in [
        (watch.to_owned(), None),
        (watch.to_owned(), Some("tickbrew.v0")),
        (watch.to_owned(), Some("tickbrew.v0, bearer.unknown")),
        (watch.to_owned(), Some("tickbrew.v0, bearer.")),
        (format!("{watch}?token=dev-alice"), Some("tickbrew.v0")),
        (
            format!("{watch}?token=dev-alice"),
            Some("tickbrew.v0, bearer.dev-alice"),
        ),
    ] {
        let r = Ws::open_with(addr, &path, protocols);
        assert_eq!(http_status(&r), Some(401), "{path} {protocols:?}");
    }

    // D1: a command_id used on another account is a 409 that reveals nothing and is not forwarded.
    let (status, _) = server.submit(alice, "SIM-001", ID_A, "99.75");
    assert_eq!(status, 202);
    server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "accepted");
    assert_eq!(lines_in(&log), 1);
    for id in [ID_A.to_owned(), ID_A.to_uppercase()] {
        let (status, body) = server.submit(bob, "SIM-002", &id, "88.25");
        assert_eq!(
            (status, body["error"]["code"].as_str()),
            (409, Some("conflict")),
            "{id}"
        );
        assert!(body.get("order").is_none(), "{body}");
        let text = body.to_string();
        for secret in ["SIM-001", "alice", "99.75", "client_order_id", "history"] {
            assert!(!text.contains(secret), "{secret} leaked: {text}");
        }
    }
    assert_eq!(
        lines_in(&log),
        1,
        "the colliding commands were not forwarded"
    );
    assert_eq!(
        server.get("/v0/ns/accounts/SIM-002/orders", Some(bob)).1["orders"],
        json!([])
    );
    // The same account still gets idempotency.
    let (status, again) = server.submit(alice, "SIM-001", &ID_A.to_uppercase(), "99.75");
    assert_eq!(
        (status, again["order"]["account"].clone()),
        (200, json!("SIM-001"))
    );

    // Path tricks never give bob SIM-001.
    for path in [
        "/v0/ns/accounts%2FSIM-001/orders",
        "/v0/ns/accounts/SIM-001%2Forders",
        "/v0/ns/accounts/../accounts/SIM-001/orders",
        "/v0/ns/accounts/%2e%2e/accounts/SIM-001/orders",
        "/v0/ns/accounts//SIM-001/orders",
        "/v0/ns/accounts/SIM-001/orders/",
        "/v0/ns/accounts/SIM-001/",
        "/v0/ns/accounts/sim-001/orders",
        "/v0/ns/accounts/SIM-001%00/orders",
        "/v0/ns/accounts/SIM-001/orders%00",
        "/v0/ns/market/../accounts/SIM-001/orders",
        "/v0/ns/market/SYN/quotes/../../../accounts/SIM-001/orders",
    ] {
        let (status, body) = server.get(path, Some(bob));
        assert_ne!(status, 200, "{path}: {body}");
        assert!(!body.to_string().contains(ID_A), "{path} leaked: {body}");
        let (status, _) = http(
            addr,
            "POST",
            path,
            Some(bob),
            Some(&json!({"op":"submit"}).to_string()),
        );
        assert_ne!(status, 200, "{path}");
        assert_ne!(status, 202, "{path}");
    }
    assert_eq!(lines_in(&log), 1);

    // Exec on the account itself: no right means 403 before the body is looked at.
    for body in [
        json!({"op":"submit"}),
        json!({"x": 1}),
        json!({"op":"grant"}),
    ] {
        let (status, err) = server.post("/v0/ns/accounts/SIM-001", bob, &body);
        assert_eq!(
            (status, err["error"]["code"].as_str()),
            (403, Some("forbidden")),
            "{body}"
        );
    }
    let (status, _) = http(
        addr,
        "POST",
        "/v0/ns/accounts/SIM-001",
        Some(bob),
        Some("not json"),
    );
    assert_eq!(status, 403);
    // The owner still gets validation errors.
    let (status, err) = server.post("/v0/ns/accounts/SIM-001", alice, &json!({"op":"submit"}));
    assert_eq!(
        (status, err["error"]["code"].as_str()),
        (400, Some("invalid"))
    );
    let (status, err) = server.post("/v0/ns/accounts/SIM-001", alice, &json!({"x": 1}));
    assert_eq!(
        (status, err["error"]["code"].as_str()),
        (400, Some("invalid"))
    );
    // A grantee with `read` but not `execute` is still refused.
    let (status, _) = server.post(
        "/v0/ns/accounts/SIM-001",
        alice,
        &json!({"op":"grant","user":"bob","rights":["read"]}),
    );
    assert_eq!(status, 200);
    let (status, _) = server.post("/v0/ns/accounts/SIM-001", bob, &json!({"op":"submit"}));
    assert_eq!(status, 403);
    let (status, _) = server.submit(bob, "SIM-001", ID_D, "99.75");
    assert_eq!(status, 403);
    assert_eq!(lines_in(&log), 1);

    // A submit that fits the HTTP body limit but not the engine's 64 KiB line is refused before anything is
    // recorded or forwarded.
    let make = |zeros: usize| {
        json!({"op":"submit","command_id":ID_C,"symbol":"SYN","side":"buy","order_type":"limit",
               "quantity":"1","price":format!("{}1", "0".repeat(zeros))})
        .to_string()
    };
    let zeros = 65_528 - make(0).len();
    let body = make(zeros);
    assert!(body.len() <= 65_536);
    let (status, err) = http(
        addr,
        "POST",
        "/v0/ns/accounts/SIM-001/orders",
        Some(alice),
        Some(&body),
    );
    assert_eq!(
        (status, err["error"]["code"].as_str()),
        (400, Some("invalid")),
        "{err}"
    );
    assert_eq!(lines_in(&log), 1);
    let (_, orders) = server.get("/v0/ns/accounts/SIM-001/orders", Some(alice));
    assert_eq!(
        orders["orders"].as_array().unwrap().len(),
        1,
        "no order was recorded"
    );
}

#[test]
fn nothing_reaches_a_watcher_after_the_revoke_returned() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let (alice, bob) = ("dev-alice", "dev-bob");
    let mut next_id = 1000;
    for round in 0..6 {
        let (status, _) = server.post(
            "/v0/ns/accounts/SIM-001",
            alice,
            &json!({"op":"grant","user":"bob","rights":["read"]}),
        );
        assert_eq!(status, 200);
        let mut watch = server.ws("/v0/ns/accounts/SIM-001/orders", bob);
        watch.next_of_type("snapshot", Duration::from_secs(5));
        let reader = std::thread::spawn(move || {
            let mut frames = Vec::new();
            loop {
                match watch.next(Duration::from_secs(10)) {
                    Frame::Json(v) => frames.push(v),
                    Frame::Close(code) => return (frames, code, Instant::now()),
                    other => panic!("expected a close, got {other:?}"),
                }
            }
        });
        let mut after = Vec::new();
        let mut revoked_at = None;
        for i in 0..20 {
            let id = uuid(next_id);
            next_id += 1;
            if revoked_at.is_some() {
                after.push(id.clone());
            }
            let (status, _) = server.submit(alice, "SIM-001", &id, "99.75");
            assert_eq!(status, 202);
            if i == 9 {
                let (status, _) = server.post(
                    "/v0/ns/accounts/SIM-001",
                    alice,
                    &json!({"op":"revoke","user":"bob"}),
                );
                assert_eq!(status, 200);
                revoked_at = Some(Instant::now());
            }
        }
        let (frames, code, closed_at) = reader.join().unwrap();
        assert_eq!(code, Some(4403), "round {round}");
        assert!(
            closed_at.saturating_duration_since(revoked_at.unwrap()) < Duration::from_secs(1),
            "round {round}: closed within 1 s"
        );
        assert_eq!(
            frames.last().unwrap(),
            &json!({"type":"closed","reason":"grant_revoked"})
        );
        for frame in &frames {
            let text = frame.to_string();
            for id in &after {
                assert!(
                    !text.contains(id),
                    "round {round}: post-revoke order {id} leaked: {text}"
                );
            }
        }
    }
}

fn mode(path: &Path) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path).unwrap().permissions().mode() & 0o777
}

fn gone(pid: u32) -> bool {
    match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        Err(_) => true,
        // A zombie has exited; it only waits for its new parent to reap it.
        Ok(stat) => stat
            .rsplit(')')
            .next()
            .is_some_and(|r| r.trim_start().starts_with('Z')),
    }
}

#[test]
fn supervisor_private_files_no_second_engine_and_no_orphan_after_sigkill() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut server = Server::real(None);
    let runtime = server.dir.path().join("rt");
    let socket = runtime.join("engine.sock");
    assert_eq!(mode(&runtime), 0o700);
    assert_eq!(mode(&socket), 0o600);
    assert_eq!(mode(&server.dir.path().join("engine.log")), 0o600);

    // A live engine on the socket path is never attached to, replaced or unlinked.
    let other = tempfile::tempdir().unwrap();
    let second = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .arg("serve")
        .args(["--listen", "127.0.0.1:0"])
        .arg("--runtime-dir")
        .arg(other.path().join("rt2"))
        .arg("--engine-socket")
        .arg(&socket)
        .arg("--engine-log")
        .arg(other.path().join("engine2.log"))
        .output()
        .unwrap();
    assert!(!second.status.success(), "{second:?}");
    let stderr = String::from_utf8_lossy(&second.stderr);
    assert!(stderr.contains("already listening"), "{stderr}");
    assert!(
        !other.path().join("engine2.log").exists(),
        "no second engine was spawned"
    );
    assert!(socket.exists());
    assert_eq!(server.get("/v0/whoami", Some("dev-alice")).0, 200);
    let (status, _) = server.submit("dev-alice", "SIM-001", ID_A, "99.75");
    assert_eq!(status, 202, "the first engine still serves");

    // SIGKILL of serve: the engine child exits on its own (its stdin pipe closes).
    let engines = children_of(server.pid());
    assert_eq!(engines.len(), 1, "{engines:?}");
    let _ = Command::new("kill")
        .args(["-KILL", &server.pid().to_string()])
        .status();
    let _ = server.child.wait();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !gone(engines[0]) {
        assert!(
            Instant::now() < deadline,
            "engine {} survived SIGKILL of serve",
            engines[0]
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn read_grantee_gets_403_before_validation_of_a_malformed_exec() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let log = server.command_log();
    let (alice, bob) = ("dev-alice", "dev-bob");
    let (status, _) = server.post(
        "/v0/ns/accounts/SIM-001",
        alice,
        &json!({"op":"grant","user":"bob","rights":["read"]}),
    );
    assert_eq!(status, 200);
    let url = "/v0/ns/accounts/SIM-001/orders";
    for raw in [
        "not json",
        "{}",
        r#"{"op":"submit"}"#,
        r#"{"op":"nonsense"}"#,
    ] {
        let (status, err) = http(server.addr, "POST", url, Some(bob), Some(raw));
        assert_eq!(
            (status, err["error"]["code"].as_str()),
            (403, Some("forbidden")),
            "{raw}"
        );
    }
    assert_eq!(lines_in(&log), 0, "no command reached the engine");
    // The owner still gets validation errors.
    let (status, err) = http(server.addr, "POST", url, Some(alice), Some("not json"));
    assert_eq!(
        (status, err["error"]["code"].as_str()),
        (400, Some("invalid"))
    );
}

#[test]
fn second_serve_on_the_same_runtime_dir_fails_fast_and_the_lock_is_released_on_exit() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut server = Server::real(None);
    let runtime = server.dir.path().join("rt");
    let socket = runtime.join("engine.sock");
    assert_eq!(mode(&runtime.join("serve.lock")), 0o600);
    let other = tempfile::tempdir().unwrap();
    let second = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .arg("serve")
        .args(["--listen", "127.0.0.1:0"])
        .arg("--runtime-dir")
        .arg(&runtime)
        .arg("--engine-log")
        .arg(other.path().join("engine2.log"))
        .output()
        .unwrap();
    assert!(!second.status.success(), "{second:?}");
    let stderr = String::from_utf8_lossy(&second.stderr);
    assert!(
        stderr.contains("tickbrew serve:")
            && stderr.contains("already running")
            && stderr.contains(runtime.to_str().unwrap()),
        "{stderr}"
    );
    assert!(!other.path().join("engine2.log").exists());
    assert!(socket.exists(), "the first serve's socket is untouched");
    assert_eq!(server.get("/v0/whoami", Some("dev-alice")).0, 200);

    // After the first one shuts down, a new serve on the same directory starts.
    server.terminate();
    assert!(!socket.exists(), "the socket is removed on shutdown");
    assert!(runtime.join("serve.lock").exists(), "the lock file stays");
    let mut again = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .arg("serve")
        .args(["--listen", "127.0.0.1:0"])
        .arg("--runtime-dir")
        .arg(&runtime)
        .arg("--engine-log")
        .arg(other.path().join("engine3.log"))
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut line = String::new();
    BufReader::new(again.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let _ = Command::new("kill")
        .args(["-TERM", &again.id().to_string()])
        .status();
    let _ = again.wait();
    assert!(line.contains("listening on"), "{line}");
}

#[test]
fn serve_without_an_engine_to_spawn_does_not_take_the_runtime_dir_lock() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let first = Server::real(None);
    let runtime = first.dir.path().join("rt");
    let own_socket = runtime.join("engine.sock");
    // The real engine takes one client, so the second serve talks to a stub engine of its own.
    let stub_dir = tempfile::tempdir().unwrap();
    let stub_socket = stub_dir.path().join("stub.sock");
    let (_listener, _stubs) = Stub::start(&stub_socket);
    let extra: Vec<String> = [
        "--runtime-dir",
        runtime.to_str().unwrap(),
        "--no-spawn-engine",
        "--engine-socket",
        stub_socket.to_str().unwrap(),
    ]
    .iter()
    .map(|s| (*s).to_owned())
    .collect();
    let second = Server::start(&extra);
    assert_eq!(second.get("/v0/whoami", Some("dev-alice")).0, 200);
    assert!(own_socket.exists(), "the first serve's socket is untouched");
    assert_eq!(first.get("/v0/whoami", Some("dev-alice")).0, 200);
}
