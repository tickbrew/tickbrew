//! Reading an order of the previous server (`docs/engine-outlives-gateway.md` § An order of the
//! previous server, S8 / V3b).

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
    os::unix::net::{UnixListener, UnixStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use tickbrew_gateway::{config::Config, link::LinkTiming};
use tickbrew_proto::{
    CommandState, ConversionRoute, ConversionStage, Custody, EngineMessage, ErrorCode,
    ExternalOrderState, NettingLeg, NettingLegKind, OrderEventKind, OrderStatus, OrderType, Owner,
    Side, StopInMarket, config::EngineConfig, encode_engine,
};

const RUN_A: &str = "11111111-1111-4111-8111-111111111111";
const STARTED_AT: u64 = 1_735_500_000_000_000_000;

const SIM1_BASE: &str = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001";
const SIM2_BASE: &str = "/v1/ns/adapter/sim/TickBrew/sim/SIM-002";

const ID_1: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c7001";
const ID_2: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c7002";
const ID_3: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c7003";
const ID_4: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c7004";
const ID_5: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c7005";

fn uuid_n(n: usize) -> String {
    format!("0b9c3f2e-5d4a-4e1b-9c7a-{n:012x}")
}

fn hello_line(config: &EngineConfig, run_id: &str, started_at: Option<u64>) -> String {
    encode_engine(&EngineMessage::Hello {
        engine: "fake".into(),
        version: "0".into(),
        nautilus: "0".into(),
        run_id: run_id.into(),
        accounts: config.account_infos(),
        instruments: config.instrument_infos(),
        outlives: Some(true),
        started_at,
        config_digest: None,
    })
    .unwrap()
}

fn replay_done_line() -> String {
    encode_engine(&EngineMessage::ReplayDone).unwrap()
}

#[allow(clippy::too_many_arguments)]
fn snapshot_msg(
    account: &str,
    command_id: &str,
    client_order_id: &str,
    order_type: OrderType,
    price: Option<&str>,
    status: OrderStatus,
    filled_qty: &str,
    avg_px: Option<&str>,
    ts: u64,
) -> EngineMessage {
    EngineMessage::OrderSnapshot {
        command_id: command_id.into(),
        account: account.into(),
        symbol: "SYN".into(),
        client_order_id: client_order_id.into(),
        venue_order_id: Some(format!("V-{client_order_id}")),
        side: Side::Buy,
        order_type,
        quantity: "2".into(),
        price: price.map(str::to_owned),
        trigger_price: None,
        status,
        filled_qty: filled_qty.into(),
        avg_px: avg_px.map(str::to_owned),
        custody: Custody::Venue,
        stop_in_market: Some(StopInMarket::Reject),
        reduce_only: false,
        closes_position: None,
        reason: None,
        ts_event: ts,
        ts_init: ts,
    }
}

#[allow(clippy::too_many_arguments)]
fn order_event_msg(
    account: &str,
    command_id: &str,
    cause_command_id: Option<&str>,
    client_order_id: &str,
    event: OrderEventKind,
    status: OrderStatus,
    filled_qty: Option<&str>,
    ts: u64,
) -> EngineMessage {
    EngineMessage::OrderEvent {
        event,
        status,
        command_id: command_id.into(),
        cause_command_id: cause_command_id.map(str::to_owned),
        account: account.into(),
        symbol: "SYN".into(),
        client_order_id: client_order_id.into(),
        venue_order_id: Some(format!("V-{client_order_id}")),
        last_px: (event == OrderEventKind::Filled).then(|| "100.25".into()),
        last_qty: (event == OrderEventKind::Filled).then(|| "2".into()),
        trade_id: (event == OrderEventKind::Filled).then(|| format!("T-{ts}")),
        position_id: None,
        filled_qty: filled_qty.map(str::to_owned),
        leaves_qty: Some(if status == OrderStatus::Filled {
            "0".into()
        } else {
            "2".into()
        }),
        avg_px: (event == OrderEventKind::Filled).then(|| "100.25".into()),
        quantity: None,
        price: None,
        trigger_price: None,
        reason: None,
        custody: Custody::Venue,
        closes_position: None,
        ts_event: ts,
        ts_init: ts,
    }
}

fn http_raw(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: &str,
    body: Option<&str>,
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut request = format!(
        "{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\nAuthorization: Bearer {token}\r\n"
    );
    if let Some(b) = body {
        request += &format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n",
            b.len()
        );
    }
    request += "\r\n";
    request += body.unwrap_or("");
    stream.write_all(request.as_bytes()).unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap();
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, body.to_owned())
}

fn http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: &str,
    body: Option<&str>,
) -> (u16, Value) {
    let (status, body) = http_raw(addr, method, path, token, body);
    (
        status,
        serde_json::from_str(body.trim()).unwrap_or(Value::Null),
    )
}

fn ws_handshake_status(addr: SocketAddr, path: &str, token: &str) -> u16 {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let req = format!(
        "GET {path} HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
         Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         Sec-WebSocket-Protocol: tickbrew.v1, bearer.{token}\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).unwrap();
    stream.flush().unwrap();
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        stream.read_exact(&mut byte).unwrap();
        head.push(byte[0]);
    }
    let head = String::from_utf8_lossy(&head);
    head.split_whitespace().nth(1).unwrap().parse().unwrap()
}

struct WsClient {
    rx: mpsc::Receiver<Value>,
}

impl WsClient {
    fn connect(addr: SocketAddr, path: &str, token: &str) -> Self {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream.set_read_timeout(None).unwrap();
        let req = format!(
            "GET {path} HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
             Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
             Sec-WebSocket-Protocol: tickbrew.v1, bearer.{token}\r\n\r\n"
        );
        stream.write_all(req.as_bytes()).unwrap();
        stream.flush().unwrap();
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            stream.read_exact(&mut byte).unwrap();
            head.push(byte[0]);
        }
        let status_line = String::from_utf8_lossy(&head);
        assert!(
            status_line.starts_with("HTTP/1.1 101"),
            "expected 101 upgrade for {path}, got {status_line}"
        );
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let mut writer = stream.try_clone().unwrap();
            loop {
                let mut h = [0u8; 2];
                if stream.read_exact(&mut h).is_err() {
                    break;
                }
                let opcode = h[0] & 0x0f;
                let masked = (h[1] & 0x80) != 0;
                let mut len = (h[1] & 0x7f) as u64;
                if len == 126 {
                    let mut ext = [0u8; 2];
                    if stream.read_exact(&mut ext).is_err() {
                        break;
                    }
                    len = u16::from_be_bytes(ext) as u64;
                } else if len == 127 {
                    let mut ext = [0u8; 8];
                    if stream.read_exact(&mut ext).is_err() {
                        break;
                    }
                    len = u64::from_be_bytes(ext);
                }
                let mut mask = [0u8; 4];
                if masked && stream.read_exact(&mut mask).is_err() {
                    break;
                }
                let mut payload = vec![0u8; len as usize];
                if stream.read_exact(&mut payload).is_err() {
                    break;
                }
                if masked {
                    for (i, b) in payload.iter_mut().enumerate() {
                        *b ^= mask[i % 4];
                    }
                }
                match opcode {
                    1 => {
                        if let Ok(v) = serde_json::from_slice::<Value>(&payload)
                            && tx.send(v).is_err()
                        {
                            break;
                        }
                    }
                    8 => break,
                    9 => {
                        let mut pong = vec![0x8a, 0x80, 0, 0, 0, 0];
                        let _ = writer.write_all(&pong);
                        pong.clear();
                    }
                    _ => {}
                }
            }
        });
        Self { rx }
    }

    fn recv(&self, timeout: Duration) -> Value {
        self.rx
            .recv_timeout(timeout)
            .expect("expected websocket message")
    }

    fn recv_until(
        &self,
        timeout: Duration,
        what: &str,
        mut pred: impl FnMut(&Value) -> bool,
    ) -> Value {
        let deadline = Instant::now() + timeout;
        let mut seen = Vec::new();
        loop {
            let rem = deadline.saturating_duration_since(Instant::now());
            assert!(
                !rem.is_zero(),
                "timed out waiting for ws message ({what}); seen: {seen:?}"
            );
            match self.rx.recv_timeout(rem) {
                Ok(v) => {
                    if pred(&v) {
                        return v;
                    }
                    seen.push(v);
                }
                Err(_) => panic!("timed out waiting for ws message ({what}); seen: {seen:?}"),
            }
        }
    }

    fn assert_none(&self, wait: Duration, context: &str) {
        if let Ok(v) = self.rx.recv_timeout(wait) {
            panic!("unexpected ws message ({context}): {v}");
        }
    }
}

struct FakeConn {
    writer: UnixStream,
    commands: mpsc::Receiver<Value>,
}

impl FakeConn {
    fn from_stream(stream: UnixStream) -> Self {
        let writer = stream.try_clone().unwrap();
        let (cmd_tx, cmd_rx) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stream).lines().map_while(Result::ok) {
                if let Ok(v) = serde_json::from_str::<Value>(&line)
                    && v["type"] != "ping"
                {
                    let _ = cmd_tx.send(v);
                }
            }
        });
        Self {
            writer,
            commands: cmd_rx,
        }
    }

    fn send_raw(&mut self, line: &str) -> std::io::Result<()> {
        writeln!(self.writer, "{line}")?;
        self.writer.flush()
    }

    fn send(&mut self, msg: &EngineMessage) {
        self.send_raw(&encode_engine(msg).unwrap()).unwrap();
    }

    fn recv_cmd(&self, timeout: Duration) -> Value {
        self.commands
            .recv_timeout(timeout)
            .expect("expected command from gateway")
    }

    fn assert_no_cmd(&self, wait: Duration) {
        if let Ok(v) = self.commands.recv_timeout(wait) {
            panic!("unexpected command sent to engine: {v}");
        }
    }

    fn close(self) {
        let _ = self.writer.shutdown(std::net::Shutdown::Both);
        drop(self.writer);
    }
}

struct TestGateway {
    addr: SocketAddr,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl TestGateway {
    fn start(mut config: Config) -> Self {
        config.timing = LinkTiming {
            connect_timeout: Duration::from_secs(5),
            hello_timeout: Duration::from_millis(500),
            retry_interval: Duration::from_millis(20),
            ping_interval: Duration::from_secs(60),
            idle_timeout: Duration::from_secs(60),
        };
        let (addr_tx, addr_rx) = mpsc::channel();
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let handle = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let router = tickbrew_gateway::build(config).await.unwrap();
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                addr_tx.send(listener.local_addr().unwrap()).unwrap();
                tokio::select! {
                    _ = tickbrew_gateway::serve(listener, router) => {}
                    _ = stop_rx => {}
                }
            });
        });
        let addr = addr_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("gateway started");
        Self {
            addr,
            stop: Some(stop_tx),
            handle: Some(handle),
        }
    }
}

impl Drop for TestGateway {
    fn drop(&mut self) {
        if let Some(tx) = self.stop.take() {
            let _ = tx.send(());
        }
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn accept_conn(listener: &UnixListener, timeout: Duration) -> FakeConn {
    listener.set_nonblocking(true).unwrap();
    let deadline = Instant::now() + timeout;
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                stream.set_nonblocking(false).unwrap();
                return FakeConn::from_stream(stream);
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for connection"
                );
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(e) => panic!("accept failed: {e}"),
        }
    }
}

fn start_gateway(
    started_at: Option<u64>,
) -> (tempfile::TempDir, UnixListener, TestGateway, FakeConn) {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let cfg = Config::dev(socket);
    let gw_thread = std::thread::spawn(move || TestGateway::start(cfg));
    let mut conn = accept_conn(&listener, Duration::from_secs(5));
    conn.send_raw(&hello_line(&good, RUN_A, started_at))
        .unwrap();
    conn.send_raw(&replay_done_line()).unwrap();
    let gw = gw_thread.join().unwrap();
    (dir, listener, gw, conn)
}

#[test]
fn read_filled_order_of_previous_server_lists_and_allows_watch() {
    let (_dir, _listener, gw, mut conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;

    let reader = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
    });

    let q = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(
        q,
        json!({"v":1,"type":"query_command","command_id":ID_1,"account":"SIM-001"})
    );
    conn.send(&snapshot_msg(
        "SIM-001",
        ID_1,
        "O-fill",
        OrderType::Market,
        None,
        OrderStatus::Filled,
        "2",
        Some("100.25"),
        100,
    ));
    conn.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::Done,
        code: None,
        message: None,
    });

    let (status, body) = reader.join().unwrap();
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["order"]["command_id"], ID_1);
    assert_eq!(body["order"]["state"], "filled");
    assert_eq!(body["order"]["filled_quantity"], "2");
    assert_eq!(body["order"]["avg_px"], "100.25");

    // Now listed once in <account>/orders, and a subsequent read does not query again.
    let (status, list) = http(
        addr,
        "GET",
        &format!("{SIM1_BASE}/orders"),
        "dev-alice",
        None,
    );
    assert_eq!(status, 200, "{list}");
    let orders = list["orders"].as_array().unwrap();
    assert_eq!(orders.len(), 1, "{list}");
    assert_eq!(orders[0]["command_id"], ID_1);

    let (status, again) = http(
        addr,
        "GET",
        &format!("{SIM1_BASE}/orders/{ID_1}"),
        "dev-alice",
        None,
    );
    assert_eq!(status, 200, "{again}");
    assert_eq!(again["order"]["state"], "filled");
    conn.assert_no_cmd(Duration::from_millis(80));

    // Watch opened after the read gets the snapshot immediately.
    let ws = WsClient::connect(addr, &format!("{SIM1_BASE}/orders/{ID_1}"), "dev-alice");
    let snap = ws.recv(Duration::from_secs(2));
    assert_eq!(snap["type"], "snapshot");
    assert_eq!(snap["order"]["command_id"], ID_1);
    assert_eq!(snap["order"]["state"], "filled");
}

#[test]
fn read_working_order_can_be_watched_modified_and_canceled() {
    let (_dir, _listener, gw, mut conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;

    let reader = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
    });

    let q = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    assert_eq!(q["command_id"], ID_1);
    conn.send(&snapshot_msg(
        "SIM-001",
        ID_1,
        "O-work",
        OrderType::Limit,
        Some("99.50"),
        OrderStatus::Accepted,
        "0",
        None,
        100,
    ));
    conn.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::InProgress,
        code: None,
        message: None,
    });

    let (status, body) = reader.join().unwrap();
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["order"]["state"], "accepted");

    let ws = WsClient::connect(addr, &format!("{SIM1_BASE}/orders/{ID_1}"), "dev-alice");
    let snap = ws.recv(Duration::from_secs(2));
    assert_eq!(snap["type"], "snapshot");
    assert_eq!(snap["order"]["state"], "accepted");

    // Modify works as for a replayed order.
    let modify_body = json!({"op": "modify", "command_id": ID_2, "price": "99.75"}).to_string();
    let (status, mod_reply) = http(
        addr,
        "POST",
        &format!("{SIM1_BASE}/orders/{ID_1}"),
        "dev-alice",
        Some(&modify_body),
    );
    assert_eq!(status, 202, "{mod_reply}");
    let m = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(m["type"], "modify_order");
    assert_eq!(m["order_command_id"], ID_1);
    assert_eq!(m["command_id"], ID_2);

    // Cancel works as for a replayed order.
    let cancel_body = json!({"op": "cancel", "command_id": ID_3}).to_string();
    let (status, can_reply) = http(
        addr,
        "POST",
        &format!("{SIM1_BASE}/orders/{ID_1}"),
        "dev-alice",
        Some(&cancel_body),
    );
    assert_eq!(status, 202, "{can_reply}");
    let c = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(c["type"], "cancel_order");
    assert_eq!(c["order_command_id"], ID_1);
    assert_eq!(c["command_id"], ID_3);

    // Live cancel event updates the watched order.
    conn.send(&order_event_msg(
        "SIM-001",
        ID_1,
        Some(ID_3),
        "O-work",
        OrderEventKind::Canceled,
        OrderStatus::Canceled,
        Some("0"),
        120,
    ));
    let upd = ws.recv_until(Duration::from_secs(2), "canceled update", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "canceled"
    });
    assert_eq!(upd["order"]["command_id"], ID_1);
}

#[test]
fn read_canceled_order_of_previous_server() {
    let (_dir, _listener, gw, mut conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;

    let reader = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
    });

    let q = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    conn.send(&snapshot_msg(
        "SIM-001",
        ID_1,
        "O-can",
        OrderType::Limit,
        Some("99.50"),
        OrderStatus::Canceled,
        "0",
        None,
        100,
    ));
    conn.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::Done,
        code: None,
        message: None,
    });

    let (status, body) = reader.join().unwrap();
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["order"]["state"], "canceled");

    let (status, list) = http(
        addr,
        "GET",
        &format!("{SIM1_BASE}/orders"),
        "dev-alice",
        None,
    );
    assert_eq!(status, 200);
    assert_eq!(list["orders"].as_array().unwrap().len(), 1);
}

#[test]
fn read_refused_command_returns_command_object_and_lists_nothing() {
    let (_dir, _listener, gw, mut conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;

    let reader = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
    });

    let q = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    conn.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::Refused,
        code: Some(ErrorCode::UnknownSymbol),
        message: Some("symbol BAD is not configured".into()),
    });

    let (status, body) = reader.join().unwrap();
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        body,
        json!({
            "command": {
                "command_id": ID_1,
                "state": "refused",
                "code": "unknown_symbol",
                "message": "symbol BAD is not configured"
            }
        })
    );

    let (status, list) = http(
        addr,
        "GET",
        &format!("{SIM1_BASE}/orders"),
        "dev-alice",
        None,
    );
    assert_eq!(status, 200);
    assert_eq!(list["orders"], json!([]));
}

#[test]
fn read_in_progress_without_order_returns_command_object_and_lists_nothing() {
    let (_dir, _listener, gw, mut conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;

    let reader = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
    });

    let q = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    conn.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::InProgress,
        code: None,
        message: None,
    });

    let (status, body) = reader.join().unwrap();
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        body,
        json!({
            "command": {
                "command_id": ID_1,
                "state": "in_progress"
            }
        })
    );

    let (status, list) = http(
        addr,
        "GET",
        &format!("{SIM1_BASE}/orders"),
        "dev-alice",
        None,
    );
    assert_eq!(status, 200);
    assert_eq!(list["orders"], json!([]));
}

#[test]
fn read_not_received_carries_started_at_when_reported() {
    let (_dir, _listener, gw, mut conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;

    let reader = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
    });

    let q = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    conn.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::NotReceived,
        code: None,
        message: None,
    });

    let (status, body) = reader.join().unwrap();
    assert_eq!(status, 404, "{body}");
    assert_eq!(body["error"]["code"], "not_received");
    assert_eq!(body["error"]["started_at"], STARTED_AT);
    assert!(body["error"]["message"].is_string());

    let (status, list) = http(
        addr,
        "GET",
        &format!("{SIM1_BASE}/orders"),
        "dev-alice",
        None,
    );
    assert_eq!(status, 200);
    assert_eq!(list["orders"], json!([]));
}

#[test]
fn read_not_received_omits_started_at_when_engine_did_not_report_it() {
    let (_dir, _listener, gw, mut conn) = start_gateway(None);
    let addr = gw.addr;

    let reader = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
    });

    let q = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    conn.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::NotReceived,
        code: None,
        message: None,
    });

    let (status, body) = reader.join().unwrap();
    assert_eq!(status, 404, "{body}");
    assert_eq!(body["error"]["code"], "not_received");
    assert!(
        body["error"].get("started_at").is_none(),
        "started_at must be absent: {body}"
    );
}

#[test]
fn read_answer_naming_another_account_returns_not_found_and_leaks_nothing() {
    const MARKER: &str = "TICKBREW_WRONG_ACCOUNT_LOG_CHILD";
    if std::env::var_os(MARKER).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "read_answer_naming_another_account_returns_not_found_and_leaks_nothing",
                "--nocapture",
            ])
            .env(MARKER, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "child failed:\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            !stderr.contains("SIM-002"),
            "stderr leaked other account: {stderr}"
        );
        return;
    }

    let (_dir, _listener, gw, mut conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;

    let reader = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
    });

    let q = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    assert_eq!(q["account"], "SIM-001");
    conn.send(&snapshot_msg(
        "SIM-002",
        ID_1,
        "O-other",
        OrderType::Market,
        None,
        OrderStatus::Filled,
        "2",
        Some("100.25"),
        100,
    ));
    conn.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-002".into(),
        state: CommandState::Done,
        code: None,
        message: None,
    });

    let (status, body) = reader.join().unwrap();
    assert_eq!(status, 404, "{body}");
    assert_eq!(body["error"]["code"], "not_found");
    assert!(body["error"].get("started_at").is_none());
    let text = body.to_string();
    assert!(!text.contains("SIM-002"), "leaked other account: {text}");

    // Nothing was listed on SIM-001 or SIM-002.
    let (s1, l1) = http(
        addr,
        "GET",
        &format!("{SIM1_BASE}/orders"),
        "dev-alice",
        None,
    );
    let (s2, l2) = http(addr, "GET", &format!("{SIM2_BASE}/orders"), "dev-bob", None);
    assert_eq!((s1, l1["orders"].clone()), (200, json!([])));
    assert_eq!((s2, l2["orders"].clone()), (200, json!([])));
}

#[test]
fn read_non_command_id_is_not_found_without_asking_while_dot_m_is_asked() {
    let (_dir, _listener, gw, mut conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;

    for bad in ["not-a-uuid", "12345", &format!("{ID_1}.x")] {
        let (status, body) = http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{bad}"),
            "dev-alice",
            None,
        );
        assert_eq!(status, 404, "{bad}: {body}");
        assert_eq!(body["error"]["code"], "not_found", "{bad}: {body}");
    }
    conn.assert_no_cmd(Duration::from_millis(80));

    // `<uuid>.m` IS a valid order command id and IS queried.
    let market_id = format!("{ID_1}.m");
    let market_id_clone = market_id.clone();
    let reader = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{market_id_clone}"),
            "dev-alice",
            None,
        )
    });
    let q = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    assert_eq!(q["command_id"], market_id);
    conn.send(&snapshot_msg(
        "SIM-001",
        &market_id,
        "O-mkt",
        OrderType::Market,
        None,
        OrderStatus::Filled,
        "2",
        Some("100.25"),
        100,
    ));
    conn.send(&EngineMessage::CommandStatus {
        command_id: market_id.clone(),
        account: "SIM-001".into(),
        state: CommandState::Done,
        code: None,
        message: None,
    });
    let (status, body) = reader.join().unwrap();
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["order"]["command_id"], market_id);
    assert_eq!(body["order"]["state"], "filled");
}

#[test]
fn read_cancel_id_returns_not_found() {
    let (_dir, _listener, gw, mut conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;

    let reader = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
    });

    let q = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    conn.send(&EngineMessage::Error {
        command_id: Some(ID_1.into()),
        code: ErrorCode::InvalidState,
        message: "query_command applies only to submit_order, close_position and keep_side".into(),
    });

    let (status, body) = reader.join().unwrap();
    assert_eq!(status, 404, "{body}");
    assert_eq!(body["error"]["code"], "not_found");
    assert!(body["error"].get("started_at").is_none());
}

#[test]
fn read_with_link_down_returns_503() {
    let (_dir, _listener, gw, conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;
    conn.close();
    // Wait briefly for the Gateway to observe EOF and mark the link lost.
    std::thread::sleep(Duration::from_millis(100));

    let (status, body) = http(
        addr,
        "GET",
        &format!("{SIM1_BASE}/orders/{ID_1}"),
        "dev-alice",
        None,
    );
    assert_eq!(status, 503, "{body}");
    assert_eq!(body["error"]["code"], "engine_unavailable");
}

#[test]
fn read_without_engine_answer_times_out_with_503() {
    let (_dir, _listener, gw, conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;

    let started = Instant::now();
    let reader = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
    });

    let q = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    let (status, body) = reader.join().unwrap();
    let elapsed = started.elapsed();
    assert_eq!(status, 503, "{body}");
    assert_eq!(body["error"]["code"], "engine_unavailable");
    assert!(
        elapsed >= Duration::from_millis(2500) && elapsed < Duration::from_secs(6),
        "expected ~3s timeout, got {elapsed:?}"
    );
}

#[test]
fn two_readers_at_once_share_one_query() {
    let (_dir, _listener, gw, mut conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;

    let r1 = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
    });
    let r2 = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
    });

    let q = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    assert_eq!(q["command_id"], ID_1);
    // Wait long enough for the second HTTP request to reach the Gateway and coalesce.
    conn.assert_no_cmd(Duration::from_millis(150));

    conn.send(&snapshot_msg(
        "SIM-001",
        ID_1,
        "O-shared",
        OrderType::Market,
        None,
        OrderStatus::Filled,
        "2",
        Some("100.25"),
        100,
    ));
    conn.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::Done,
        code: None,
        message: None,
    });

    let (s1, b1) = r1.join().unwrap();
    let (s2, b2) = r2.join().unwrap();
    assert_eq!(s1, 200, "{b1}");
    assert_eq!(s2, 200, "{b2}");
    assert_eq!(b1["order"]["command_id"], ID_1);
    assert_eq!(b2["order"]["command_id"], ID_1);
    assert_eq!(b1["order"]["state"], "filled");
    assert_eq!(b2["order"]["state"], "filled");
}

#[test]
fn reader_that_leaves_still_applies_late_answer_in_order() {
    let (_dir, _listener, gw, mut conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;

    // Send a raw HTTP request and close the TCP socket as soon as the query reaches the engine.
    let mut stream = TcpStream::connect(addr).unwrap();
    let req = format!(
        "GET {SIM1_BASE}/orders/{ID_1} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\
         Authorization: Bearer dev-alice\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).unwrap();
    stream.flush().unwrap();

    let q = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    assert_eq!(q["command_id"], ID_1);
    drop(stream);
    std::thread::sleep(Duration::from_millis(80));

    // Late answer arrives after the reader left: it still ends in order and enters OrderBook.
    conn.send(&snapshot_msg(
        "SIM-001",
        ID_1,
        "O-late",
        OrderType::Market,
        None,
        OrderStatus::Filled,
        "2",
        Some("100.25"),
        100,
    ));
    conn.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::Done,
        code: None,
        message: None,
    });

    // Wait until it is listed, then confirm read succeeds without a second query.
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let (status, list) = http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders"),
            "dev-alice",
            None,
        );
        assert_eq!(status, 200);
        if list["orders"].as_array().unwrap().len() == 1 {
            assert_eq!(list["orders"][0]["command_id"], ID_1);
            assert_eq!(list["orders"][0]["state"], "filled");
            break;
        }
        assert!(
            Instant::now() < deadline,
            "late answer never applied: {list}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    conn.assert_no_cmd(Duration::from_millis(80));
}

#[test]
fn in_flight_read_queries_are_bounded_and_overflow_returns_503() {
    let (_dir, _listener, gw, mut conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;

    // Open MAX_READ_QUERIES (64) concurrent reads with distinct UUIDs; hold every answer.
    let mut readers = Vec::new();
    let mut sent_ids = Vec::new();
    for i in 1..=64usize {
        let id = uuid_n(i);
        let id_clone = id.clone();
        readers.push(std::thread::spawn(move || {
            http(
                addr,
                "GET",
                &format!("{SIM1_BASE}/orders/{id_clone}"),
                "dev-alice",
                None,
            )
        }));
        let q = conn.recv_cmd(Duration::from_secs(2));
        assert_eq!(q["type"], "query_command");
        sent_ids.push(q["command_id"].as_str().unwrap().to_owned());
    }

    // The 65th distinct query hits the bound and immediately returns 503 without sending.
    let overflow_id = uuid_n(65);
    let started = Instant::now();
    let (status, body) = http(
        addr,
        "GET",
        &format!("{SIM1_BASE}/orders/{overflow_id}"),
        "dev-alice",
        None,
    );
    assert_eq!(status, 503, "{body}");
    assert_eq!(body["error"]["code"], "engine_unavailable");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "bound rejection must be immediate, took {:?}",
        started.elapsed()
    );
    conn.assert_no_cmd(Duration::from_millis(80));

    // Answering all 64 frees every slot; held readers may have returned 404 or timed out with 503.
    for id in &sent_ids {
        conn.send(&EngineMessage::CommandStatus {
            command_id: id.clone(),
            account: "SIM-001".into(),
            state: CommandState::NotReceived,
            code: None,
            message: None,
        });
    }
    for r in readers {
        let (s, b) = r.join().unwrap();
        match s {
            404 => assert_eq!(b["error"]["code"], "not_received", "{b}"),
            503 => assert_eq!(b["error"]["code"], "engine_unavailable", "{b}"),
            other => panic!("unexpected status {other} for held reader: {b}"),
        }
    }

    let overflow_clone = overflow_id.clone();
    let after = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{overflow_clone}"),
            "dev-alice",
            None,
        )
    });
    let q = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    assert_eq!(q["command_id"], overflow_id);
    conn.send(&EngineMessage::CommandStatus {
        command_id: overflow_id,
        account: "SIM-001".into(),
        state: CommandState::NotReceived,
        code: None,
        message: None,
    });
    let (s, b) = after.join().unwrap();
    assert_eq!(s, 404, "{b}");
    assert_eq!(b["error"]["code"], "not_received");
}

#[test]
fn live_event_between_question_and_answer_wins_over_older_snapshot() {
    let (_dir, _listener, gw, mut conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;

    // Case 1: live fill arrives BEFORE the snapshot (between question and answer).
    let r1 = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{ID_4}"),
            "dev-alice",
            None,
        )
    });
    let q1 = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q1["type"], "query_command");
    assert_eq!(q1["command_id"], ID_4);

    conn.send(&order_event_msg(
        "SIM-001",
        ID_4,
        None,
        "O-race1",
        OrderEventKind::Filled,
        OrderStatus::Filled,
        Some("2"),
        200,
    ));
    conn.send(&snapshot_msg(
        "SIM-001",
        ID_4,
        "O-race1",
        OrderType::Limit,
        Some("99.50"),
        OrderStatus::Accepted,
        "0",
        None,
        100,
    ));
    conn.send(&EngineMessage::CommandStatus {
        command_id: ID_4.into(),
        account: "SIM-001".into(),
        state: CommandState::InProgress,
        code: None,
        message: None,
    });
    let (s1, b1) = r1.join().unwrap();
    assert_eq!(s1, 200, "{b1}");
    assert_eq!(b1["order"]["state"], "filled", "live fill must win: {b1}");
    assert_eq!(b1["order"]["filled_quantity"], "2");

    // Case 2: live fill arrives BETWEEN OrderSnapshot and CommandStatus.
    let r2 = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{ID_5}"),
            "dev-alice",
            None,
        )
    });
    let q2 = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q2["type"], "query_command");
    assert_eq!(q2["command_id"], ID_5);

    conn.send(&snapshot_msg(
        "SIM-001",
        ID_5,
        "O-race2",
        OrderType::Limit,
        Some("99.50"),
        OrderStatus::Accepted,
        "0",
        None,
        100,
    ));
    conn.send(&order_event_msg(
        "SIM-001",
        ID_5,
        None,
        "O-race2",
        OrderEventKind::Filled,
        OrderStatus::Filled,
        Some("2"),
        200,
    ));
    conn.send(&EngineMessage::CommandStatus {
        command_id: ID_5.into(),
        account: "SIM-001".into(),
        state: CommandState::InProgress,
        code: None,
        message: None,
    });
    let (s2, b2) = r2.join().unwrap();
    assert_eq!(s2, 200, "{b2}");
    assert_eq!(b2["order"]["state"], "filled", "live fill must win: {b2}");
    assert_eq!(b2["order"]["filled_quantity"], "2");
}

#[test]
fn unauthorized_user_gets_403_and_watch_or_exec_get_404_without_asking() {
    let (_dir, _listener, gw, conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;

    // bob has no read right on SIM-001: 403 forbidden, nothing sent.
    let (status, body) = http(
        addr,
        "GET",
        &format!("{SIM1_BASE}/orders/{ID_1}"),
        "dev-bob",
        None,
    );
    assert_eq!(status, 403, "{body}");
    assert_eq!(body["error"]["code"], "forbidden");

    // watch and exec of an unknown order stay 404 not_found without asking.
    let ws_status = ws_handshake_status(addr, &format!("{SIM1_BASE}/orders/{ID_1}"), "dev-alice");
    assert_eq!(ws_status, 404);

    let cancel = json!({"op": "cancel", "command_id": ID_2}).to_string();
    let (status, body) = http(
        addr,
        "POST",
        &format!("{SIM1_BASE}/orders/{ID_1}"),
        "dev-alice",
        Some(&cancel),
    );
    assert_eq!(status, 404, "{body}");
    assert_eq!(body["error"]["code"], "not_found");

    conn.assert_no_cmd(Duration::from_millis(80));
}

#[test]
fn read_other_account_order_and_cancel_match_unknown_id_and_leave_owner_untouched() {
    let (_dir, _listener, gw, mut conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;

    // Alice submits a live order ID_1 on SIM-001 and gets it accepted.
    let submit = json!({
        "op": "submit",
        "command_id": ID_1,
        "instrument": "cfd/SYN",
        "side": "buy",
        "order_type": "limit",
        "quantity": "2",
        "price": "99.50",
    })
    .to_string();
    let (s, b) = http(
        addr,
        "POST",
        &format!("{SIM1_BASE}/orders"),
        "dev-alice",
        Some(&submit),
    );
    assert_eq!(s, 202, "{b}");
    let cmd = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(cmd["type"], "submit_order");
    conn.send(&EngineMessage::CommandReceived {
        command_id: ID_1.into(),
        client_order_id: "O-live-1".into(),
        duplicate: false,
    });
    conn.send(&order_event_msg(
        "SIM-001",
        ID_1,
        None,
        "O-live-1",
        OrderEventKind::Accepted,
        OrderStatus::Accepted,
        Some("0"),
        20,
    ));

    // Alice sends a cancel ID_2 for her live order; engine accepts receipt.
    let cancel = json!({"op": "cancel", "command_id": ID_2}).to_string();
    let (s, b) = http(
        addr,
        "POST",
        &format!("{SIM1_BASE}/orders/{ID_1}"),
        "dev-alice",
        Some(&cancel),
    );
    assert_eq!(s, 202, "{b}");
    let cmd = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(cmd["type"], "cancel_order");
    conn.send(&EngineMessage::CommandReceived {
        command_id: ID_2.into(),
        client_order_id: String::new(),
        duplicate: false,
    });

    // Wait until Alice's order is working with the cancel recorded, then attach watchers.
    let order_ws = WsClient::connect(addr, &format!("{SIM1_BASE}/orders/{ID_1}"), "dev-alice");
    let snap = order_ws.recv(Duration::from_secs(2));
    assert_eq!(snap["type"], "snapshot");
    let owner_before = snap["order"].clone();
    assert_eq!(owner_before["state"], "accepted");

    let list_ws = WsClient::connect(addr, &format!("{SIM1_BASE}/orders"), "dev-alice");
    let _ = list_ws.recv(Duration::from_secs(2));

    // Helper: Bob reads an id on SIM-002; stub answers not_received.
    let bob_read = |conn: &mut FakeConn, id: &'static str, check_owner: bool| -> (u16, String) {
        let r = std::thread::spawn(move || {
            http_raw(
                addr,
                "GET",
                &format!("{SIM2_BASE}/orders/{id}"),
                "dev-bob",
                None,
            )
        });
        let q = conn.recv_cmd(Duration::from_secs(2));
        assert_eq!(q["type"], "query_command");
        assert_eq!(q["command_id"], id);
        assert_eq!(q["account"], "SIM-002");
        if check_owner {
            // While Bob's read query is in flight, Alice's read of her own order still succeeds immediately.
            let (os, ob) = http(
                addr,
                "GET",
                &format!("{SIM1_BASE}/orders/{ID_1}"),
                "dev-alice",
                None,
            );
            assert_eq!(os, 200, "{ob}");
            assert_eq!(ob["order"], owner_before);
        }
        conn.send(&EngineMessage::CommandStatus {
            command_id: id.into(),
            account: "SIM-002".into(),
            state: CommandState::NotReceived,
            code: None,
            message: None,
        });
        r.join().unwrap()
    };

    let (s_order, raw_order) = bob_read(&mut conn, ID_1, true);
    let (s_cancel, raw_cancel) = bob_read(&mut conn, ID_2, false);
    let (s_unknown, raw_unknown) = bob_read(&mut conn, ID_3, false);

    assert_eq!(s_order, 404, "{raw_order}");
    assert_eq!(s_cancel, 404, "{raw_cancel}");
    assert_eq!(s_unknown, 404, "{raw_unknown}");
    assert_eq!(
        raw_order.replace(ID_1, "<ID>"),
        raw_unknown.replace(ID_3, "<ID>"),
        "other account's order must match unknown id byte for byte"
    );
    assert_eq!(
        raw_cancel.replace(ID_2, "<ID>"),
        raw_unknown.replace(ID_3, "<ID>"),
        "other account's cancel must match unknown id byte for byte"
    );
    let parsed_unknown: Value = serde_json::from_str(raw_unknown.trim()).unwrap();
    assert_eq!(parsed_unknown["error"]["code"], "not_received");
    assert_eq!(parsed_unknown["error"]["started_at"], STARTED_AT);

    // Owner's order and watchers were never touched.
    order_ws.assert_none(Duration::from_millis(80), "owner order watcher");
    list_ws.assert_none(Duration::from_millis(80), "owner list watcher");
    let (os, ob) = http(
        addr,
        "GET",
        &format!("{SIM1_BASE}/orders/{ID_1}"),
        "dev-alice",
        None,
    );
    assert_eq!(os, 200, "{ob}");
    assert_eq!(ob["order"], owner_before);

    // Owner's own cancel id is known by this server as a non-order command of this account:
    // 404 not_found without asking the engine, leaving order untouched.
    let (cs, cb) = http(
        addr,
        "GET",
        &format!("{SIM1_BASE}/orders/{ID_2}"),
        "dev-alice",
        None,
    );
    assert_eq!(cs, 404, "{cb}");
    assert_eq!(cb["error"]["code"], "not_found");
    assert!(cb["error"].get("started_at").is_none());
    conn.assert_no_cmd(Duration::from_millis(80));

    order_ws.assert_none(
        Duration::from_millis(80),
        "owner order watcher after own cancel read",
    );
    let (os2, ob2) = http(
        addr,
        "GET",
        &format!("{SIM1_BASE}/orders/{ID_1}"),
        "dev-alice",
        None,
    );
    assert_eq!(os2, 200, "{ob2}");
    assert_eq!(ob2["order"], owner_before);
}

#[test]
fn read_netting_plan_first_leg_filled_second_working_then_live_fill() {
    let (_dir, _listener, gw, mut conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;

    let reader = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
    });
    let q = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    assert_eq!(q["command_id"], ID_1);

    // Exact protocol-v1 § query_command sequence: netting_plan, snapshots, command_status.
    conn.send(&EngineMessage::NettingPlan {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        virtual_id: "virtual-SYN".into(),
        origin: "submit".into(),
        side: Some(Side::Sell),
        quantity: "3".into(),
        legs: vec![
            NettingLeg {
                client_order_id: "L-1".into(),
                kind: NettingLegKind::Close,
                side: Side::Sell,
                position_id: Some("P-1".into()),
                quantity: "2".into(),
                after_closes: false,
            },
            NettingLeg {
                client_order_id: "L-2".into(),
                kind: NettingLegKind::Entry,
                side: Side::Sell,
                position_id: None,
                quantity: "1".into(),
                after_closes: true,
            },
        ],
        cut: None,
        last: true,
        ts_event: 100,
    });
    conn.send(&EngineMessage::OrderSnapshot {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        client_order_id: "L-1".into(),
        venue_order_id: Some("V-L1".into()),
        side: Side::Sell,
        order_type: OrderType::Market,
        quantity: "2".into(),
        price: None,
        trigger_price: None,
        status: OrderStatus::Filled,
        filled_qty: "2".into(),
        avg_px: Some("100.00".into()),
        custody: Custody::Venue,
        stop_in_market: None,
        reduce_only: true,
        closes_position: Some("P-1".into()),
        reason: None,
        ts_event: 101,
        ts_init: 101,
    });
    conn.send(&EngineMessage::OrderSnapshot {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        client_order_id: "L-2".into(),
        venue_order_id: Some("V-L2".into()),
        side: Side::Sell,
        order_type: OrderType::Market,
        quantity: "1".into(),
        price: None,
        trigger_price: None,
        status: OrderStatus::Accepted,
        filled_qty: "0".into(),
        avg_px: None,
        custody: Custody::Venue,
        stop_in_market: None,
        reduce_only: false,
        closes_position: None,
        reason: None,
        ts_event: 102,
        ts_init: 102,
    });
    conn.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::InProgress,
        code: None,
        message: None,
    });

    let (status, body) = reader.join().unwrap();
    assert_eq!(status, 200, "{body}");
    let order = &body["order"];
    assert_eq!(
        order["state"], "working",
        "must not be filled before leg 2 ends: {body}"
    );
    assert_eq!(order["quantity"], "3", "{body}");
    assert_eq!(order["filled_quantity"], "2", "{body}");
    assert!(
        !order["netting"]["plan"].is_null(),
        "plan must be present: {body}"
    );
    assert!(
        order["history"]
            .as_array()
            .unwrap()
            .iter()
            .all(|h| h["state"] != "filled"),
        "history must never have had a premature filled entry: {body}"
    );
    let legs = order["netting"]["legs"].as_array().unwrap();
    assert_eq!(legs.len(), 2, "{body}");
    assert_eq!(legs[0]["client_order_id"], "L-1");
    assert_eq!(legs[0]["status"], "filled");
    assert_eq!(legs[1]["client_order_id"], "L-2");
    assert_eq!(legs[1]["status"], "accepted");

    // Listed once.
    let (ls, list) = http(
        addr,
        "GET",
        &format!("{SIM1_BASE}/orders"),
        "dev-alice",
        None,
    );
    assert_eq!(ls, 200);
    assert_eq!(list["orders"].as_array().unwrap().len(), 1, "{list}");

    // Followed by live fill of L-2: transitions to filled and stays listed once.
    let ws = WsClient::connect(addr, &format!("{SIM1_BASE}/orders/{ID_1}"), "dev-alice");
    let _ = ws.recv(Duration::from_secs(2));
    conn.send(&EngineMessage::OrderEvent {
        event: OrderEventKind::Filled,
        status: OrderStatus::Filled,
        command_id: ID_1.into(),
        cause_command_id: None,
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        client_order_id: "L-2".into(),
        venue_order_id: Some("V-L2".into()),
        last_px: Some("100.10".into()),
        last_qty: Some("1".into()),
        trade_id: Some("T-L2".into()),
        position_id: None,
        filled_qty: Some("1".into()),
        leaves_qty: Some("0".into()),
        avg_px: Some("100.10".into()),
        quantity: None,
        price: None,
        trigger_price: None,
        reason: None,
        custody: Custody::Venue,
        closes_position: None,
        ts_event: 110,
        ts_init: 110,
    });
    let up = ws.recv_until(Duration::from_secs(2), "filled", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "filled"
    });
    assert_eq!(up["order"]["quantity"], "3", "{up}");
    assert_eq!(up["order"]["filled_quantity"], "3", "{up}");
    assert_eq!(up["order"]["netting"]["legs"][1]["status"], "filled");

    let (ls2, list2) = http(
        addr,
        "GET",
        &format!("{SIM1_BASE}/orders"),
        "dev-alice",
        None,
    );
    assert_eq!(ls2, 200);
    assert_eq!(list2["orders"].as_array().unwrap().len(), 1, "{list2}");
}

#[test]
fn read_netting_without_plan_two_legs_and_one_leg_stopped() {
    let (_dir, _listener, gw, mut conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;

    // (1) No plan, two legs: first filled, second working.
    let r1 = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
    });
    let q1 = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q1["command_id"], ID_1);
    conn.send(&EngineMessage::OrderSnapshot {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        client_order_id: "NP-1".into(),
        venue_order_id: Some("V-NP1".into()),
        side: Side::Sell,
        order_type: OrderType::Market,
        quantity: "2".into(),
        price: None,
        trigger_price: None,
        status: OrderStatus::Filled,
        filled_qty: "2".into(),
        avg_px: Some("100.00".into()),
        custody: Custody::Venue,
        stop_in_market: None,
        reduce_only: true,
        closes_position: Some("P-1".into()),
        reason: None,
        ts_event: 201,
        ts_init: 201,
    });
    conn.send(&EngineMessage::OrderSnapshot {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        client_order_id: "NP-2".into(),
        venue_order_id: Some("V-NP2".into()),
        side: Side::Sell,
        order_type: OrderType::Market,
        quantity: "1".into(),
        price: None,
        trigger_price: None,
        status: OrderStatus::Accepted,
        filled_qty: "0".into(),
        avg_px: None,
        custody: Custody::Venue,
        stop_in_market: None,
        reduce_only: false,
        closes_position: None,
        reason: None,
        ts_event: 202,
        ts_init: 202,
    });
    conn.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::InProgress,
        code: None,
        message: None,
    });

    let (s1, b1) = r1.join().unwrap();
    assert_eq!(s1, 200, "{b1}");
    assert_eq!(b1["order"]["state"], "working", "{b1}");
    assert_eq!(b1["order"]["quantity"], "3", "{b1}");
    assert_eq!(b1["order"]["filled_quantity"], "2", "{b1}");
    assert!(
        b1["order"]["history"]
            .as_array()
            .unwrap()
            .iter()
            .all(|h| h["state"] != "filled"),
        "two-leg no-plan history must not have premature filled: {b1}"
    );
    assert!(b1["order"]["netting"]["plan"].is_null(), "{b1}");
    let legs1 = b1["order"]["netting"]["legs"].as_array().unwrap();
    assert_eq!(legs1.len(), 2, "{b1}");
    assert_eq!(legs1[0]["client_order_id"], "NP-1");
    assert_eq!(legs1[0]["status"], "filled");
    assert_eq!(legs1[1]["client_order_id"], "NP-2");
    assert_eq!(legs1[1]["status"], "accepted");

    // (2) No plan, one filled leg with netting_status stopped -> incomplete.
    let stop_reason = "engine restarted before every leg was sent";
    let r2 = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{ID_2}"),
            "dev-alice",
            None,
        )
    });
    let q2 = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q2["command_id"], ID_2);
    conn.send(&EngineMessage::OrderSnapshot {
        command_id: ID_2.into(),
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        client_order_id: "NS-1".into(),
        venue_order_id: Some("V-NS1".into()),
        side: Side::Sell,
        order_type: OrderType::Market,
        quantity: "2".into(),
        price: None,
        trigger_price: None,
        status: OrderStatus::Filled,
        filled_qty: "2".into(),
        avg_px: Some("100.00".into()),
        custody: Custody::Venue,
        stop_in_market: None,
        reduce_only: true,
        closes_position: Some("P-2".into()),
        reason: None,
        ts_event: 301,
        ts_init: 301,
    });
    conn.send(&EngineMessage::NettingStatus {
        command_id: ID_2.into(),
        account: "SIM-001".into(),
        legs: Vec::new(),
        stopped: Some(stop_reason.into()),
        ts_event: 302,
    });
    conn.send(&EngineMessage::CommandStatus {
        command_id: ID_2.into(),
        account: "SIM-001".into(),
        state: CommandState::Done,
        code: None,
        message: None,
    });

    let (s2, b2) = r2.join().unwrap();
    assert_eq!(s2, 200, "{b2}");
    assert_eq!(b2["order"]["state"], "incomplete", "{b2}");
    assert_eq!(b2["order"]["quantity"], "2", "{b2}");
    assert_eq!(b2["order"]["filled_quantity"], "2", "{b2}");
    assert!(
        b2["order"]["history"]
            .as_array()
            .unwrap()
            .iter()
            .all(|h| h["state"] != "filled"),
        "stopped no-plan history must not have premature filled: {b2}"
    );
    assert!(b2["order"]["netting"]["plan"].is_null(), "{b2}");
    assert_eq!(b2["order"]["netting"]["stopped"], stop_reason, "{b2}");
    let legs2 = b2["order"]["netting"]["legs"].as_array().unwrap();
    assert_eq!(legs2.len(), 1, "{b2}");
    assert_eq!(legs2[0]["client_order_id"], "NS-1");
    assert_eq!(legs2[0]["status"], "filled");

    // Each order is listed once.
    let (ls, list) = http(
        addr,
        "GET",
        &format!("{SIM1_BASE}/orders"),
        "dev-alice",
        None,
    );
    assert_eq!(ls, 200);
    let arr = list["orders"].as_array().unwrap();
    assert_eq!(arr.len(), 2, "{list}");
    assert_eq!(arr.iter().filter(|o| o["command_id"] == ID_1).count(), 1);
    assert_eq!(arr.iter().filter(|o| o["command_id"] == ID_2).count(), 1);
}

#[test]
fn read_stop_conversion_and_market_snapshot_links_both_and_lists_each_once() {
    let (_dir, _listener, gw, mut conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;
    let market_id = format!("{ID_1}.m");

    let reader = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
    });
    let q = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    assert_eq!(q["command_id"], ID_1);

    // Exact protocol-v1 § query_command sequence: conversion lines, then order_snapshots, then command_status.
    conn.send(&EngineMessage::Conversion {
        stage: ConversionStage::Started,
        account: "SIM-001".into(),
        order_command_id: ID_1.into(),
        cause_command_id: ID_1.into(),
        market_command_id: market_id.clone(),
        route: ConversionRoute::CancelFirst,
        quantity: None,
        reduce_only: None,
        reason: None,
    });
    conn.send(&EngineMessage::Conversion {
        stage: ConversionStage::MarketSubmitted,
        account: "SIM-001".into(),
        order_command_id: ID_1.into(),
        cause_command_id: ID_1.into(),
        market_command_id: market_id.clone(),
        route: ConversionRoute::CancelFirst,
        quantity: Some("4".into()),
        reduce_only: Some(false),
        reason: None,
    });
    conn.send(&EngineMessage::OrderSnapshot {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        client_order_id: "O-stop-1".into(),
        venue_order_id: Some("V-stop-1".into()),
        side: Side::Buy,
        order_type: OrderType::Stop,
        quantity: "4".into(),
        price: None,
        trigger_price: Some("100.50".into()),
        status: OrderStatus::Canceled,
        filled_qty: "0".into(),
        avg_px: None,
        custody: Custody::Venue,
        stop_in_market: Some(StopInMarket::Market),
        reduce_only: false,
        closes_position: None,
        reason: None,
        ts_event: 401,
        ts_init: 401,
    });
    conn.send(&EngineMessage::OrderSnapshot {
        command_id: market_id.clone(),
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        client_order_id: "O-mkt-1".into(),
        venue_order_id: Some("V-mkt-1".into()),
        side: Side::Buy,
        order_type: OrderType::Market,
        quantity: "4".into(),
        price: None,
        trigger_price: None,
        status: OrderStatus::Filled,
        filled_qty: "4".into(),
        avg_px: Some("100.75".into()),
        custody: Custody::Venue,
        stop_in_market: Some(StopInMarket::Market),
        reduce_only: false,
        closes_position: None,
        reason: None,
        ts_event: 402,
        ts_init: 402,
    });
    conn.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::Done,
        code: None,
        message: None,
    });

    let (s_stop, b_stop) = reader.join().unwrap();
    assert_eq!(s_stop, 200, "{b_stop}");
    assert_eq!(b_stop["order"]["state"], "canceled", "{b_stop}");
    assert_eq!(b_stop["order"]["quantity"], "4", "{b_stop}");
    assert_eq!(b_stop["order"]["converted_to"], market_id, "{b_stop}");

    // Reading `.m` serves from the book without another query.
    let (s_mkt, b_mkt) = http(
        addr,
        "GET",
        &format!("{SIM1_BASE}/orders/{market_id}"),
        "dev-alice",
        None,
    );
    assert_eq!(s_mkt, 200, "{b_mkt}");
    assert_eq!(b_mkt["order"]["state"], "filled", "{b_mkt}");
    assert_eq!(b_mkt["order"]["quantity"], "4", "{b_mkt}");
    assert_eq!(b_mkt["order"]["filled_quantity"], "4", "{b_mkt}");
    assert_eq!(b_mkt["order"]["converted_from"], ID_1, "{b_mkt}");
    conn.assert_no_cmd(Duration::from_millis(80));

    // Both orders are listed once.
    let (ls, list) = http(
        addr,
        "GET",
        &format!("{SIM1_BASE}/orders"),
        "dev-alice",
        None,
    );
    assert_eq!(ls, 200);
    let arr = list["orders"].as_array().unwrap();
    assert_eq!(arr.len(), 2, "{list}");
    assert_eq!(arr.iter().filter(|o| o["command_id"] == ID_1).count(), 1);
    assert_eq!(
        arr.iter().filter(|o| o["command_id"] == market_id).count(),
        1
    );
}

#[test]
fn read_same_id_by_two_accounts_at_once_defers_second_until_first_answers() {
    let (_dir, _listener, gw, mut conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;

    // Case 1: Alice asks ID_1 first, Bob asks ID_1 on SIM-002 while Alice's query is in flight.
    let r_alice = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
    });
    let q1 = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q1["type"], "query_command");
    assert_eq!(q1["command_id"], ID_1);
    assert_eq!(q1["account"], "SIM-001");

    let r_bob = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM2_BASE}/orders/{ID_1}"),
            "dev-bob",
            None,
        )
    });
    // Bob's query must be deferred until SIM-001's query finishes.
    conn.assert_no_cmd(Duration::from_millis(80));

    conn.send(&snapshot_msg(
        "SIM-001",
        ID_1,
        "O-defer-1",
        OrderType::Market,
        None,
        OrderStatus::Filled,
        "2",
        Some("100.25"),
        100,
    ));
    conn.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::Done,
        code: None,
        message: None,
    });

    let (sa, ba) = r_alice.join().unwrap();
    assert_eq!(sa, 200, "{ba}");
    assert_eq!(ba["order"]["state"], "filled");

    // Deferred SIM-002 query now goes out.
    let q2 = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q2["type"], "query_command");
    assert_eq!(q2["command_id"], ID_1);
    assert_eq!(q2["account"], "SIM-002");
    conn.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-002".into(),
        state: CommandState::NotReceived,
        code: None,
        message: None,
    });
    let (sb, bb) = r_bob.join().unwrap();
    assert_eq!(sb, 404, "{bb}");
    assert_eq!(bb["error"]["code"], "not_received");
    assert_eq!(bb["error"]["started_at"], STARTED_AT);

    // Case 2: Bob asks ID_2 first, Alice asks ID_2 on SIM-001 while Bob's query is in flight.
    let r_bob2 = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM2_BASE}/orders/{ID_2}"),
            "dev-bob",
            None,
        )
    });
    let q3 = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q3["command_id"], ID_2);
    assert_eq!(q3["account"], "SIM-002");

    let r_alice2 = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{ID_2}"),
            "dev-alice",
            None,
        )
    });
    conn.assert_no_cmd(Duration::from_millis(80));

    conn.send(&EngineMessage::CommandStatus {
        command_id: ID_2.into(),
        account: "SIM-002".into(),
        state: CommandState::NotReceived,
        code: None,
        message: None,
    });
    let (sb2, bb2) = r_bob2.join().unwrap();
    assert_eq!(sb2, 404, "{bb2}");
    assert_eq!(bb2["error"]["code"], "not_received");

    let q4 = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q4["command_id"], ID_2);
    assert_eq!(q4["account"], "SIM-001");
    conn.send(&snapshot_msg(
        "SIM-001",
        ID_2,
        "O-defer-2",
        OrderType::Market,
        None,
        OrderStatus::Filled,
        "2",
        Some("100.25"),
        100,
    ));
    conn.send(&EngineMessage::CommandStatus {
        command_id: ID_2.into(),
        account: "SIM-001".into(),
        state: CommandState::Done,
        code: None,
        message: None,
    });
    let (sa2, ba2) = r_alice2.join().unwrap();
    assert_eq!(sa2, 200, "{ba2}");
    assert_eq!(ba2["order"]["state"], "filled");
}

#[test]
fn read_query_does_not_starve_under_continuous_quote_stream() {
    let (_dir, _listener, gw, conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;

    let writer = Arc::new(Mutex::new(conn.writer));
    let stop = Arc::new(AtomicBool::new(false));
    let quote_line = format!(
        "{}\n",
        encode_engine(&EngineMessage::Quote {
            account: Some("SIM-001".into()),
            symbol: "SYN".into(),
            bid: "100.00".into(),
            ask: "100.05".into(),
            bid_size: Some("10".into()),
            ask_size: Some("10".into()),
            ts_event: 1,
            ts_init: Some(1),
        })
        .unwrap()
    );
    let quote_batch = quote_line.repeat(32);

    let flood_writer = Arc::clone(&writer);
    let flood_stop = Arc::clone(&stop);
    let flood = std::thread::spawn(move || {
        while !flood_stop.load(Ordering::Relaxed) {
            let mut w = flood_writer.lock().unwrap();
            if w.write_all(quote_batch.as_bytes()).is_err() {
                break;
            }
            drop(w);
            std::thread::yield_now();
        }
    });

    // Give the quote stream time to saturate the socket receive buffer.
    std::thread::sleep(Duration::from_millis(50));

    let reader = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
    });

    let q = conn
        .commands
        .recv_timeout(Duration::from_secs(2))
        .expect("query_command starved under continuous quote stream");
    assert_eq!(q["type"], "query_command");
    assert_eq!(q["command_id"], ID_1);

    {
        let mut w = writer.lock().unwrap();
        let snap = encode_engine(&snapshot_msg(
            "SIM-001",
            ID_1,
            "O-quote-1",
            OrderType::Market,
            None,
            OrderStatus::Filled,
            "2",
            Some("100.25"),
            100,
        ))
        .unwrap();
        let done = encode_engine(&EngineMessage::CommandStatus {
            command_id: ID_1.into(),
            account: "SIM-001".into(),
            state: CommandState::Done,
            code: None,
            message: None,
        })
        .unwrap();
        writeln!(w, "{snap}").unwrap();
        writeln!(w, "{done}").unwrap();
        w.flush().unwrap();
    }

    let (status, body) = reader.join().unwrap();
    stop.store(true, Ordering::Relaxed);
    let _ = flood.join();

    assert_eq!(status, 200, "read starved under quotes: {body}");
    assert_eq!(body["order"]["command_id"], ID_1);
    assert_eq!(body["order"]["state"], "filled");
}

#[test]
fn read_query_does_not_steal_invalid_state_error_of_later_submit() {
    let (_dir, _listener, gw, mut conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;

    // 1. Reader asks for ID_1; stub receives query_command and holds the answer.
    let reader = std::thread::spawn(move || {
        http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
    });
    let q = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    assert_eq!(q["command_id"], ID_1);

    // 2. While the read is waiting, submit an order with the same ID_1.
    let submit = json!({
        "op": "submit",
        "command_id": ID_1,
        "instrument": "cfd/SYN",
        "side": "buy",
        "order_type": "limit",
        "quantity": "2",
        "price": "99.50",
    })
    .to_string();
    let (s, b) = http(
        addr,
        "POST",
        &format!("{SIM1_BASE}/orders"),
        "dev-alice",
        Some(&submit),
    );
    assert_eq!(s, 202, "{b}");
    let sub_cmd = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(sub_cmd["type"], "submit_order");
    assert_eq!(sub_cmd["command_id"], ID_1);

    // 3. Engine refuses the submit with error invalid_state BEFORE answering query_command.
    conn.send(&EngineMessage::Error {
        command_id: Some(ID_1.into()),
        code: ErrorCode::InvalidState,
        message: "order rejected by engine state".into(),
    });

    // The submitted order must become refused (proving the error went to the order, not the query).
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let (ls, list) = http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders"),
            "dev-alice",
            None,
        );
        assert_eq!(ls, 200);
        let arr = list["orders"].as_array().unwrap();
        if arr.len() == 1 && arr[0]["state"] == "refused" {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "submitted order never became refused: {list}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    // 4. Now the engine answers the waiting query_command.
    conn.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::Refused,
        code: Some(ErrorCode::InvalidState),
        message: Some("order rejected by engine state".into()),
    });

    let (rs, rb) = reader.join().unwrap();
    assert_ne!(rs, 404, "reader must not get not_found: {rb}");
    assert_eq!(rs, 200, "{rb}");
    assert_eq!(rb["order"]["command_id"], ID_1);
    assert_eq!(rb["order"]["state"], "refused");
}

#[test]
fn bob_read_does_not_steal_invalid_state_of_alice_non_order_commands() {
    let (_dir, _listener, gw, mut conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;

    // Announce a working external order on SIM-001 so Alice can cancel it.
    conn.send(&EngineMessage::ExternalOrder {
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        order_id: "E1".into(),
        venue_order_id: Some("V-E1".into()),
        owner: Owner::External,
        side: Side::Buy,
        order_type: "limit".into(),
        quantity: "1".into(),
        filled_qty: "0".into(),
        price: Some("99.00".into()),
        trigger_price: None,
        state: ExternalOrderState::Working,
        reduce_only: false,
        cancel: None,
        ts_event: 10,
    });
    let ext_ws = WsClient::connect(
        addr,
        &format!("{SIM1_BASE}/external_orders/E1"),
        "dev-alice",
    );
    let snap = ext_ws.recv(Duration::from_secs(2));
    assert_eq!(snap["type"], "snapshot");
    assert_eq!(snap["external_order"]["order_id"], "E1");

    // Capture Bob's response body for an unknown id to compare byte for byte.
    let unknown_reader = std::thread::spawn(move || {
        http_raw(
            addr,
            "GET",
            &format!("{SIM2_BASE}/orders/{ID_5}"),
            "dev-bob",
            None,
        )
    });
    let q = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    assert_eq!(q["command_id"], ID_5);
    assert_eq!(q["account"], "SIM-002");
    conn.send(&EngineMessage::CommandStatus {
        command_id: ID_5.into(),
        account: "SIM-002".into(),
        state: CommandState::NotReceived,
        code: None,
        message: None,
    });
    let (unknown_status, unknown_raw) = unknown_reader.join().unwrap();
    assert_eq!(unknown_status, 404, "{unknown_raw}");
    let unknown_parsed: Value = serde_json::from_str(unknown_raw.trim()).unwrap();
    assert_eq!(unknown_parsed["error"]["code"], "not_received");
    assert_eq!(unknown_parsed["error"]["started_at"], STARTED_AT);

    #[derive(Clone, Copy)]
    enum Kind {
        PanicClose,
        ExternalCancel,
        Settings,
    }

    let cases = [
        (Kind::PanicClose, ID_1, "panic close refused"),
        (Kind::ExternalCancel, ID_2, "external cancel refused"),
        (Kind::Settings, ID_3, "settings refused"),
    ];

    for (kind, id, err_msg) in cases {
        // 1. Bob's read of `id` on SIM-002 waits for an answer from the engine.
        let bob = std::thread::spawn(move || {
            http_raw(
                addr,
                "GET",
                &format!("{SIM2_BASE}/orders/{id}"),
                "dev-bob",
                None,
            )
        });
        let q = conn.recv_cmd(Duration::from_secs(2));
        assert_eq!(q["type"], "query_command");
        assert_eq!(q["command_id"], id);
        assert_eq!(q["account"], "SIM-002");

        // 2. While Bob waits, Alice issues her non-order command with the same `id` on SIM-001.
        let alice_blocking = match kind {
            Kind::PanicClose => {
                let body = json!({"op": "panic_close", "command_id": id}).to_string();
                let h = std::thread::spawn(move || {
                    http(addr, "POST", SIM1_BASE, "dev-alice", Some(&body))
                });
                let cmd = conn.recv_cmd(Duration::from_secs(2));
                assert_eq!(cmd["type"], "panic_close");
                assert_eq!(cmd["command_id"], id);
                Some(h)
            }
            Kind::ExternalCancel => {
                let body = json!({"op": "cancel", "command_id": id}).to_string();
                let (s, b) = http(
                    addr,
                    "POST",
                    &format!("{SIM1_BASE}/external_orders/E1"),
                    "dev-alice",
                    Some(&body),
                );
                assert_eq!(s, 202, "{b}");
                assert_eq!(b["external_order"]["cancel"]["state"], "pending");
                let cmd = conn.recv_cmd(Duration::from_secs(2));
                assert_eq!(cmd["type"], "cancel_external_order");
                assert_eq!(cmd["command_id"], id);
                let pending_ev = ext_ws.recv(Duration::from_secs(2));
                assert_eq!(pending_ev["type"], "external_order_update");
                assert_eq!(
                    pending_ev["external_order"]["cancel"]["state"], "pending",
                    "{pending_ev}"
                );
                None
            }
            Kind::Settings => {
                let body = json!({
                    "op": "set",
                    "command_id": id,
                    "settings": {"warnings_confirm": "off"},
                })
                .to_string();
                let h = std::thread::spawn(move || {
                    http(
                        addr,
                        "POST",
                        &format!("{SIM1_BASE}/settings"),
                        "dev-alice",
                        Some(&body),
                    )
                });
                let cmd = conn.recv_cmd(Duration::from_secs(2));
                assert_eq!(cmd["type"], "set_account_settings");
                assert_eq!(cmd["command_id"], id);
                Some(h)
            }
        };

        // 3. Engine refuses Alice's command with `invalid_state` BEFORE answering Bob.
        conn.send(&EngineMessage::Error {
            command_id: Some(id.into()),
            code: ErrorCode::InvalidState,
            message: err_msg.into(),
        });

        // 4. Alice sees the refusal at once (before Bob's answer), just as without Bob's read.
        match kind {
            Kind::PanicClose => {
                let (s, b) = alice_blocking.unwrap().join().unwrap();
                assert_eq!(s, 200, "{b}");
                assert_eq!(b["command_id"], id);
                assert_eq!(b["complete"], false);
                assert_eq!(b["reason"], format!("invalid_state: {err_msg}"));
                assert_eq!(b["results"], json!([]));
            }
            Kind::ExternalCancel => {
                let ev = ext_ws.recv(Duration::from_secs(2));
                assert_eq!(ev["type"], "external_order_update");
                assert_eq!(ev["external_order"]["cancel"]["command_id"], id);
                assert_eq!(ev["external_order"]["cancel"]["state"], "refused");
                assert_eq!(
                    ev["external_order"]["cancel"]["reason"],
                    format!("invalid_state: {err_msg}")
                );
                let (s, b) = http(
                    addr,
                    "GET",
                    &format!("{SIM1_BASE}/external_orders/E1"),
                    "dev-alice",
                    None,
                );
                assert_eq!(s, 200, "{b}");
                assert_eq!(b["external_order"]["cancel"]["state"], "refused");
            }
            Kind::Settings => {
                let (s, b) = alice_blocking.unwrap().join().unwrap();
                assert_eq!(s, 409, "{b}");
                assert_eq!(b["error"]["code"], "conflict");
                assert_eq!(b["error"]["message"], err_msg);
            }
        }

        // 5. Now the engine answers Bob's waiting query with `not_received`.
        conn.send(&EngineMessage::CommandStatus {
            command_id: id.into(),
            account: "SIM-002".into(),
            state: CommandState::NotReceived,
            code: None,
            message: None,
        });
        let (bob_status, bob_raw) = bob.join().unwrap();
        assert_eq!(bob_status, 404, "{bob_raw}");
        assert_eq!(
            bob_raw.replace(id, "<ID>"),
            unknown_raw.replace(ID_5, "<ID>"),
            "Bob's answer for {id} must match unknown id byte for byte"
        );

        // 6. Alice reading her own non-order command id gets 404 not_found without asking.
        let (own_s, own_b) = http(
            addr,
            "GET",
            &format!("{SIM1_BASE}/orders/{id}"),
            "dev-alice",
            None,
        );
        assert_eq!(own_s, 404, "{own_b}");
        assert_eq!(own_b["error"]["code"], "not_found");
        assert!(own_b["error"].get("started_at").is_none());
        conn.assert_no_cmd(Duration::from_millis(80));
    }
}

#[test]
fn read_own_running_panic_close_id_is_not_found_without_asking_and_clx_finishes() {
    let (_dir, _listener, gw, mut conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;

    let body = json!({"op": "panic_close", "command_id": ID_1}).to_string();
    let clx = std::thread::spawn(move || http(addr, "POST", SIM1_BASE, "dev-alice", Some(&body)));
    let cmd = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(cmd["type"], "panic_close");
    assert_eq!(cmd["command_id"], ID_1);

    // Panic close is acknowledged and still running.
    conn.send(&EngineMessage::CommandReceived {
        command_id: ID_1.into(),
        client_order_id: String::new(),
        duplicate: false,
    });

    // Alice reads her own running panic close id as an order: 404 not_found without asking.
    let (s, b) = http(
        addr,
        "GET",
        &format!("{SIM1_BASE}/orders/{ID_1}"),
        "dev-alice",
        None,
    );
    assert_eq!(s, 404, "{b}");
    assert_eq!(b["error"]["code"], "not_found");
    assert!(b["error"].get("started_at").is_none());
    conn.assert_no_cmd(Duration::from_millis(80));

    // The panic close goes on and finishes normally.
    conn.send(&EngineMessage::ClxSummary {
        command_id: ID_1.into(),
        results: Vec::new(),
        incomplete_accounts: Vec::new(),
        last: true,
    });
    let (cs, cb) = clx.join().unwrap();
    assert_eq!(cs, 200, "{cb}");
    assert_eq!(cb["command_id"], ID_1);
    assert_eq!(cb["complete"], true);
    assert_eq!(cb["results"], json!([]));
}

#[test]
fn bob_read_of_alice_live_order_isolates_fill_conversion_and_netting_status() {
    let (_dir, _listener, gw, mut conn) = start_gateway(Some(STARTED_AT));
    let addr = gw.addr;

    // Alice submits a live order ID_1 on SIM-001 and gets it accepted.
    let submit = json!({
        "op": "submit",
        "command_id": ID_1,
        "instrument": "cfd/SYN",
        "side": "buy",
        "order_type": "limit",
        "quantity": "2",
        "price": "99.50",
    })
    .to_string();
    let (s, b) = http(
        addr,
        "POST",
        &format!("{SIM1_BASE}/orders"),
        "dev-alice",
        Some(&submit),
    );
    assert_eq!(s, 202, "{b}");
    let cmd = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(cmd["type"], "submit_order");
    conn.send(&EngineMessage::CommandReceived {
        command_id: ID_1.into(),
        client_order_id: "O-live-1".into(),
        duplicate: false,
    });
    conn.send(&order_event_msg(
        "SIM-001",
        ID_1,
        None,
        "O-live-1",
        OrderEventKind::Accepted,
        OrderStatus::Accepted,
        Some("0"),
        20,
    ));

    let order_ws = WsClient::connect(addr, &format!("{SIM1_BASE}/orders/{ID_1}"), "dev-alice");
    let snap = order_ws.recv(Duration::from_secs(2));
    assert_eq!(snap["type"], "snapshot");
    assert_eq!(snap["order"]["state"], "accepted");

    // Capture Bob's unknown-id response to compare byte for byte.
    let unknown_reader = std::thread::spawn(move || {
        http_raw(
            addr,
            "GET",
            &format!("{SIM2_BASE}/orders/{ID_5}"),
            "dev-bob",
            None,
        )
    });
    let q_unk = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q_unk["type"], "query_command");
    assert_eq!(q_unk["command_id"], ID_5);
    conn.send(&EngineMessage::CommandStatus {
        command_id: ID_5.into(),
        account: "SIM-002".into(),
        state: CommandState::NotReceived,
        code: None,
        message: None,
    });
    let (unknown_status, unknown_raw) = unknown_reader.join().unwrap();
    assert_eq!(unknown_status, 404, "{unknown_raw}");

    // Bob's read of Alice's live order ID_1 waits for an answer.
    let bob = std::thread::spawn(move || {
        http_raw(
            addr,
            "GET",
            &format!("{SIM2_BASE}/orders/{ID_1}"),
            "dev-bob",
            None,
        )
    });
    let q = conn.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    assert_eq!(q["command_id"], ID_1);
    assert_eq!(q["account"], "SIM-002");

    // While Bob waits: live fill, conversion, and netting_status arrive for Alice's order.
    // Alice's watcher must see each once and at once, before Bob's answer.
    conn.send(&order_event_msg(
        "SIM-001",
        ID_1,
        None,
        "O-live-1",
        OrderEventKind::Filled,
        OrderStatus::Filled,
        Some("2"),
        30,
    ));
    let ev_fill = order_ws.recv(Duration::from_secs(2));
    assert_eq!(ev_fill["type"], "order_update");
    assert_eq!(ev_fill["order"]["state"], "filled");
    assert_eq!(ev_fill["order"]["filled_quantity"], "2");

    let market_id = format!("{ID_1}.m");
    conn.send(&EngineMessage::Conversion {
        stage: ConversionStage::Started,
        account: "SIM-001".into(),
        order_command_id: ID_1.into(),
        cause_command_id: ID_1.into(),
        market_command_id: market_id.clone(),
        route: ConversionRoute::Direct,
        quantity: Some("2".into()),
        reduce_only: Some(false),
        reason: None,
    });
    let ev_conv = order_ws.recv(Duration::from_secs(2));
    assert_eq!(ev_conv["type"], "order_update");
    assert_eq!(ev_conv["order"]["converted_to"], market_id);

    conn.send(&EngineMessage::NettingStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        legs: Vec::new(),
        stopped: Some("stopped by venue".into()),
        ts_event: 40,
    });
    let ev_net = order_ws.recv(Duration::from_secs(2));
    assert_eq!(ev_net["type"], "order_update");
    assert_eq!(ev_net["order"]["netting"]["stopped"], "stopped by venue");

    order_ws.assert_none(
        Duration::from_millis(80),
        "no extra updates before Bob's answer",
    );

    // Now the engine answers Bob's query with `not_received`.
    conn.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-002".into(),
        state: CommandState::NotReceived,
        code: None,
        message: None,
    });
    let (bob_status, bob_raw) = bob.join().unwrap();
    assert_eq!(bob_status, 404, "{bob_raw}");
    assert_eq!(
        bob_raw.replace(ID_1, "<ID>"),
        unknown_raw.replace(ID_5, "<ID>"),
        "Bob must get not_received matching unknown id byte for byte"
    );

    // Alice's watcher sees no duplicate after Bob's answer.
    order_ws.assert_none(
        Duration::from_millis(80),
        "no duplicate updates after Bob's answer",
    );
}
