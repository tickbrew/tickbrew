//! Settlement of unknown orders, positions, virtual positions, external orders, and the `asking`
//! link state after engine reconnection (`docs/engine-reconnect.md` §§ Rules, Protocol changes,
//! Gateway). Every cell of the "What each record ends as" table and every edge case of R4 has its
//! own test here.

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
    os::unix::net::{UnixListener, UnixStream},
    sync::mpsc,
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use tickbrew_gateway::{adapter::Account, config::Config, link::LinkTiming};
use tickbrew_proto::{
    AccountInfo, CommandState, Custody, EngineMessage, ErrorCode, ExternalOrderState,
    InstrumentInfo, LinkState, NettingLeg, NettingLegKind, NettingLegStatus, NettingStatusLeg,
    OrderEventKind, OrderStatus, OrderType, Owner, PositionEventKind, PositionSide, Side,
    StopInMarket, VirtualState, config::EngineConfig, encode_engine,
};

const RUN_A: &str = "11111111-1111-4111-8111-111111111111";
const RUN_B: &str = "22222222-2222-4222-8222-222222222222";
const ID_1: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c6001";
const ID_2: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c6002";
const ID_3: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c6003";
const ID_4: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c6004";
const ID_5: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c6005";
const ID_6: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c6006";
const ID_7: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c6007";
const ID_8: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c6008";

const SIM_BASE: &str = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001";
const SIM_PATH: &str = "adapter:/sim/TickBrew/sim/SIM-001";
const CT_BASE: &str = "/v1/ns/adapter/cTrader/Demo/demo/49906084";
const CT_PATH: &str = "adapter:/cTrader/Demo/demo/49906084";

const FORBIDDEN_RECONNECT_TYPES: &[&str] = &[
    "submit_order",
    "modify_order",
    "close_position",
    "keep_side",
    "cancel_order",
    "cancel_external_order",
];

fn ct_account_info() -> AccountInfo {
    AccountInfo {
        account: "CT-1".into(),
        adapter: "cTrader".into(),
        broker: "Demo".into(),
        environment: "demo".into(),
        number: "49906084".into(),
        oms: "hedging".into(),
        currency: "USD".into(),
    }
}

fn ct_instrument_info() -> InstrumentInfo {
    InstrumentInfo {
        symbol: "EURUSD".into(),
        kind: "cfd".into(),
        tick_size: "0.00001".into(),
        price_precision: 5,
        size_increment: "1000".into(),
        size_precision: 0,
        quote_currency: "USD".into(),
        lot_size: Some("100000".into()),
        description: None,
        attributes: Default::default(),
        accounts: vec!["CT-1".into()],
    }
}

fn ct_announce() -> EngineMessage {
    EngineMessage::AccountUpdate {
        account: ct_account_info(),
        instruments: vec![ct_instrument_info()],
    }
}

fn config_with_sim_and_ct(socket: std::path::PathBuf) -> Config {
    let mut cfg = Config::dev(socket);
    cfg.accounts.push(Account::owner_only("CT-1", "alice"));
    cfg
}

fn hello_line(config: &EngineConfig, run_id: &str) -> String {
    encode_engine(&EngineMessage::Hello {
        engine: "fake".into(),
        version: "0".into(),
        nautilus: "0".into(),
        run_id: run_id.into(),
        accounts: config.account_infos(),
        instruments: config.instrument_infos(),
        outlives: None,
        started_at: None,
        config_digest: None,
    })
    .unwrap()
}

fn replay_done_line() -> String {
    encode_engine(&EngineMessage::ReplayDone).unwrap()
}

fn http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: &str,
    body: Option<&str>,
) -> (u16, Value) {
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
    (
        status,
        serde_json::from_str(body.trim()).unwrap_or(Value::Null),
    )
}

/// Minimal RFC 6455 client for watching Gateway WebSocket endpoints in integration tests.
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
                        // Ping -> send masked pong.
                        let mut pong = vec![0x8a, 0x80];
                        pong.extend_from_slice(&[0, 0, 0, 0]);
                        let _ = writer.write_all(&pong);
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

    fn send_bytes(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.writer.write_all(bytes)?;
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

    fn assert_no_forbidden(&self, wait: Duration) -> Vec<Value> {
        let mut collected = Vec::new();
        let deadline = Instant::now() + wait;
        loop {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                break;
            }
            match self.commands.recv_timeout(rem) {
                Ok(v) => {
                    let ty = v["type"].as_str().unwrap_or("");
                    assert!(
                        !FORBIDDEN_RECONNECT_TYPES.contains(&ty),
                        "forbidden command written during reconnection: {v}"
                    );
                    collected.push(v);
                }
                Err(_) => break,
            }
        }
        collected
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

fn wait_until(timeout: Duration, what: &str, mut pred: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while !pred() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn start_with_first_conn(
    listener: &UnixListener,
    run_id: &str,
    extra_replay: &[EngineMessage],
) -> (TestGateway, FakeConn) {
    let good = EngineConfig::dev();
    let socket = listener
        .local_addr()
        .unwrap()
        .as_pathname()
        .unwrap()
        .to_path_buf();
    let cfg = config_with_sim_and_ct(socket);
    let gw_thread = std::thread::spawn(move || TestGateway::start(cfg));
    let mut c1 = accept_conn(listener, Duration::from_secs(5));
    c1.send_raw(&hello_line(&good, run_id)).unwrap();
    c1.send(&ct_announce());
    for msg in extra_replay {
        c1.send(msg);
    }
    c1.send_raw(&replay_done_line()).unwrap();
    let gw = gw_thread.join().unwrap();
    (gw, c1)
}

fn submit_sim(addr: SocketAddr, id: &str, price: &str) -> (u16, Value) {
    let body = json!({
        "op": "submit",
        "command_id": id,
        "instrument": "cfd/SYN",
        "side": "buy",
        "order_type": "limit",
        "quantity": "1",
        "price": price,
    });
    http(
        addr,
        "POST",
        &format!("{SIM_BASE}/orders"),
        "dev-alice",
        Some(&body.to_string()),
    )
}

fn submit_ct(addr: SocketAddr, id: &str, price: &str) -> (u16, Value) {
    let body = json!({
        "op": "submit",
        "command_id": id,
        "instrument": "cfd/EURUSD",
        "side": "buy",
        "order_type": "limit",
        "quantity": "1000",
        "price": price,
    });
    http(
        addr,
        "POST",
        &format!("{CT_BASE}/orders"),
        "dev-alice",
        Some(&body.to_string()),
    )
}

fn pos_msg(
    account: &str,
    symbol: &str,
    id: &str,
    event: PositionEventKind,
    qty: &str,
    virtual_id: Option<&str>,
    ts_opened: u64,
) -> EngineMessage {
    let closed = event == PositionEventKind::Closed;
    EngineMessage::PositionEvent {
        event,
        account: account.into(),
        symbol: symbol.into(),
        position_id: id.into(),
        virtual_id: virtual_id.map(str::to_owned),
        owner: Owner::Tickbrew,
        side: if closed {
            PositionSide::Flat
        } else {
            PositionSide::Long
        },
        quantity: qty.into(),
        avg_px_open: "100.00".into(),
        venue_avg_px_open: None,
        avg_px_close: closed.then(|| "101.00".into()),
        realized_pnl: "0.00".into(),
        currency: "USD".into(),
        ts_opened,
        ts_closed: closed.then_some(ts_opened + 50),
        ts_event: ts_opened + 10,
        ts_init: ts_opened + 10,
    }
}

fn vpos_msg(
    account: &str,
    symbol: &str,
    vid: &str,
    state: VirtualState,
    qty: &str,
    members: &[&str],
    ts_opened: u64,
) -> EngineMessage {
    let closed = state == VirtualState::Closed;
    EngineMessage::VirtualPosition {
        account: account.into(),
        symbol: symbol.into(),
        virtual_id: vid.into(),
        state,
        side: if closed {
            PositionSide::Flat
        } else {
            PositionSide::Long
        },
        quantity: qty.into(),
        avg_px_open: (!closed).then(|| "100.00".into()),
        realized_pnl: "0.00".into(),
        unrealized_pnl: None,
        currency: "USD".into(),
        position_ids: members.iter().map(|s| (*s).to_owned()).collect(),
        unknown: false,
        ts_opened,
        ts_closed: closed.then_some(ts_opened + 50),
        ts_event: ts_opened + 10,
        sides: None,
    }
}

#[allow(clippy::too_many_arguments)]
fn snapshot_msg(
    account: &str,
    symbol: &str,
    command_id: &str,
    client_order_id: &str,
    status: OrderStatus,
    filled_qty: &str,
    reason: Option<&str>,
    ts_event: u64,
) -> EngineMessage {
    EngineMessage::OrderSnapshot {
        command_id: command_id.into(),
        account: account.into(),
        symbol: symbol.into(),
        client_order_id: client_order_id.into(),
        venue_order_id: Some(format!("V-{client_order_id}")),
        side: Side::Buy,
        order_type: OrderType::Limit,
        quantity: "1".into(),
        price: Some("99.75".into()),
        trigger_price: None,
        status,
        filled_qty: filled_qty.into(),
        avg_px: (filled_qty != "0").then(|| "99.75".into()),
        custody: Custody::Venue,
        stop_in_market: Some(StopInMarket::Reject),
        reduce_only: false,
        closes_position: None,
        reason: reason.map(str::to_owned),
        ts_event,
        ts_init: ts_event,
    }
}

#[allow(clippy::too_many_arguments)]
fn order_event_msg(
    account: &str,
    symbol: &str,
    command_id: &str,
    client_order_id: &str,
    event: OrderEventKind,
    status: OrderStatus,
    filled_qty: &str,
    ts_event: u64,
) -> EngineMessage {
    EngineMessage::OrderEvent {
        event,
        status,
        command_id: command_id.into(),
        cause_command_id: None,
        account: account.into(),
        symbol: symbol.into(),
        client_order_id: client_order_id.into(),
        venue_order_id: Some(format!("V-{client_order_id}")),
        last_px: (event == OrderEventKind::Filled).then(|| "99.75".into()),
        last_qty: (event == OrderEventKind::Filled).then(|| filled_qty.into()),
        trade_id: (event == OrderEventKind::Filled).then(|| "T-1".into()),
        position_id: None,
        closes_position: None,
        filled_qty: Some(filled_qty.into()),
        leaves_qty: Some(if status == OrderStatus::Filled {
            "0".into()
        } else {
            "1".into()
        }),
        avg_px: (filled_qty != "0").then(|| "99.75".into()),
        quantity: Some("1".into()),
        price: Some("99.75".into()),
        trigger_price: None,
        reason: None,
        custody: Custody::Venue,
        ts_event,
        ts_init: ts_event,
    }
}

fn netting_settings(account: &str) -> EngineMessage {
    let mut settings = tickbrew_proto::AccountSettings::default();
    settings.position_mode = tickbrew_proto::settings::PositionMode::Netting;
    EngineMessage::AccountSettings {
        account: account.into(),
        command_id: None,
        persisted: true,
        settings,
    }
}

#[test]
fn position_in_replay_restores_state_same_and_new_run() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, mut c1) = start_with_first_conn(&listener, RUN_A, &[]);

    c1.send(&netting_settings("SIM-001"));
    c1.send(&pos_msg(
        "SIM-001",
        "SYN",
        "P1",
        PositionEventKind::Opened,
        "2",
        Some("virtual-SYN"),
        10,
    ));
    c1.send(&vpos_msg(
        "SIM-001",
        "SYN",
        "virtual-SYN",
        VirtualState::Open,
        "2",
        &["P1"],
        10,
    ));
    c1.send(&pos_msg(
        "CT-1",
        "EURUSD",
        "CP1",
        PositionEventKind::Opened,
        "1000",
        None,
        20,
    ));
    wait_until(Duration::from_secs(2), "initial positions open", || {
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/positions"),
            "dev-alice",
            None,
        )
        .1["positions"]
            .as_array()
            .is_some_and(|a| a.len() == 1 && a[0]["state"] == "open")
            && http(
                gw.addr,
                "GET",
                &format!("{CT_BASE}/positions"),
                "dev-alice",
                None,
            )
            .1["positions"]
                .as_array()
                .is_some_and(|a| a.len() == 1 && a[0]["state"] == "open")
    });

    let sim_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/positions"), "dev-alice");
    let _ = sim_ws.recv(Duration::from_secs(2)); // snapshot
    let ct_ws = WsClient::connect(gw.addr, &format!("{CT_BASE}/positions"), "dev-alice");
    let _ = ct_ws.recv(Duration::from_secs(2)); // snapshot

    // Cut link -> both become unknown.
    c1.close();
    let _ = sim_ws.recv_until(Duration::from_secs(2), "sim pos unknown", |m| {
        m["type"] == "position_update" && m["position"]["state"] == "unknown"
    });
    let _ = ct_ws.recv_until(Duration::from_secs(2), "ct pos unknown", |m| {
        m["type"] == "position_update" && m["position"]["state"] == "unknown"
    });

    // Reconnect same run_id: SIM-001 replayed closed, CT-1 replayed open.
    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c2.send(&ct_announce());
    c2.send(&netting_settings("SIM-001"));
    c2.send(&pos_msg(
        "SIM-001",
        "SYN",
        "P1",
        PositionEventKind::Closed,
        "0",
        Some("virtual-SYN"),
        10,
    ));
    c2.send(&vpos_msg(
        "SIM-001",
        "SYN",
        "virtual-SYN",
        VirtualState::Closed,
        "0",
        &["P1"],
        10,
    ));
    c2.send(&pos_msg(
        "CT-1",
        "EURUSD",
        "CP1",
        PositionEventKind::Opened,
        "1000",
        None,
        20,
    ));
    c2.send_raw(&replay_done_line()).unwrap();

    let sim_up = sim_ws.recv_until(Duration::from_secs(2), "sim closed", |m| {
        m["type"] == "position_update" && m["position"]["state"] == "closed"
    });
    assert_eq!(sim_up["position"]["position_id"], "virtual-SYN");
    let ct_up = ct_ws.recv_until(Duration::from_secs(2), "ct open", |m| {
        m["type"] == "position_update" && m["position"]["state"] == "open"
    });
    assert_eq!(ct_up["position"]["position_id"], "CP1");
    assert!(c2.assert_no_forbidden(Duration::from_millis(80)).is_empty());

    // Cut again and reconnect with NEW run_id: CT-1 replayed closed.
    c2.close();
    let _ = ct_ws.recv_until(Duration::from_secs(2), "ct unknown again", |m| {
        m["type"] == "position_update" && m["position"]["state"] == "unknown"
    });
    let mut c3 = accept_conn(&listener, Duration::from_secs(3));
    c3.send_raw(&hello_line(&good, RUN_B)).unwrap();
    c3.send(&ct_announce());
    c3.send(&pos_msg(
        "CT-1",
        "EURUSD",
        "CP1",
        PositionEventKind::Closed,
        "0",
        None,
        20,
    ));
    c3.send_raw(&replay_done_line()).unwrap();
    let ct_closed = ct_ws.recv_until(Duration::from_secs(2), "ct closed new run", |m| {
        m["type"] == "position_update" && m["position"]["state"] == "closed"
    });
    assert_eq!(ct_closed["position"]["position_id"], "CP1");
    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{CT_BASE}/positions"),
            "dev-alice",
            None
        )
        .1["positions"][0]["state"],
        "closed"
    );
}

#[test]
fn position_not_in_replay_same_run_stays_unknown_and_logs_once() {
    const MARKER: &str = "TICKBREW_POS_ABSENT_SAME_RUN_CHILD";
    if std::env::var_os(MARKER).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "position_not_in_replay_same_run_stays_unknown_and_logs_once",
                "--nocapture",
            ])
            .env(MARKER, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "stdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let stderr = String::from_utf8(output.stderr).unwrap();
        let p1_logs = stderr.lines().filter(|l| l.contains("P-SAME")).count();
        let v_logs = stderr.lines().filter(|l| l.contains("virtual-SYN")).count();
        assert_eq!(
            p1_logs, 1,
            "absent same-run position must log once:\n{stderr}"
        );
        assert_eq!(
            v_logs, 1,
            "absent same-run virtual position must log once:\n{stderr}"
        );
        return;
    }

    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, mut c1) = start_with_first_conn(&listener, RUN_A, &[]);

    c1.send(&netting_settings("SIM-001"));
    c1.send(&pos_msg(
        "SIM-001",
        "SYN",
        "P-SAME",
        PositionEventKind::Opened,
        "2",
        Some("virtual-SYN"),
        10,
    ));
    c1.send(&vpos_msg(
        "SIM-001",
        "SYN",
        "virtual-SYN",
        VirtualState::Open,
        "2",
        &["P-SAME"],
        10,
    ));
    wait_until(Duration::from_secs(2), "positions open", || {
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/positions"),
            "dev-alice",
            None,
        )
        .1["positions"]
            .as_array()
            .is_some_and(|a| a.len() == 1 && a[0]["state"] == "open")
    });

    // Cut and reconnect twice to SAME RUN_A without replaying P-SAME or virtual-SYN.
    c1.close();
    for _ in 0..2 {
        let mut c = accept_conn(&listener, Duration::from_secs(3));
        c.send_raw(&hello_line(&good, RUN_A)).unwrap();
        c.send(&ct_announce());
        c.send(&netting_settings("SIM-001"));
        c.send_raw(&replay_done_line()).unwrap();
        // Wait until link is live again (read SIM link -> 404).
        wait_until(Duration::from_secs(2), "sim live", || {
            http(
                gw.addr,
                "GET",
                &format!("{SIM_BASE}/link"),
                "dev-alice",
                None,
            )
            .0 == 404
        });
        let raw = http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/raw_positions"),
            "dev-alice",
            None,
        )
        .1;
        assert_eq!(raw["positions"].as_array().unwrap().len(), 1);
        assert_eq!(raw["positions"][0]["position_id"], "P-SAME");
        assert_eq!(raw["positions"][0]["state"], "unknown");
        let list = http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/positions"),
            "dev-alice",
            None,
        )
        .1;
        assert_eq!(list["positions"].as_array().unwrap().len(), 1);
        assert_eq!(list["positions"][0]["position_id"], "virtual-SYN");
        assert_eq!(list["positions"][0]["state"], "unknown");
        c.close();
    }
}

#[test]
fn position_not_in_replay_new_run_simulated_leaves_with_engine_restarted() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, mut c1) = start_with_first_conn(&listener, RUN_A, &[]);

    c1.send(&netting_settings("SIM-001"));
    c1.send(&pos_msg(
        "SIM-001",
        "SYN",
        "P-SIM",
        PositionEventKind::Opened,
        "2",
        Some("virtual-SYN"),
        10,
    ));
    c1.send(&vpos_msg(
        "SIM-001",
        "SYN",
        "virtual-SYN",
        VirtualState::Open,
        "2",
        &["P-SIM"],
        10,
    ));
    wait_until(Duration::from_secs(2), "positions open", || {
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/positions"),
            "dev-alice",
            None,
        )
        .1["positions"]
            .as_array()
            .is_some_and(|a| a.len() == 1 && a[0]["state"] == "open")
    });

    let list_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/positions"), "dev-alice");
    let _ = list_ws.recv(Duration::from_secs(2));
    let raw_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/raw_positions"), "dev-alice");
    let _ = raw_ws.recv(Duration::from_secs(2));

    c1.close();
    let _ = list_ws.recv_until(Duration::from_secs(2), "vpos unknown", |m| {
        m["type"] == "position_update" && m["position"]["state"] == "unknown"
    });
    let _ = raw_ws.recv_until(Duration::from_secs(2), "raw pos unknown", |m| {
        m["type"] == "position_update" && m["position"]["state"] == "unknown"
    });

    // Reconnect with NEW RUN_B and empty replay.
    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_B)).unwrap();
    c2.send(&ct_announce());
    c2.send(&netting_settings("SIM-001"));
    c2.send_raw(&replay_done_line()).unwrap();

    // Watchers receive last position_update with state=unknown and unknown_reason=engine_restarted, then empty snapshot.
    let v_last = list_ws.recv_until(Duration::from_secs(2), "vpos engine_restarted", |m| {
        m["type"] == "position_update"
            && m["position"]["state"] == "unknown"
            && m["position"]["unknown_reason"] == "engine_restarted"
    });
    assert_eq!(v_last["position"]["position_id"], "virtual-SYN");
    let v_snap = list_ws.recv_until(Duration::from_secs(2), "vpos empty snapshot", |m| {
        m["type"] == "snapshot" && m["positions"] == json!([])
    });
    assert_eq!(v_snap["positions"], json!([]));

    let r_last = raw_ws.recv_until(Duration::from_secs(2), "raw pos engine_restarted", |m| {
        m["type"] == "position_update"
            && m["position"]["state"] == "unknown"
            && m["position"]["unknown_reason"] == "engine_restarted"
    });
    assert_eq!(r_last["position"]["position_id"], "P-SIM");
    let r_snap = raw_ws.recv_until(Duration::from_secs(2), "raw pos empty snapshot", |m| {
        m["type"] == "snapshot" && m["positions"] == json!([])
    });
    assert_eq!(r_snap["positions"], json!([]));

    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/positions"),
            "dev-alice",
            None
        )
        .1["positions"],
        json!([])
    );
    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/raw_positions"),
            "dev-alice",
            None
        )
        .1["positions"],
        json!([])
    );
}

#[test]
fn position_not_in_replay_new_run_ctrader_waits_for_current_and_connected() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, mut c1) = start_with_first_conn(&listener, RUN_A, &[]);

    c1.send(&netting_settings("CT-1"));
    c1.send(&EngineMessage::AccountLink {
        account: "CT-1".into(),
        state: LinkState::Current,
        connected: true,
        ts_event: 100,
    });
    c1.send(&pos_msg(
        "CT-1",
        "EURUSD",
        "CP-1",
        PositionEventKind::Opened,
        "1000",
        Some("virtual-EURUSD"),
        10,
    ));
    c1.send(&vpos_msg(
        "CT-1",
        "EURUSD",
        "virtual-EURUSD",
        VirtualState::Open,
        "1000",
        &["CP-1"],
        10,
    ));
    wait_until(Duration::from_secs(2), "ct positions open", || {
        http(
            gw.addr,
            "GET",
            &format!("{CT_BASE}/positions"),
            "dev-alice",
            None,
        )
        .1["positions"]
            .as_array()
            .is_some_and(|a| a.len() == 1 && a[0]["state"] == "open")
    });

    let list_ws = WsClient::connect(gw.addr, &format!("{CT_BASE}/positions"), "dev-alice");
    let _ = list_ws.recv(Duration::from_secs(2));
    let raw_ws = WsClient::connect(gw.addr, &format!("{CT_BASE}/raw_positions"), "dev-alice");
    let _ = raw_ws.recv(Duration::from_secs(2));

    c1.close();
    let _ = list_ws.recv_until(Duration::from_secs(2), "ct vpos unknown", |m| {
        m["type"] == "position_update" && m["position"]["state"] == "unknown"
    });
    let _ = raw_ws.recv_until(Duration::from_secs(2), "ct raw unknown", |m| {
        m["type"] == "position_update" && m["position"]["state"] == "unknown"
    });

    // Reconnect with NEW RUN_B, empty position replay, link is catching_up (connected=true).
    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_B)).unwrap();
    c2.send(&ct_announce());
    c2.send(&netting_settings("CT-1"));
    c2.send(&EngineMessage::AccountLink {
        account: "CT-1".into(),
        state: LinkState::CatchingUp,
        connected: true,
        ts_event: 200,
    });
    c2.send_raw(&replay_done_line()).unwrap();

    wait_until(Duration::from_secs(2), "ct link catching_up", || {
        http(
            gw.addr,
            "GET",
            &format!("{CT_BASE}/link"),
            "dev-alice",
            None,
        )
        .1["state"]
            == "catching_up"
    });
    // Still unknown and listed while catching_up.
    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{CT_BASE}/positions"),
            "dev-alice",
            None
        )
        .1["positions"][0]["state"],
        "unknown"
    );
    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{CT_BASE}/raw_positions"),
            "dev-alice",
            None
        )
        .1["positions"][0]["state"],
        "unknown"
    );

    // Current but NOT connected -> still stays unknown!
    c2.send(&EngineMessage::AccountLink {
        account: "CT-1".into(),
        state: LinkState::Current,
        connected: false,
        ts_event: 250,
    });
    wait_until(
        Duration::from_secs(2),
        "ct link current disconnected",
        || {
            let link = http(
                gw.addr,
                "GET",
                &format!("{CT_BASE}/link"),
                "dev-alice",
                None,
            )
            .1;
            link["state"] == "current" && link["connected"] == false
        },
    );
    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{CT_BASE}/positions"),
            "dev-alice",
            None
        )
        .1["positions"][0]["state"],
        "unknown"
    );
    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{CT_BASE}/raw_positions"),
            "dev-alice",
            None
        )
        .1["positions"][0]["state"],
        "unknown"
    );

    // Now current AND connected (long after replay_done) -> leaves both lists!
    c2.send(&EngineMessage::AccountLink {
        account: "CT-1".into(),
        state: LinkState::Current,
        connected: true,
        ts_event: 300,
    });
    let _ = list_ws.recv_until(Duration::from_secs(2), "ct vpos removed snapshot", |m| {
        m["type"] == "snapshot" && m["positions"] == json!([])
    });
    let _ = raw_ws.recv_until(Duration::from_secs(2), "ct raw removed snapshot", |m| {
        m["type"] == "snapshot" && m["positions"] == json!([])
    });
    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{CT_BASE}/positions"),
            "dev-alice",
            None
        )
        .1["positions"],
        json!([])
    );
    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{CT_BASE}/raw_positions"),
            "dev-alice",
            None
        )
        .1["positions"],
        json!([])
    );
}

#[test]
fn order_query_in_progress_and_done_same_and_new_run() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, mut c1) = start_with_first_conn(&listener, RUN_A, &[]);

    assert_eq!(submit_sim(gw.addr, ID_1, "99.75").0, 202);
    assert_eq!(submit_sim(gw.addr, ID_2, "99.50").0, 202);
    assert_eq!(submit_sim(gw.addr, ID_3, "99.25").0, 202);
    for _ in 0..3 {
        let _ = c1.recv_cmd(Duration::from_secs(2));
    }
    // Make ID_1 working before loss.
    c1.send(&order_event_msg(
        "SIM-001",
        "SYN",
        ID_1,
        "O-1",
        OrderEventKind::Accepted,
        OrderStatus::Accepted,
        "0",
        10,
    ));
    wait_until(Duration::from_secs(2), "id1 accepted", || {
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
        .1["order"]["state"]
            == "accepted"
    });

    let list_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders"), "dev-alice");
    let _ = list_ws.recv(Duration::from_secs(2));
    let id2_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders/{ID_2}"), "dev-alice");
    let _ = id2_ws.recv(Duration::from_secs(2));
    let id3_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders/{ID_3}"), "dev-alice");
    let _ = id3_ws.recv(Duration::from_secs(2));

    c1.close();
    let _ = id2_ws.recv_until(Duration::from_secs(2), "id2 unknown", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "unknown"
    });

    // Reconnect same run_id (no replay of orders -> Gateway queries all three).
    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c2.send(&ct_announce());
    c2.send_raw(&replay_done_line()).unwrap();

    let mut queried = Vec::new();
    for _ in 0..3 {
        let q = c2.recv_cmd(Duration::from_secs(2));
        assert_eq!(q["type"], "query_command", "{q}");
        assert_eq!(q["account"], "SIM-001", "{q}");
        queried.push(q["command_id"].as_str().unwrap().to_owned());
    }
    assert_eq!(queried, vec![ID_1, ID_2, ID_3]);
    assert!(c2.assert_no_forbidden(Duration::from_millis(50)).is_empty());

    // Answer ID_1: in_progress (accepted).
    c2.send(&snapshot_msg(
        "SIM-001",
        "SYN",
        ID_1,
        "O-1",
        OrderStatus::Accepted,
        "0",
        None,
        100,
    ));
    c2.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::InProgress,
        code: None,
        message: None,
    });
    // Answer ID_2: done (filled).
    c2.send(&snapshot_msg(
        "SIM-001",
        "SYN",
        ID_2,
        "O-2",
        OrderStatus::Filled,
        "1",
        None,
        101,
    ));
    c2.send(&EngineMessage::CommandStatus {
        command_id: ID_2.into(),
        account: "SIM-001".into(),
        state: CommandState::Done,
        code: None,
        message: None,
    });
    // Answer ID_3: done (rejected with reason).
    c2.send(&snapshot_msg(
        "SIM-001",
        "SYN",
        ID_3,
        "O-3",
        OrderStatus::Rejected,
        "0",
        Some("insufficient margin"),
        102,
    ));
    c2.send(&EngineMessage::CommandStatus {
        command_id: ID_3.into(),
        account: "SIM-001".into(),
        state: CommandState::Done,
        code: None,
        message: None,
    });

    let u2 = id2_ws.recv_until(Duration::from_secs(2), "id2 filled", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "filled"
    });
    assert_eq!(u2["order"]["late"], true);
    let u3 = id3_ws.recv_until(Duration::from_secs(2), "id3 rejected", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "rejected"
    });
    assert_eq!(u3["order"]["reason"], "insufficient margin");
    assert_eq!(u3["order"]["late"], true);

    let o1 = http(
        gw.addr,
        "GET",
        &format!("{SIM_BASE}/orders/{ID_1}"),
        "dev-alice",
        None,
    )
    .1["order"]
        .clone();
    assert_eq!(o1["state"], "accepted");
    assert_eq!(o1["late"], true);

    // Cut again and reconnect with NEW RUN_B: ID_1 answers done (filled) -> same behavior in new run.
    c2.close();
    let _ = list_ws.recv_until(Duration::from_secs(2), "id1 unknown again", |m| {
        m["type"] == "order_update"
            && m["order"]["command_id"] == ID_1
            && m["order"]["state"] == "unknown"
    });
    let mut c3 = accept_conn(&listener, Duration::from_secs(3));
    c3.send_raw(&hello_line(&good, RUN_B)).unwrap();
    c3.send(&ct_announce());
    c3.send_raw(&replay_done_line()).unwrap();
    let q = c3.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    assert_eq!(q["command_id"], ID_1);
    c3.send(&snapshot_msg(
        "SIM-001",
        "SYN",
        ID_1,
        "O-1",
        OrderStatus::Filled,
        "1",
        None,
        200,
    ));
    c3.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::Done,
        code: None,
        message: None,
    });
    let u1 = list_ws.recv_until(Duration::from_secs(2), "id1 filled in new run", |m| {
        m["type"] == "order_update"
            && m["order"]["command_id"] == ID_1
            && m["order"]["state"] == "filled"
    });
    assert_eq!(u1["order"]["filled_quantity"], "1");
    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/orders/{ID_1}"),
            "dev-alice",
            None
        )
        .1["order"]["state"],
        "filled"
    );
}

#[test]
fn order_query_refused_same_run() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, c1) = start_with_first_conn(&listener, RUN_A, &[]);

    assert_eq!(submit_sim(gw.addr, ID_1, "99.75").0, 202);
    let _ = c1.recv_cmd(Duration::from_secs(2));

    let list_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders"), "dev-alice");
    let _ = list_ws.recv(Duration::from_secs(2));
    let id_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders/{ID_1}"), "dev-alice");
    let _ = id_ws.recv(Duration::from_secs(2));

    c1.close();
    let _ = id_ws.recv_until(Duration::from_secs(2), "unknown", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "unknown"
    });

    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c2.send(&ct_announce());
    c2.send_raw(&replay_done_line()).unwrap();
    let q = c2.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    assert_eq!(q["command_id"], ID_1);

    c2.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::Refused,
        code: Some(ErrorCode::UnknownSymbol),
        message: Some("symbol BAD is not configured".into()),
    });

    let u = id_ws.recv_until(Duration::from_secs(2), "refused", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "refused"
    });
    assert_eq!(
        u["order"]["reason"],
        "unknown_symbol: symbol BAD is not configured"
    );
    assert_eq!(u["order"]["late"], true);
    let _ = list_ws.recv_until(Duration::from_secs(2), "list refused", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "refused"
    });
    let by_id = http(
        gw.addr,
        "GET",
        &format!("{SIM_BASE}/orders/{ID_1}"),
        "dev-alice",
        None,
    )
    .1["order"]
        .clone();
    assert_eq!(by_id["state"], "refused");
    assert_eq!(
        by_id["reason"],
        "unknown_symbol: symbol BAD is not configured"
    );
}

#[test]
fn order_query_not_received_same_run_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, c1) = start_with_first_conn(&listener, RUN_A, &[]);

    assert_eq!(submit_sim(gw.addr, ID_1, "99.75").0, 202);
    let _ = c1.recv_cmd(Duration::from_secs(2));

    let list_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders"), "dev-alice");
    let _ = list_ws.recv(Duration::from_secs(2));
    let id_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders/{ID_1}"), "dev-alice");
    let _ = id_ws.recv(Duration::from_secs(2));

    c1.close();
    let _ = id_ws.recv_until(Duration::from_secs(2), "unknown", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "unknown"
    });

    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c2.send(&ct_announce());
    c2.send_raw(&replay_done_line()).unwrap();
    let q = c2.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    assert_eq!(q["command_id"], ID_1);

    c2.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::NotReceived,
        code: None,
        message: None,
    });

    let u = id_ws.recv_until(Duration::from_secs(2), "refused not_received", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "refused"
    });
    assert_eq!(u["order"]["reason"], "not_received");
    assert_eq!(u["order"]["late"], true);
    let _ = list_ws.recv_until(Duration::from_secs(2), "list refused", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "refused"
    });
    let by_id = http(
        gw.addr,
        "GET",
        &format!("{SIM_BASE}/orders/{ID_1}"),
        "dev-alice",
        None,
    )
    .1["order"]
        .clone();
    assert_eq!(by_id["state"], "refused");
    assert_eq!(by_id["reason"], "not_received");
}

#[test]
fn order_query_not_received_new_run_ctrader_stays_listed_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, mut c1) = start_with_first_conn(&listener, RUN_A, &[]);

    assert_eq!(submit_ct(gw.addr, ID_1, "1.10000").0, 202);
    let _ = c1.recv_cmd(Duration::from_secs(2));
    c1.send(&order_event_msg(
        "CT-1",
        "EURUSD",
        ID_1,
        "CO-1",
        OrderEventKind::Accepted,
        OrderStatus::Accepted,
        "0",
        10,
    ));
    wait_until(Duration::from_secs(2), "ct order accepted", || {
        http(
            gw.addr,
            "GET",
            &format!("{CT_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
        .1["order"]["state"]
            == "accepted"
    });

    let id_ws = WsClient::connect(gw.addr, &format!("{CT_BASE}/orders/{ID_1}"), "dev-alice");
    let _ = id_ws.recv(Duration::from_secs(2));

    // Cut -> reconnect to NEW RUN_B -> not_received -> stays listed as unknown!
    c1.close();
    let _ = id_ws.recv_until(Duration::from_secs(2), "ct order unknown", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "unknown"
    });

    for _ in 0..2 {
        // Even a second reconnect to RUN_B must STILL see RUN_A != RUN_B and keep it unknown!
        let mut c = accept_conn(&listener, Duration::from_secs(3));
        c.send_raw(&hello_line(&good, RUN_B)).unwrap();
        c.send(&ct_announce());
        c.send_raw(&replay_done_line()).unwrap();
        let q = c.recv_cmd(Duration::from_secs(2));
        assert_eq!(q["type"], "query_command");
        assert_eq!(q["command_id"], ID_1);
        assert_eq!(q["account"], "CT-1");
        c.send(&EngineMessage::CommandStatus {
            command_id: ID_1.into(),
            account: "CT-1".into(),
            state: CommandState::NotReceived,
            code: None,
            message: None,
        });
        wait_until(Duration::from_secs(2), "live after not_received", || {
            http(
                gw.addr,
                "GET",
                &format!("{SIM_BASE}/link"),
                "dev-alice",
                None,
            )
            .0 == 404
        });
        let list = http(
            gw.addr,
            "GET",
            &format!("{CT_BASE}/orders"),
            "dev-alice",
            None,
        )
        .1["orders"]
            .clone();
        assert_eq!(list.as_array().unwrap().len(), 1);
        assert_eq!(list[0]["command_id"], ID_1);
        assert_eq!(list[0]["state"], "unknown");
        let by_id = http(
            gw.addr,
            "GET",
            &format!("{CT_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
        .1["order"]
            .clone();
        assert_eq!(by_id["state"], "unknown");
        assert_ne!(by_id["unknown_reason"], "engine_restarted");
        id_ws.assert_none(
            Duration::from_millis(60),
            "no change for ctrader not_received",
        );
        c.close();
    }
}

#[test]
fn order_query_not_received_new_run_simulated_leaves_list_frees_reserves_keeps_id() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, mut c1) = start_with_first_conn(&listener, RUN_A, &[]);

    // Open position P-1, working order ID_1, and working close order ID_2 on P-1.
    c1.send(&pos_msg(
        "SIM-001",
        "SYN",
        "P-1",
        PositionEventKind::Opened,
        "2",
        None,
        10,
    ));
    wait_until(Duration::from_secs(2), "P-1 open", || {
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/positions"),
            "dev-alice",
            None,
        )
        .1["positions"]
            .as_array()
            .is_some_and(|a| a.len() == 1)
    });
    assert_eq!(submit_sim(gw.addr, ID_1, "99.75").0, 202);
    let _ = c1.recv_cmd(Duration::from_secs(2));
    c1.send(&order_event_msg(
        "SIM-001",
        "SYN",
        ID_1,
        "O-1",
        OrderEventKind::Accepted,
        OrderStatus::Accepted,
        "0",
        20,
    ));
    let close_body = json!({"op": "close", "command_id": ID_2});
    assert_eq!(
        http(
            gw.addr,
            "POST",
            &format!("{SIM_BASE}/positions/P-1"),
            "dev-alice",
            Some(&close_body.to_string()),
        )
        .0,
        202
    );
    let _ = c1.recv_cmd(Duration::from_secs(2));
    c1.send(&order_event_msg(
        "SIM-001",
        "SYN",
        ID_2,
        "O-2",
        OrderEventKind::Accepted,
        OrderStatus::Accepted,
        "0",
        21,
    ));
    wait_until(Duration::from_secs(2), "both working", || {
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
        .1["order"]["state"]
            == "accepted"
            && http(
                gw.addr,
                "GET",
                &format!("{SIM_BASE}/orders/{ID_2}"),
                "dev-alice",
                None,
            )
            .1["order"]["state"]
                == "accepted"
    });

    let list_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders"), "dev-alice");
    let _ = list_ws.recv(Duration::from_secs(2));
    let id1_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders/{ID_1}"), "dev-alice");
    let _ = id1_ws.recv(Duration::from_secs(2));
    let id2_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders/{ID_2}"), "dev-alice");
    let _ = id2_ws.recv(Duration::from_secs(2));

    // Cut -> both working orders (marked unknown ONLY by link loss!) become unknown.
    c1.close();
    let _ = id1_ws.recv_until(Duration::from_secs(2), "id1 unknown", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "unknown"
    });
    let _ = id2_ws.recv_until(Duration::from_secs(2), "id2 unknown", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "unknown"
    });

    // Reconnect to NEW RUN_B -> engine has neither order nor position -> answers not_received.
    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_B)).unwrap();
    c2.send(&ct_announce());
    c2.send_raw(&replay_done_line()).unwrap();

    for expected in [ID_1, ID_2] {
        let q = c2.recv_cmd(Duration::from_secs(2));
        assert_eq!(q["type"], "query_command");
        assert_eq!(q["command_id"], expected);
        c2.send(&EngineMessage::CommandStatus {
            command_id: expected.into(),
            account: "SIM-001".into(),
            state: CommandState::NotReceived,
            code: None,
            message: None,
        });
    }

    // Both single watches get last update state=unknown, unknown_reason=engine_restarted.
    for (ws, id) in [(&id1_ws, ID_1), (&id2_ws, ID_2)] {
        let last = ws.recv_until(Duration::from_secs(2), "engine_restarted", |m| {
            m["type"] == "order_update"
                && m["order"]["state"] == "unknown"
                && m["order"]["unknown_reason"] == "engine_restarted"
        });
        assert_eq!(last["order"]["command_id"], id);
    }
    // List watch gets empty snapshot after the updates.
    let snap = list_ws.recv_until(Duration::from_secs(2), "empty orders snapshot", |m| {
        m["type"] == "snapshot" && m["orders"] == json!([])
    });
    assert_eq!(snap["orders"], json!([]));

    // List read is empty, but read by id STILL returns both orders with engine_restarted!
    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/orders"),
            "dev-alice",
            None
        )
        .1["orders"],
        json!([])
    );
    for id in [ID_1, ID_2] {
        let (st, body) = http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/orders/{id}"),
            "dev-alice",
            None,
        );
        assert_eq!(st, 200, "{body}");
        assert_eq!(body["order"]["state"], "unknown");
        assert_eq!(body["order"]["unknown_reason"], "engine_restarted");
    }

    // Reserves freed: new engine opens P-1 again, and closing P-1 with ID_3 succeeds (not 409!).
    c2.send(&pos_msg(
        "SIM-001",
        "SYN",
        "P-1",
        PositionEventKind::Opened,
        "3",
        None,
        500,
    ));
    wait_until(Duration::from_secs(2), "new P-1 open", || {
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/positions"),
            "dev-alice",
            None,
        )
        .1["positions"]
            .as_array()
            .is_some_and(|a| a.len() == 1 && a[0]["ts_opened"] == 500)
    });
    let close_new = json!({"op": "close", "command_id": ID_3});
    let (st, body) = http(
        gw.addr,
        "POST",
        &format!("{SIM_BASE}/positions/P-1"),
        "dev-alice",
        Some(&close_new.to_string()),
    );
    assert_eq!(st, 202, "reserves must be freed by dropped close: {body}");
    let forwarded = c2.recv_cmd(Duration::from_secs(2));
    assert_eq!(forwarded["type"], "close_position");
    assert_eq!(forwarded["command_id"], ID_3);

    // Command ids of dropped records STAY USED: reusing ID_1 for a different target (close) is 409!
    let reuse_conflict = json!({"op": "close", "command_id": ID_1});
    let (st, body) = http(
        gw.addr,
        "POST",
        &format!("{SIM_BASE}/positions/P-1"),
        "dev-alice",
        Some(&reuse_conflict.to_string()),
    );
    assert_eq!(
        st, 409,
        "command_id of dropped order must stay used: {body}"
    );
    assert_eq!(body["error"]["code"], "conflict");
}

#[test]
fn unknown_cancel_and_modify_settled_only_when_order_ends() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, mut c1) = start_with_first_conn(&listener, RUN_A, &[]);

    assert_eq!(submit_sim(gw.addr, ID_1, "99.75").0, 202);
    let _ = c1.recv_cmd(Duration::from_secs(2));
    c1.send(&order_event_msg(
        "SIM-001",
        "SYN",
        ID_1,
        "O-1",
        OrderEventKind::Accepted,
        OrderStatus::Accepted,
        "0",
        10,
    ));
    wait_until(Duration::from_secs(2), "accepted", || {
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
        .1["order"]["state"]
            == "accepted"
    });

    // Dispatch a cancel (ID_2) and modify (ID_3), both unanswered when link cuts.
    let cancel_body = json!({"op": "cancel", "command_id": ID_2});
    assert_eq!(
        http(
            gw.addr,
            "POST",
            &format!("{SIM_BASE}/orders/{ID_1}"),
            "dev-alice",
            Some(&cancel_body.to_string()),
        )
        .0,
        202
    );
    let _ = c1.recv_cmd(Duration::from_secs(2));
    let mod_body = json!({"op": "modify", "command_id": ID_3, "price": "99.50"});
    assert_eq!(
        http(
            gw.addr,
            "POST",
            &format!("{SIM_BASE}/orders/{ID_1}"),
            "dev-alice",
            Some(&mod_body.to_string()),
        )
        .0,
        202
    );
    let _ = c1.recv_cmd(Duration::from_secs(2));

    let id_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders/{ID_1}"), "dev-alice");
    let _ = id_ws.recv(Duration::from_secs(2));

    c1.close();
    let _ = id_ws.recv_until(Duration::from_secs(2), "unknown", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "unknown"
    });

    // Reconnect: NO query_command for cancel ID_2 or modify ID_3; only ID_1 is queried.
    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c2.send(&ct_announce());
    c2.send_raw(&replay_done_line()).unwrap();
    let q = c2.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    assert_eq!(q["command_id"], ID_1);
    assert!(
        c2.commands.recv_timeout(Duration::from_millis(80)).is_err(),
        "cancel and modify must NEVER be queried"
    );

    // Order is still working (accepted) -> cancel and modify MUST STAY unknown!
    c2.send(&snapshot_msg(
        "SIM-001",
        "SYN",
        ID_1,
        "O-1",
        OrderStatus::Accepted,
        "0",
        None,
        50,
    ));
    c2.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::InProgress,
        code: None,
        message: None,
    });
    let working_up = id_ws.recv_until(Duration::from_secs(2), "working", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "accepted"
    });
    assert_eq!(working_up["order"]["commands"][0]["state"], "unknown");
    assert_eq!(working_up["order"]["commands"][1]["state"], "unknown");

    // Now the order ends (filled) -> BOTH unknown cancel and modify are settled to superseded!
    c2.send(&order_event_msg(
        "SIM-001",
        "SYN",
        ID_1,
        "O-1",
        OrderEventKind::Filled,
        OrderStatus::Filled,
        "1",
        100,
    ));
    let ended_up = id_ws.recv_until(Duration::from_secs(2), "filled", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "filled"
    });
    assert_eq!(ended_up["order"]["commands"][0]["state"], "superseded");
    assert_eq!(ended_up["order"]["commands"][1]["state"], "superseded");
    let by_id = http(
        gw.addr,
        "GET",
        &format!("{SIM_BASE}/orders/{ID_1}"),
        "dev-alice",
        None,
    )
    .1["order"]
        .clone();
    assert_eq!(by_id["commands"][0]["state"], "superseded");
    assert_eq!(by_id["commands"][1]["state"], "superseded");
}

#[test]
fn external_orders_settlement_same_run_and_new_run_sim_and_ctrader() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, mut c1) = start_with_first_conn(&listener, RUN_A, &[]);

    let ext = |account: &str, symbol: &str, id: &str| EngineMessage::ExternalOrder {
        account: account.into(),
        symbol: symbol.into(),
        order_id: id.into(),
        venue_order_id: Some(format!("V-{id}")),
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
    };
    c1.send(&ext("SIM-001", "SYN", "ES-1"));
    c1.send(&ext("CT-1", "EURUSD", "EC-1"));
    wait_until(Duration::from_secs(2), "external orders listed", || {
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/external_orders"),
            "dev-alice",
            None,
        )
        .1["external_orders"]
            .as_array()
            .is_some_and(|a| a.len() == 1)
            && http(
                gw.addr,
                "GET",
                &format!("{CT_BASE}/external_orders"),
                "dev-alice",
                None,
            )
            .1["external_orders"]
                .as_array()
                .is_some_and(|a| a.len() == 1)
    });

    let sim_single_ws = WsClient::connect(
        gw.addr,
        &format!("{SIM_BASE}/external_orders/ES-1"),
        "dev-alice",
    );
    let _ = sim_single_ws.recv(Duration::from_secs(2));
    let ct_list_ws = WsClient::connect(gw.addr, &format!("{CT_BASE}/external_orders"), "dev-alice");
    let _ = ct_list_ws.recv(Duration::from_secs(2));

    // Cut -> reconnect NEW RUN_B with CT-1 link = catching_up and empty external replay.
    c1.close();
    let _ = sim_single_ws.recv_until(Duration::from_secs(2), "sim ext unknown", |m| {
        m["type"] == "external_order_update" && m["external_order"]["state"] == "unknown"
    });
    let _ = ct_list_ws.recv_until(Duration::from_secs(2), "ct ext unknown", |m| {
        m["type"] == "external_order_update" && m["external_order"]["state"] == "unknown"
    });

    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_B)).unwrap();
    c2.send(&ct_announce());
    c2.send(&EngineMessage::AccountLink {
        account: "CT-1".into(),
        state: LinkState::CatchingUp,
        connected: true,
        ts_event: 100,
    });
    c2.send_raw(&replay_done_line()).unwrap();

    // Simulated new run: ES-1 leaves list with unknown_reason = engine_restarted.
    let drop_sim = sim_single_ws.recv_until(Duration::from_secs(2), "sim ext restarted", |m| {
        m["type"] == "external_order_update"
            && m["external_order"]["state"] == "unknown"
            && m["external_order"]["unknown_reason"] == "engine_restarted"
    });
    assert_eq!(drop_sim["external_order"]["order_id"], "ES-1");
    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/external_orders"),
            "dev-alice",
            None
        )
        .1["external_orders"],
        json!([])
    );

    // cTrader new run while catching_up: EC-1 STAYS listed as unknown!
    wait_until(Duration::from_secs(2), "ct catching_up", || {
        http(
            gw.addr,
            "GET",
            &format!("{CT_BASE}/link"),
            "dev-alice",
            None,
        )
        .1["state"]
            == "catching_up"
    });
    let ct_ext = http(
        gw.addr,
        "GET",
        &format!("{CT_BASE}/external_orders"),
        "dev-alice",
        None,
    )
    .1["external_orders"]
        .clone();
    assert_eq!(ct_ext.as_array().unwrap().len(), 1);
    assert_eq!(ct_ext[0]["order_id"], "EC-1");
    assert_eq!(ct_ext[0]["state"], "unknown");

    // Once CT-1 link reports current + connected -> EC-1 leaves the list!
    c2.send(&EngineMessage::AccountLink {
        account: "CT-1".into(),
        state: LinkState::Current,
        connected: true,
        ts_event: 200,
    });
    let _ = ct_list_ws.recv_until(Duration::from_secs(2), "ct ext dropped snapshot", |m| {
        m["type"] == "snapshot" && m["external_orders"] == json!([])
    });
    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{CT_BASE}/external_orders"),
            "dev-alice",
            None
        )
        .1["external_orders"],
        json!([])
    );
}

#[test]
fn asking_blocks_ordinary_commands_accepts_panic_close_and_takes_back_loss_only_when_live() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, mut c1) = start_with_first_conn(&listener, RUN_A, &[]);

    c1.send(&EngineMessage::AccountLink {
        account: "CT-1".into(),
        state: LinkState::Current,
        connected: true,
        ts_event: 10,
    });
    c1.send(&pos_msg(
        "SIM-001",
        "SYN",
        "P-1",
        PositionEventKind::Opened,
        "1",
        None,
        10,
    ));
    c1.send(&EngineMessage::ExternalOrder {
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        order_id: "EXT-1".into(),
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
    assert_eq!(submit_sim(gw.addr, ID_1, "99.75").0, 202);
    let _ = c1.recv_cmd(Duration::from_secs(2));
    c1.send(&order_event_msg(
        "SIM-001",
        "SYN",
        ID_1,
        "O-1",
        OrderEventKind::Accepted,
        OrderStatus::Accepted,
        "0",
        20,
    ));
    wait_until(Duration::from_secs(2), "setup ready", || {
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
        .1["order"]["state"]
            == "accepted"
            && http(
                gw.addr,
                "GET",
                &format!("{CT_BASE}/link"),
                "dev-alice",
                None,
            )
            .1["state"]
                == "current"
    });

    // Open watches on SIM-001/link and CT-1/link.
    let sim_link_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/link"), "dev-alice");
    let ct_link_ws = WsClient::connect(gw.addr, &format!("{CT_BASE}/link"), "dev-alice");
    let _ = ct_link_ws.recv(Duration::from_secs(2)); // initial current

    c1.close();
    let sim_lost = sim_link_ws.recv_until(Duration::from_secs(2), "sim link lost", |m| {
        m["type"] == "link" && m["state"] == "unknown" && m["connected"] == false
    });
    assert_eq!(sim_lost["path"], SIM_PATH);
    let _ = ct_link_ws.recv_until(Duration::from_secs(2), "ct link lost", |m| {
        m["type"] == "link" && m["state"] == "unknown" && m["connected"] == false
    });

    // Reconnect: replay CT link + position + external order, omit ID_1 -> enters Asking at replay_done!
    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c2.send(&ct_announce());
    c2.send(&EngineMessage::AccountLink {
        account: "CT-1".into(),
        state: LinkState::Current,
        connected: true,
        ts_event: 200,
    });
    c2.send(&pos_msg(
        "SIM-001",
        "SYN",
        "P-1",
        PositionEventKind::Opened,
        "1",
        None,
        10,
    ));
    c2.send(&EngineMessage::ExternalOrder {
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        order_id: "EXT-1".into(),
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
    c2.send_raw(&replay_done_line()).unwrap();

    // Gateway sends query_command(ID_1) and stays in Asking until command_status arrives!
    let q = c2.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    assert_eq!(q["command_id"], ID_1);

    // While Asking: <account>/link stays unknown on BOTH accounts, and no take-back frame sent yet!
    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/link"),
            "dev-alice",
            None
        )
        .1["state"],
        "unknown"
    );
    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{CT_BASE}/link"),
            "dev-alice",
            None
        )
        .1["state"],
        "unknown"
    );
    sim_link_ws.assert_none(
        Duration::from_millis(60),
        "no sim link take-back while asking",
    );
    ct_link_ws.assert_none(
        Duration::from_millis(60),
        "no ct link take-back while asking",
    );

    // While Asking: EVERY ordinary command returns 503 and leaves NO record!
    let (st, body) = submit_sim(gw.addr, ID_2, "99.50");
    assert_eq!(
        (st, body["error"]["code"].as_str()),
        (503, Some("engine_unavailable"))
    );
    let (list_st, list_body) = http(
        gw.addr,
        "GET",
        &format!("{SIM_BASE}/orders"),
        "dev-alice",
        None,
    );
    assert_eq!(list_st, 200, "{list_body}");
    assert!(
        list_body["orders"]
            .as_array()
            .unwrap()
            .iter()
            .all(|o| o["command_id"] != ID_2),
        "503 submit while asking must leave no record: {list_body}"
    );
    let (get_st, get_body) = http(
        gw.addr,
        "GET",
        &format!("{SIM_BASE}/orders/{ID_2}"),
        "dev-alice",
        None,
    );
    assert_eq!(
        (get_st, get_body["error"]["code"].as_str()),
        (503, Some("engine_unavailable")),
        "reading an unrecorded order id while asking must return 503, never 404: {get_body}"
    );
    let close_body = json!({"op": "close", "command_id": ID_3});
    assert_eq!(
        http(
            gw.addr,
            "POST",
            &format!("{SIM_BASE}/positions/P-1"),
            "dev-alice",
            Some(&close_body.to_string()),
        )
        .0,
        503
    );
    let cancel_body = json!({"op": "cancel", "command_id": ID_4});
    assert_eq!(
        http(
            gw.addr,
            "POST",
            &format!("{SIM_BASE}/orders/{ID_1}"),
            "dev-alice",
            Some(&cancel_body.to_string()),
        )
        .0,
        503
    );
    let ext_cancel = json!({"op": "cancel", "command_id": ID_5});
    assert_eq!(
        http(
            gw.addr,
            "POST",
            &format!("{SIM_BASE}/external_orders/EXT-1"),
            "dev-alice",
            Some(&ext_cancel.to_string()),
        )
        .0,
        503
    );
    let set_body =
        json!({"op": "set", "command_id": ID_6, "settings": {"warnings_confirm": "off"}});
    assert_eq!(
        http(
            gw.addr,
            "POST",
            &format!("{SIM_BASE}/settings"),
            "dev-alice",
            Some(&set_body.to_string()),
        )
        .0,
        503
    );
    assert!(c2.assert_no_forbidden(Duration::from_millis(40)).is_empty());

    // While Asking: panic_close IS ACCEPTED right away!
    let addr = gw.addr;
    let clx_thread = std::thread::spawn(move || {
        let body = json!({"op": "panic_close", "command_id": ID_7});
        http(addr, "POST", SIM_BASE, "dev-alice", Some(&body.to_string()))
    });
    let clx_cmd = c2.recv_cmd(Duration::from_secs(2));
    assert_eq!(clx_cmd["type"], "panic_close");
    assert_eq!(clx_cmd["command_id"], ID_7);
    c2.send(&EngineMessage::ClxSummary {
        command_id: ID_7.into(),
        results: vec![],
        incomplete_accounts: vec![],
        last: true,
    });
    let (clx_st, clx_body) = clx_thread.join().unwrap();
    assert_eq!(clx_st, 200, "{clx_body}");
    assert_eq!(clx_body["complete"], true);

    // Still Asking until command_status(ID_1) arrives!
    assert_eq!(submit_sim(gw.addr, ID_2, "99.50").0, 503);

    // Now answer ID_1 -> link transitions to Live!
    c2.send(&snapshot_msg(
        "SIM-001",
        "SYN",
        ID_1,
        "O-1",
        OrderStatus::Filled,
        "1",
        None,
        250,
    ));
    c2.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::Done,
        code: None,
        message: None,
    });

    // Open watches take back the loss NOW: simulated gets nulls, cTrader gets current!
    let sim_takeback = sim_link_ws.recv_until(Duration::from_secs(2), "sim link nulls", |m| {
        m["type"] == "link" && m["state"].is_null()
    });
    assert_eq!(
        sim_takeback,
        json!({"type": "link", "path": SIM_PATH, "state": null, "connected": null, "ts_event": null})
    );
    let ct_takeback = ct_link_ws.recv_until(Duration::from_secs(2), "ct link current", |m| {
        m["type"] == "link" && m["state"] == "current" && m["connected"] == true
    });
    assert_eq!(ct_takeback["path"], CT_PATH);
    assert_eq!(ct_takeback["ts_event"], 200);

    // Read of SIM-001/link answers 404, and a new watch starts with no message.
    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/link"),
            "dev-alice",
            None
        )
        .0,
        404
    );
    let new_sim_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/link"), "dev-alice");
    new_sim_ws.assert_none(
        Duration::from_millis(80),
        "new sim link watch must start silent",
    );

    // The command_id ID_2 that was refused with 503 while asking was NOT reserved and now succeeds!
    assert_eq!(submit_sim(gw.addr, ID_2, "99.50").0, 202);
    let sub2 = c2.recv_cmd(Duration::from_secs(2));
    assert_eq!(sub2["type"], "submit_order");
    assert_eq!(sub2["command_id"], ID_2);
}

#[test]
fn answer_applied_atomically_with_live_fill_in_between() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, c1) = start_with_first_conn(&listener, RUN_A, &[]);

    assert_eq!(submit_sim(gw.addr, ID_1, "99.75").0, 202);
    assert_eq!(submit_sim(gw.addr, ID_2, "99.50").0, 202);
    let _ = c1.recv_cmd(Duration::from_secs(2));
    let _ = c1.recv_cmd(Duration::from_secs(2));

    let id1_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders/{ID_1}"), "dev-alice");
    let _ = id1_ws.recv(Duration::from_secs(2));
    let id2_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders/{ID_2}"), "dev-alice");
    let _ = id2_ws.recv(Duration::from_secs(2));

    c1.close();
    let _ = id1_ws.recv_until(Duration::from_secs(2), "id1 unknown", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "unknown"
    });
    let _ = id2_ws.recv_until(Duration::from_secs(2), "id2 unknown", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "unknown"
    });

    // Reconnect: replay ID_2 as Accepted so only ID_1 is queried.
    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c2.send(&ct_announce());
    c2.send(&snapshot_msg(
        "SIM-001",
        "SYN",
        ID_2,
        "O-2",
        OrderStatus::Accepted,
        "0",
        None,
        50,
    ));
    c2.send_raw(&replay_done_line()).unwrap();
    let _ = id2_ws.recv_until(Duration::from_secs(2), "id2 accepted", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "accepted"
    });

    let q = c2.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    assert_eq!(q["command_id"], ID_1);

    // Send first part of ID_1's answer (OrderSnapshot Accepted), WITHOUT CommandStatus yet.
    c2.send(&snapshot_msg(
        "SIM-001",
        "SYN",
        ID_1,
        "O-1",
        OrderStatus::Accepted,
        "0",
        None,
        100,
    ));
    // Live fill for ID_2 AND live fill for ID_1 arrive BEFORE CommandStatus(ID_1)!
    c2.send(&order_event_msg(
        "SIM-001",
        "SYN",
        ID_2,
        "O-2",
        OrderEventKind::Filled,
        OrderStatus::Filled,
        "1",
        105,
    ));
    c2.send(&order_event_msg(
        "SIM-001",
        "SYN",
        ID_1,
        "O-1",
        OrderEventKind::Filled,
        OrderStatus::Filled,
        "1",
        106,
    ));

    // ID_2 (not being queried) sees its live fill right away!
    let _ = id2_ws.recv_until(Duration::from_secs(2), "id2 live fill", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "filled"
    });

    // ID_1 MUST STILL be unknown to readers and watchers until CommandStatus(ID_1) arrives!
    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/orders/{ID_1}"),
            "dev-alice",
            None
        )
        .1["order"]["state"],
        "unknown",
        "reader must not see partial answer before command_status"
    );
    id1_ws.assert_none(
        Duration::from_millis(60),
        "watcher must not see partial answer",
    );

    // Now send CommandStatus(ID_1, InProgress) -> whole answer + interleaved live fill applied together!
    c2.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::InProgress,
        code: None,
        message: None,
    });
    let up = id1_ws.recv(Duration::from_secs(2));
    assert_eq!(up["type"], "order_update");
    assert_eq!(
        up["order"]["state"], "filled",
        "watcher must jump directly to final state: {up}"
    );
    assert_eq!(up["order"]["fills"].as_array().unwrap().len(), 1);
    id1_ws.assert_none(
        Duration::from_millis(60),
        "only one publish for whole answer",
    );
}

#[test]
fn reversal_first_leg_filled_second_pending_applied_whole() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, mut c1) = start_with_first_conn(&listener, RUN_A, &[]);

    c1.send(&netting_settings("SIM-001"));
    // Submit a market reversal intent ID_1 (no plan received before link loss).
    let body = json!({
        "op": "submit",
        "command_id": ID_1,
        "instrument": "cfd/SYN",
        "side": "sell",
        "order_type": "market",
        "quantity": "3",
    });
    assert_eq!(
        http(
            gw.addr,
            "POST",
            &format!("{SIM_BASE}/orders"),
            "dev-alice",
            Some(&body.to_string()),
        )
        .0,
        202
    );
    let _ = c1.recv_cmd(Duration::from_secs(2));

    let id_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders/{ID_1}"), "dev-alice");
    let _ = id_ws.recv(Duration::from_secs(2));

    c1.close();
    let _ = id_ws.recv_until(Duration::from_secs(2), "unknown", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "unknown"
    });

    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c2.send(&ct_announce());
    c2.send(&netting_settings("SIM-001"));
    c2.send_raw(&replay_done_line()).unwrap();
    let q = c2.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    assert_eq!(q["command_id"], ID_1);

    // Send plan (2 legs: close L1 + entry L2), then L1 filled, then L2 accepted (pending), WITHOUT CommandStatus yet!
    c2.send(&EngineMessage::NettingPlan {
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
    c2.send(&EngineMessage::OrderSnapshot {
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
    c2.send(&EngineMessage::OrderSnapshot {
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

    // Before CommandStatus: still unknown, no plan visible!
    let before = http(
        gw.addr,
        "GET",
        &format!("{SIM_BASE}/orders/{ID_1}"),
        "dev-alice",
        None,
    )
    .1["order"]
        .clone();
    assert_eq!(before["state"], "unknown");
    assert!(before.get("netting").is_none());
    id_ws.assert_none(
        Duration::from_millis(60),
        "no partial reversal before command_status",
    );

    // Now CommandStatus arrives -> applied whole: state is working (first leg filled NEVER ended the record!).
    c2.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::InProgress,
        code: None,
        message: None,
    });
    let up = id_ws.recv(Duration::from_secs(2));
    assert_eq!(up["order"]["state"], "working", "{up}");
    assert_eq!(up["order"]["netting"]["status"], "working");
    assert_eq!(up["order"]["netting"]["legs"][0]["status"], "filled");
    assert_eq!(up["order"]["netting"]["legs"][1]["status"], "accepted");
    assert_eq!(up["order"]["filled_quantity"], "2");
    assert_eq!(up["order"]["late"], true);
    id_ws.assert_none(
        Duration::from_millis(60),
        "single update for whole reversal answer",
    );
}

#[test]
fn asking_timeout_3s_one_of_two_answered_and_second_arrives_later() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, c1) = start_with_first_conn(&listener, RUN_A, &[]);

    assert_eq!(submit_sim(gw.addr, ID_1, "99.75").0, 202);
    assert_eq!(submit_sim(gw.addr, ID_2, "99.50").0, 202);
    let _ = c1.recv_cmd(Duration::from_secs(2));
    let _ = c1.recv_cmd(Duration::from_secs(2));

    let id2_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders/{ID_2}"), "dev-alice");
    let _ = id2_ws.recv(Duration::from_secs(2));
    let sim_link_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/link"), "dev-alice");

    c1.close();
    let _ = id2_ws.recv_until(Duration::from_secs(2), "id2 unknown", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "unknown"
    });
    let _ = sim_link_ws.recv_until(Duration::from_secs(2), "link lost", |m| {
        m["type"] == "link" && m["state"] == "unknown"
    });

    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c2.send(&ct_announce());
    c2.send_raw(&replay_done_line()).unwrap();
    let q1 = c2.recv_cmd(Duration::from_secs(2));
    let q2 = c2.recv_cmd(Duration::from_secs(2));
    assert_eq!(q1["type"], "query_command");
    assert_eq!(q2["type"], "query_command");

    // Answer only ID_1 immediately.
    let started_asking = Instant::now();
    c2.send(&snapshot_msg(
        "SIM-001",
        "SYN",
        ID_1,
        "O-1",
        OrderStatus::Filled,
        "1",
        None,
        100,
    ));
    c2.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::Done,
        code: None,
        message: None,
    });
    wait_until(Duration::from_secs(2), "id1 filled", || {
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
        .1["order"]["state"]
            == "filled"
    });

    // Still Asking (ID_2 unanswered): ordinary commands get 503 and link is unknown!
    assert_eq!(submit_sim(gw.addr, ID_3, "99.00").0, 503);
    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/link"),
            "dev-alice",
            None
        )
        .1["state"],
        "unknown"
    );

    // Wait for the 3 s asking limit -> becomes Live!
    let takeback = sim_link_ws.recv_until(Duration::from_secs(5), "link nulls after 3s", |m| {
        m["type"] == "link" && m["state"].is_null()
    });
    let elapsed = started_asking.elapsed();
    assert!(
        elapsed >= Duration::from_millis(2800),
        "asking timeout fired too early: {elapsed:?}"
    );
    assert_eq!(takeback["connected"], Value::Null);

    // ID_2 is still unknown, and ordinary commands now succeed!
    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/orders/{ID_2}"),
            "dev-alice",
            None
        )
        .1["order"]["state"],
        "unknown"
    );
    assert_eq!(submit_sim(gw.addr, ID_3, "99.00").0, 202);
    let sub3 = c2.recv_cmd(Duration::from_secs(2));
    assert_eq!(sub3["command_id"], ID_3);

    // Now the late answer for ID_2 arrives on the SAME connection -> STILL APPLIED!
    c2.send(&snapshot_msg(
        "SIM-001",
        "SYN",
        ID_2,
        "O-2",
        OrderStatus::Filled,
        "1",
        None,
        200,
    ));
    c2.send(&EngineMessage::CommandStatus {
        command_id: ID_2.into(),
        account: "SIM-001".into(),
        state: CommandState::Done,
        code: None,
        message: None,
    });
    let late_up = id2_ws.recv_until(Duration::from_secs(2), "id2 late answer applied", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "filled"
    });
    assert_eq!(late_up["order"]["late"], true);
    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/orders/{ID_2}"),
            "dev-alice",
            None
        )
        .1["order"]["state"],
        "filled"
    );
}

#[test]
fn link_lost_in_middle_of_answer_drops_half_answer_and_next_connection_asks_again() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, c1) = start_with_first_conn(&listener, RUN_A, &[]);

    assert_eq!(submit_sim(gw.addr, ID_1, "99.75").0, 202);
    let _ = c1.recv_cmd(Duration::from_secs(2));
    let id_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders/{ID_1}"), "dev-alice");
    let _ = id_ws.recv(Duration::from_secs(2));

    c1.close();
    let _ = id_ws.recv_until(Duration::from_secs(2), "unknown", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "unknown"
    });

    // Reconnect 1: send OrderSnapshot(Filled) WITHOUT CommandStatus, then cut the link!
    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c2.send(&ct_announce());
    c2.send_raw(&replay_done_line()).unwrap();
    let q1 = c2.recv_cmd(Duration::from_secs(2));
    assert_eq!(q1["type"], "query_command");
    assert_eq!(q1["command_id"], ID_1);
    c2.send(&snapshot_msg(
        "SIM-001",
        "SYN",
        ID_1,
        "O-1",
        OrderStatus::Filled,
        "1",
        None,
        100,
    ));
    std::thread::sleep(Duration::from_millis(50));
    c2.close();

    // Half answer was dropped: order stays unknown!
    id_ws.assert_none(
        Duration::from_millis(80),
        "half answer must never be published",
    );
    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/orders/{ID_1}"),
            "dev-alice",
            None
        )
        .1["order"]["state"],
        "unknown"
    );

    // Reconnect 2: asks again and receives the full answer (say Canceled, proving old half-answer Filled was dropped!).
    let mut c3 = accept_conn(&listener, Duration::from_secs(3));
    c3.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c3.send(&ct_announce());
    c3.send_raw(&replay_done_line()).unwrap();
    let q2 = c3.recv_cmd(Duration::from_secs(2));
    assert_eq!(q2["type"], "query_command");
    assert_eq!(q2["command_id"], ID_1);
    c3.send(&snapshot_msg(
        "SIM-001",
        "SYN",
        ID_1,
        "O-1",
        OrderStatus::Canceled,
        "0",
        None,
        120,
    ));
    c3.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::Done,
        code: None,
        message: None,
    });
    let up = id_ws.recv_until(Duration::from_secs(2), "canceled", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "canceled"
    });
    assert_eq!(up["order"]["state"], "canceled");
    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/orders/{ID_1}"),
            "dev-alice",
            None
        )
        .1["order"]["state"],
        "canceled"
    );
}

#[test]
fn two_reconnections_in_a_row_second_with_new_run_id() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, mut c1) = start_with_first_conn(&listener, RUN_A, &[]);

    c1.send(&pos_msg(
        "SIM-001",
        "SYN",
        "P-1",
        PositionEventKind::Opened,
        "1",
        None,
        10,
    ));
    assert_eq!(submit_sim(gw.addr, ID_1, "99.75").0, 202);
    let _ = c1.recv_cmd(Duration::from_secs(2));
    c1.send(&order_event_msg(
        "SIM-001",
        "SYN",
        ID_1,
        "O-1",
        OrderEventKind::Accepted,
        OrderStatus::Accepted,
        "0",
        20,
    ));
    assert_eq!(submit_ct(gw.addr, ID_2, "1.10000").0, 202);
    let _ = c1.recv_cmd(Duration::from_secs(2));
    c1.send(&order_event_msg(
        "CT-1",
        "EURUSD",
        ID_2,
        "CO-2",
        OrderEventKind::Accepted,
        OrderStatus::Accepted,
        "0",
        21,
    ));
    wait_until(Duration::from_secs(2), "initial state ready", || {
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
        .1["order"]["state"]
            == "accepted"
            && http(
                gw.addr,
                "GET",
                &format!("{CT_BASE}/orders/{ID_2}"),
                "dev-alice",
                None,
            )
            .1["order"]["state"]
                == "accepted"
    });

    // Reconnection 1: SAME RUN_A (replays P-1, answers ID_1 & ID_2 in_progress).
    c1.close();
    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c2.send(&ct_announce());
    c2.send(&pos_msg(
        "SIM-001",
        "SYN",
        "P-1",
        PositionEventKind::Opened,
        "1",
        None,
        10,
    ));
    c2.send_raw(&replay_done_line()).unwrap();
    for _ in 0..2 {
        let q = c2.recv_cmd(Duration::from_secs(2));
        assert_eq!(q["type"], "query_command");
        let cid = q["command_id"].as_str().unwrap().to_owned();
        if cid == ID_1 {
            c2.send(&snapshot_msg(
                "SIM-001",
                "SYN",
                ID_1,
                "O-1",
                OrderStatus::Accepted,
                "0",
                None,
                50,
            ));
            c2.send(&EngineMessage::CommandStatus {
                command_id: ID_1.into(),
                account: "SIM-001".into(),
                state: CommandState::InProgress,
                code: None,
                message: None,
            });
        } else {
            c2.send(&snapshot_msg(
                "CT-1",
                "EURUSD",
                ID_2,
                "CO-2",
                OrderStatus::Accepted,
                "0",
                None,
                51,
            ));
            c2.send(&EngineMessage::CommandStatus {
                command_id: ID_2.into(),
                account: "CT-1".into(),
                state: CommandState::InProgress,
                code: None,
                message: None,
            });
        }
    }
    wait_until(Duration::from_secs(2), "restored on run A", || {
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
        .1["order"]["state"]
            == "accepted"
            && http(
                gw.addr,
                "GET",
                &format!("{CT_BASE}/orders/{ID_2}"),
                "dev-alice",
                None,
            )
            .1["order"]["state"]
                == "accepted"
    });
    assert!(c2.assert_no_forbidden(Duration::from_millis(50)).is_empty());

    // Reconnection 2: NEW RUN_B (empty replay, not_received for both).
    c2.close();
    let mut c3 = accept_conn(&listener, Duration::from_secs(3));
    c3.send_raw(&hello_line(&good, RUN_B)).unwrap();
    c3.send(&ct_announce());
    c3.send_raw(&replay_done_line()).unwrap();
    for _ in 0..2 {
        let q = c3.recv_cmd(Duration::from_secs(2));
        assert_eq!(q["type"], "query_command");
        c3.send(&EngineMessage::CommandStatus {
            command_id: q["command_id"].as_str().unwrap().into(),
            account: q["account"].as_str().unwrap().into(),
            state: CommandState::NotReceived,
            code: None,
            message: None,
        });
    }
    wait_until(Duration::from_secs(2), "settled on run B", || {
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/orders"),
            "dev-alice",
            None,
        )
        .1["orders"]
            == json!([])
    });
    // SIM-001 order & position left the list with engine_restarted; order still read by id.
    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/positions"),
            "dev-alice",
            None
        )
        .1["positions"],
        json!([])
    );
    let o1 = http(
        gw.addr,
        "GET",
        &format!("{SIM_BASE}/orders/{ID_1}"),
        "dev-alice",
        None,
    )
    .1["order"]
        .clone();
    assert_eq!(o1["state"], "unknown");
    assert_eq!(o1["unknown_reason"], "engine_restarted");
    // CT-1 order stayed listed as unknown.
    let ct_orders = http(
        gw.addr,
        "GET",
        &format!("{CT_BASE}/orders"),
        "dev-alice",
        None,
    )
    .1["orders"]
        .clone();
    assert_eq!(ct_orders.as_array().unwrap().len(), 1);
    assert_eq!(ct_orders[0]["command_id"], ID_2);
    assert_eq!(ct_orders[0]["state"], "unknown");
    // Zero trading/mutating commands written by either reconnection!
    assert!(c3.assert_no_forbidden(Duration::from_millis(80)).is_empty());
    let _ = ID_8;
}

#[tokio::test]
async fn build_keeps_full_wait_cause_when_final_attempt_is_cut_short() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("short.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let hello = hello_line(&good, RUN_A);

    let server = tokio::spawn(async move {
        use tokio::io::AsyncWriteExt;
        // Attempt 1: sends hello + oversized line -> real cause ("exceeds").
        let (mut s1, _) = listener.accept().await.unwrap();
        let mut oversized = "a".repeat(tickbrew_proto::MAX_LINE_BYTES + 16);
        oversized.push('\n');
        let _ = s1.write_all(format!("{hello}\n").as_bytes()).await;
        let _ = s1.write_all(oversized.as_bytes()).await;
        drop(s1);

        // Attempt 2: connects when less than hello_timeout remains and stays completely silent.
        if let Ok((s2, _)) = listener.accept().await {
            tokio::time::sleep(Duration::from_secs(5)).await;
            drop(s2);
        }
    });

    let mut cfg = Config::dev(socket);
    cfg.timing = LinkTiming {
        connect_timeout: Duration::from_millis(120),
        hello_timeout: Duration::from_millis(500),
        retry_interval: Duration::from_millis(20),
        ping_interval: Duration::from_secs(60),
        idle_timeout: Duration::from_secs(60),
    };
    let err = tickbrew_gateway::build(cfg).await.unwrap_err();
    server.abort();
    let full = format!("{err:#}");
    assert!(
        full.contains("exceeds"),
        "build must keep the cause of the last attempt that had its full wait, not short hello timeout: {full}"
    );
    assert!(
        !full.contains("engine did not send hello"),
        "truncated final attempt must not overwrite real cause: {full}"
    );
}

#[tokio::test]
async fn replay_done_while_draining_after_write_failure_reports_accurate_cause() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("drain.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let hello = hello_line(&good, RUN_A);
    let done = replay_done_line();

    let server = tokio::spawn(async move {
        use tokio::io::AsyncWriteExt;
        while let Ok((stream, _)) = listener.accept().await {
            let hello = hello.clone();
            let done = done.clone();
            tokio::spawn(async move {
                let std_stream = stream.into_std().unwrap();
                // Shut down server's read half so Gateway's ping write fails with EPIPE/BrokenPipe.
                let _ = std_stream.shutdown(std::net::Shutdown::Read);
                let mut stream = tokio::net::UnixStream::from_std(std_stream).unwrap();
                let _ = stream.write_all(format!("{hello}\n").as_bytes()).await;
                // Keep sending lines faster than DRAIN_QUIET (20 ms) across ping_interval (15 ms)
                // so the ping write fails and enters drain mode, then deliver replay_done while draining.
                for nonce in 1..=6u64 {
                    tokio::time::sleep(Duration::from_millis(6)).await;
                    let pong = encode_engine(&EngineMessage::Pong { nonce }).unwrap();
                    let _ = stream.write_all(format!("{pong}\n").as_bytes()).await;
                }
                let _ = stream.write_all(format!("{done}\n").as_bytes()).await;
                tokio::time::sleep(Duration::from_millis(80)).await;
                drop(stream);
            });
        }
    });

    let mut cfg = Config::dev(socket);
    cfg.timing = LinkTiming {
        connect_timeout: Duration::from_millis(220),
        hello_timeout: Duration::from_millis(100),
        retry_interval: Duration::from_millis(50),
        ping_interval: Duration::from_millis(15),
        idle_timeout: Duration::from_secs(60),
    };
    let err = tickbrew_gateway::build(cfg).await.unwrap_err();
    server.abort();
    let full = format!("{err:#}");
    assert!(
        !full.contains("writing to the engine failed before replay_done"),
        "replay_done received while draining must not claim failure happened before replay_done: {full}"
    );
    assert!(
        full.contains("replay_done") && full.contains("draining"),
        "error must explain that replay_done arrived while draining after write failure: {full}"
    );
}

#[test]
fn half_command_status_across_asking_deadline_is_applied() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, c1) = start_with_first_conn(&listener, RUN_A, &[]);

    assert_eq!(submit_sim(gw.addr, ID_1, "99.75").0, 202);
    let _ = c1.recv_cmd(Duration::from_secs(2));
    let id1_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders/{ID_1}"), "dev-alice");
    let _ = id1_ws.recv(Duration::from_secs(2));

    c1.close();
    let _ = id1_ws.recv_until(Duration::from_secs(2), "id1 unknown", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "unknown"
    });

    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c2.send(&ct_announce());
    c2.send_raw(&replay_done_line()).unwrap();

    let q = c2.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    assert_eq!(q["command_id"], ID_1);

    // Send the snapshot and only the FIRST HALF of the command_status line before the 3 s asking
    // deadline expires.
    c2.send(&snapshot_msg(
        "SIM-001",
        "SYN",
        ID_1,
        "O-1",
        OrderStatus::Filled,
        "1",
        Some("99.75"),
        100,
    ));
    let status_line = encode_engine(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::Done,
        code: None,
        message: None,
    })
    .unwrap();
    let (first_half, second_half) = status_line.split_at(status_line.len() / 2);
    c2.send_bytes(first_half.as_bytes()).unwrap();

    // Wait for the 3 s asking timeout to pass (Gateway transitions to live and accepts ID_2).
    wait_until(Duration::from_secs(5), "asking timeout passes", || {
        submit_sim(gw.addr, ID_2, "99.50").0 == 202
    });
    let _ = c2.recv_cmd(Duration::from_secs(2));
    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/orders/{ID_1}"),
            "dev-alice",
            None
        )
        .1["order"]["state"],
        "unknown"
    );

    // Write the SECOND HALF of command_status + newline after the 3 s asking deadline.
    c2.send_bytes(format!("{second_half}\n").as_bytes())
        .unwrap();

    let up = id1_ws.recv_until(
        Duration::from_secs(2),
        "split command_status applied after asking deadline",
        |m| m["type"] == "order_update" && m["order"]["state"] == "filled",
    );
    assert_eq!(up["order"]["state"], "filled");
    assert_eq!(up["order"]["late"], true);
}

#[test]
fn restarted_cut_plan_without_plan_one_and_several_snapshots() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, mut c1) = start_with_first_conn(&listener, RUN_A, &[]);

    c1.send(&netting_settings("SIM-001"));
    for id in [ID_1, ID_2, ID_3] {
        let body = json!({
            "op": "submit",
            "command_id": id,
            "instrument": "cfd/SYN",
            "side": "sell",
            "order_type": "market",
            "quantity": "3",
        });
        assert_eq!(
            http(
                gw.addr,
                "POST",
                &format!("{SIM_BASE}/orders"),
                "dev-alice",
                Some(&body.to_string()),
            )
            .0,
            202
        );
        let _ = c1.recv_cmd(Duration::from_secs(2));
    }

    let ws1 = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders/{ID_1}"), "dev-alice");
    let _ = ws1.recv(Duration::from_secs(2));
    let ws2 = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders/{ID_2}"), "dev-alice");
    let _ = ws2.recv(Duration::from_secs(2));
    let ws3 = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders/{ID_3}"), "dev-alice");
    let _ = ws3.recv(Duration::from_secs(2));

    c1.close();
    for ws in [&ws1, &ws2, &ws3] {
        let _ = ws.recv_until(Duration::from_secs(2), "unknown", |m| {
            m["type"] == "order_update" && m["order"]["state"] == "unknown"
        });
    }

    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_B)).unwrap();
    c2.send(&ct_announce());
    c2.send(&netting_settings("SIM-001"));
    c2.send_raw(&replay_done_line()).unwrap();

    let stop_reason = "engine restarted before every leg was sent";

    // ID_1: 1 filled snapshot, no plan, stopped netting_status with empty legs, command_status done.
    let q1 = c2.recv_cmd(Duration::from_secs(2));
    assert_eq!(q1["command_id"], ID_1);
    c2.send(&EngineMessage::OrderSnapshot {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        client_order_id: "O-1".into(),
        venue_order_id: Some("V-1".into()),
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
    c2.send(&EngineMessage::NettingStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        legs: Vec::new(),
        stopped: Some(stop_reason.into()),
        ts_event: 102,
    });
    c2.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::Done,
        code: None,
        message: None,
    });

    // ID_2: 1 open snapshot, no plan, stopped netting_status, command_status in_progress; ends
    // incomplete only once the known order fills.
    let q2 = c2.recv_cmd(Duration::from_secs(2));
    assert_eq!(q2["command_id"], ID_2);
    c2.send(&EngineMessage::OrderSnapshot {
        command_id: ID_2.into(),
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        client_order_id: "O-2".into(),
        venue_order_id: Some("V-2".into()),
        side: Side::Sell,
        order_type: OrderType::Market,
        quantity: "2".into(),
        price: None,
        trigger_price: None,
        status: OrderStatus::Accepted,
        filled_qty: "0".into(),
        avg_px: None,
        custody: Custody::Venue,
        stop_in_market: None,
        reduce_only: true,
        closes_position: Some("P-2".into()),
        reason: None,
        ts_event: 201,
        ts_init: 201,
    });
    c2.send(&EngineMessage::NettingStatus {
        command_id: ID_2.into(),
        account: "SIM-001".into(),
        legs: Vec::new(),
        stopped: Some(stop_reason.into()),
        ts_event: 202,
    });
    c2.send(&EngineMessage::CommandStatus {
        command_id: ID_2.into(),
        account: "SIM-001".into(),
        state: CommandState::InProgress,
        code: None,
        message: None,
    });

    // ID_3: several (2) filled snapshots, no plan, stopped netting_status with empty legs, done.
    let q3 = c2.recv_cmd(Duration::from_secs(2));
    assert_eq!(q3["command_id"], ID_3);
    for (cid, pos, ts) in [("O-3a", "P-3a", 301), ("O-3b", "P-3b", 302)] {
        c2.send(&EngineMessage::OrderSnapshot {
            command_id: ID_3.into(),
            account: "SIM-001".into(),
            symbol: "SYN".into(),
            client_order_id: cid.into(),
            venue_order_id: Some(format!("V-{cid}")),
            side: Side::Sell,
            order_type: OrderType::Market,
            quantity: "1".into(),
            price: None,
            trigger_price: None,
            status: OrderStatus::Filled,
            filled_qty: "1".into(),
            avg_px: Some("100.00".into()),
            custody: Custody::Venue,
            stop_in_market: None,
            reduce_only: true,
            closes_position: Some(pos.into()),
            reason: None,
            ts_event: ts,
            ts_init: ts,
        });
    }
    c2.send(&EngineMessage::NettingStatus {
        command_id: ID_3.into(),
        account: "SIM-001".into(),
        legs: Vec::new(),
        stopped: Some(stop_reason.into()),
        ts_event: 303,
    });
    c2.send(&EngineMessage::CommandStatus {
        command_id: ID_3.into(),
        account: "SIM-001".into(),
        state: CommandState::Done,
        code: None,
        message: None,
    });

    // ID_1 (1 snapshot, done) ends incomplete with no fabricated plan and stopped reason preserved.
    let up1 = ws1.recv(Duration::from_secs(2));
    assert_eq!(up1["order"]["state"], "incomplete", "{up1}");
    assert_eq!(up1["order"]["netting"]["status"], "incomplete", "{up1}");
    assert!(up1["order"]["netting"]["plan"].is_null(), "{up1}");
    assert_eq!(up1["order"]["netting"]["stopped"], stop_reason, "{up1}");
    assert_eq!(up1["order"]["netting"]["legs"].as_array().unwrap().len(), 1);
    assert_eq!(up1["order"]["netting"]["legs"][0]["status"], "filled");

    // ID_2 (1 snapshot, still open) stays working until O-2 fills, then ends incomplete.
    let up2 = ws2.recv(Duration::from_secs(2));
    assert_eq!(up2["order"]["state"], "working", "{up2}");
    assert!(up2["order"]["netting"]["plan"].is_null(), "{up2}");
    assert_eq!(up2["order"]["netting"]["stopped"], stop_reason, "{up2}");
    c2.send(&order_event_msg(
        "SIM-001",
        "SYN",
        ID_2,
        "O-2",
        OrderEventKind::Filled,
        OrderStatus::Filled,
        "2",
        205,
    ));
    let up2_done = ws2.recv_until(Duration::from_secs(2), "id2 incomplete", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "incomplete"
    });
    assert_eq!(up2_done["order"]["netting"]["status"], "incomplete");
    assert!(up2_done["order"]["netting"]["plan"].is_null());
    assert_eq!(up2_done["order"]["netting"]["stopped"], stop_reason);

    // ID_3 (2 snapshots, done) ends incomplete with no fabricated plan and stopped reason preserved.
    let up3 = ws3.recv(Duration::from_secs(2));
    assert_eq!(up3["order"]["state"], "incomplete", "{up3}");
    assert_eq!(up3["order"]["netting"]["status"], "incomplete", "{up3}");
    assert!(up3["order"]["netting"]["plan"].is_null(), "{up3}");
    assert_eq!(up3["order"]["netting"]["stopped"], stop_reason, "{up3}");
    assert_eq!(up3["order"]["netting"]["legs"].as_array().unwrap().len(), 2);
}

#[test]
fn restarted_cut_plan_with_existing_plan_one_and_several_snapshots() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, mut c1) = start_with_first_conn(&listener, RUN_A, &[]);

    c1.send(&netting_settings("SIM-001"));
    for id in [ID_1, ID_2] {
        let body = json!({
            "op": "submit",
            "command_id": id,
            "instrument": "cfd/SYN",
            "side": "sell",
            "order_type": "market",
            "quantity": "3",
        });
        assert_eq!(
            http(
                gw.addr,
                "POST",
                &format!("{SIM_BASE}/orders"),
                "dev-alice",
                Some(&body.to_string()),
            )
            .0,
            202
        );
        let _ = c1.recv_cmd(Duration::from_secs(2));
    }

    // ID_1 has a 2-leg plan [L-1, L-2]; only L-1 was accepted before link loss.
    c1.send(&EngineMessage::NettingPlan {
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
        ts_event: 50,
    });
    c1.send(&order_event_msg(
        "SIM-001",
        "SYN",
        ID_1,
        "L-1",
        OrderEventKind::Accepted,
        OrderStatus::Accepted,
        "0",
        51,
    ));

    // ID_2 has a 3-leg plan [M-1, M-2, M-3]; M-1 and M-2 were accepted before link loss.
    c1.send(&EngineMessage::NettingPlan {
        command_id: ID_2.into(),
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        virtual_id: "virtual-SYN".into(),
        origin: "submit".into(),
        side: Some(Side::Sell),
        quantity: "3".into(),
        legs: vec![
            NettingLeg {
                client_order_id: "M-1".into(),
                kind: NettingLegKind::Close,
                side: Side::Sell,
                position_id: Some("P-2".into()),
                quantity: "1".into(),
                after_closes: false,
            },
            NettingLeg {
                client_order_id: "M-2".into(),
                kind: NettingLegKind::Close,
                side: Side::Sell,
                position_id: Some("P-3".into()),
                quantity: "1".into(),
                after_closes: false,
            },
            NettingLeg {
                client_order_id: "M-3".into(),
                kind: NettingLegKind::Entry,
                side: Side::Sell,
                position_id: None,
                quantity: "1".into(),
                after_closes: true,
            },
        ],
        cut: None,
        last: true,
        ts_event: 60,
    });
    c1.send(&order_event_msg(
        "SIM-001",
        "SYN",
        ID_2,
        "M-1",
        OrderEventKind::Filled,
        OrderStatus::Filled,
        "1",
        61,
    ));
    c1.send(&order_event_msg(
        "SIM-001",
        "SYN",
        ID_2,
        "M-2",
        OrderEventKind::Accepted,
        OrderStatus::Accepted,
        "0",
        62,
    ));

    wait_until(Duration::from_secs(2), "both plans working", || {
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
        .1["order"]["state"]
            == "working"
            && http(
                gw.addr,
                "GET",
                &format!("{SIM_BASE}/orders/{ID_2}"),
                "dev-alice",
                None,
            )
            .1["order"]["state"]
                == "working"
    });

    let ws1 = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders/{ID_1}"), "dev-alice");
    let _ = ws1.recv(Duration::from_secs(2));
    let ws2 = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders/{ID_2}"), "dev-alice");
    let _ = ws2.recv(Duration::from_secs(2));

    c1.close();
    for ws in [&ws1, &ws2] {
        let _ = ws.recv_until(Duration::from_secs(2), "unknown", |m| {
            m["type"] == "order_update" && m["order"]["state"] == "unknown"
        });
    }

    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_B)).unwrap();
    c2.send(&ct_announce());
    c2.send(&netting_settings("SIM-001"));
    c2.send_raw(&replay_done_line()).unwrap();

    let stop_reason = "engine restarted before every leg was sent";

    // ID_1: 1 snapshot (L-1 filled), no plan, stopped netting_status with empty legs, done ->
    // absent leg L-2 must become not_sent and record must end incomplete.
    let q1 = c2.recv_cmd(Duration::from_secs(2));
    assert_eq!(q1["command_id"], ID_1);
    c2.send(&EngineMessage::OrderSnapshot {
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
    c2.send(&EngineMessage::NettingStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        legs: Vec::new(),
        stopped: Some(stop_reason.into()),
        ts_event: 102,
    });
    c2.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::Done,
        code: None,
        message: None,
    });

    // ID_2: 2 snapshots (M-1 and M-2 filled), no plan, stopped netting_status with empty legs,
    // done -> absent leg M-3 must become not_sent and record must end incomplete.
    let q2 = c2.recv_cmd(Duration::from_secs(2));
    assert_eq!(q2["command_id"], ID_2);
    for (cid, pos, ts) in [("M-1", "P-2", 201), ("M-2", "P-3", 202)] {
        c2.send(&EngineMessage::OrderSnapshot {
            command_id: ID_2.into(),
            account: "SIM-001".into(),
            symbol: "SYN".into(),
            client_order_id: cid.into(),
            venue_order_id: Some(format!("V-{cid}")),
            side: Side::Sell,
            order_type: OrderType::Market,
            quantity: "1".into(),
            price: None,
            trigger_price: None,
            status: OrderStatus::Filled,
            filled_qty: "1".into(),
            avg_px: Some("100.00".into()),
            custody: Custody::Venue,
            stop_in_market: None,
            reduce_only: true,
            closes_position: Some(pos.into()),
            reason: None,
            ts_event: ts,
            ts_init: ts,
        });
    }
    c2.send(&EngineMessage::NettingStatus {
        command_id: ID_2.into(),
        account: "SIM-001".into(),
        legs: Vec::new(),
        stopped: Some(stop_reason.into()),
        ts_event: 203,
    });
    c2.send(&EngineMessage::CommandStatus {
        command_id: ID_2.into(),
        account: "SIM-001".into(),
        state: CommandState::Done,
        code: None,
        message: None,
    });

    let up1 = ws1.recv(Duration::from_secs(2));
    assert_eq!(up1["order"]["state"], "incomplete", "{up1}");
    assert_eq!(up1["order"]["netting"]["status"], "incomplete", "{up1}");
    assert_eq!(
        up1["order"]["netting"]["plan"]["stopped"], stop_reason,
        "{up1}"
    );
    assert_eq!(up1["order"]["netting"]["legs"][0]["status"], "filled");
    assert_eq!(up1["order"]["netting"]["legs"][1]["status"], "not_sent");

    let up2 = ws2.recv(Duration::from_secs(2));
    assert_eq!(up2["order"]["state"], "incomplete", "{up2}");
    assert_eq!(up2["order"]["netting"]["status"], "incomplete", "{up2}");
    assert_eq!(
        up2["order"]["netting"]["plan"]["stopped"], stop_reason,
        "{up2}"
    );
    assert_eq!(up2["order"]["netting"]["legs"][0]["status"], "filled");
    assert_eq!(up2["order"]["netting"]["legs"][1]["status"], "filled");
    assert_eq!(up2["order"]["netting"]["legs"][2]["status"], "not_sent");
}

#[test]
fn restarted_cut_plan_with_existing_plan_in_progress_ends_incomplete_after_live_fill() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, mut c1) = start_with_first_conn(&listener, RUN_A, &[]);

    c1.send(&netting_settings("SIM-001"));
    let body = json!({
        "op": "submit",
        "command_id": ID_1,
        "instrument": "cfd/SYN",
        "side": "sell",
        "order_type": "market",
        "quantity": "3",
    });
    assert_eq!(
        http(
            gw.addr,
            "POST",
            &format!("{SIM_BASE}/orders"),
            "dev-alice",
            Some(&body.to_string()),
        )
        .0,
        202
    );
    let _ = c1.recv_cmd(Duration::from_secs(2));

    // Gateway has the 2-leg plan [L-1, L-2]; L-1 is open before link loss.
    c1.send(&EngineMessage::NettingPlan {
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
        ts_event: 50,
    });
    c1.send(&order_event_msg(
        "SIM-001",
        "SYN",
        ID_1,
        "L-1",
        OrderEventKind::Accepted,
        OrderStatus::Accepted,
        "0",
        51,
    ));

    wait_until(Duration::from_secs(2), "plan working", || {
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
        .1["order"]["state"]
            == "working"
    });

    let ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders/{ID_1}"), "dev-alice");
    let _ = ws.recv(Duration::from_secs(2));

    c1.close();
    let unk = ws.recv_until(Duration::from_secs(2), "unknown", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "unknown"
    });
    assert_eq!(unk["order"]["netting"]["legs"][0]["status"], "unknown");
    assert_eq!(unk["order"]["netting"]["legs"][1]["status"], "unknown");

    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_B)).unwrap();
    c2.send(&ct_announce());
    c2.send(&netting_settings("SIM-001"));
    c2.send_raw(&replay_done_line()).unwrap();

    let stop_reason = "engine restarted before every leg was sent";

    // Restarted engine with cache_database: L-1 still open, stopped netting_status with empty
    // legs, no netting_plan, command_status in_progress.
    let q1 = c2.recv_cmd(Duration::from_secs(2));
    assert_eq!(q1["command_id"], ID_1);
    c2.send(&EngineMessage::OrderSnapshot {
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
        status: OrderStatus::Accepted,
        filled_qty: "0".into(),
        avg_px: None,
        custody: Custody::Venue,
        stop_in_market: None,
        reduce_only: true,
        closes_position: Some("P-1".into()),
        reason: None,
        ts_event: 101,
        ts_init: 101,
    });
    c2.send(&EngineMessage::NettingStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        legs: Vec::new(),
        stopped: Some(stop_reason.into()),
        ts_event: 102,
    });
    c2.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::InProgress,
        code: None,
        message: None,
    });

    let up1 = ws.recv(Duration::from_secs(2));
    assert_eq!(up1["order"]["state"], "working", "{up1}");
    assert_eq!(up1["order"]["netting"]["status"], "working", "{up1}");
    assert_eq!(
        up1["order"]["netting"]["plan"]["stopped"], stop_reason,
        "{up1}"
    );
    assert_eq!(up1["order"]["netting"]["legs"][0]["status"], "accepted");

    // Live fill of L-1 settles the record.
    c2.send(&order_event_msg(
        "SIM-001",
        "SYN",
        ID_1,
        "L-1",
        OrderEventKind::Filled,
        OrderStatus::Filled,
        "2",
        103,
    ));

    let up2 = ws.recv(Duration::from_secs(2));
    assert_eq!(up2["order"]["state"], "incomplete", "{up2}");
    assert_eq!(up2["order"]["netting"]["status"], "incomplete", "{up2}");
    assert_eq!(
        up2["order"]["netting"]["plan"]["stopped"], stop_reason,
        "{up2}"
    );
    assert_eq!(up1["order"]["netting"]["legs"][1]["status"], "not_sent");
    assert_eq!(up2["order"]["netting"]["legs"][0]["status"], "filled");
    assert_eq!(up2["order"]["netting"]["legs"][1]["status"], "not_sent");
    assert_eq!(up2["order"]["filled_quantity"], "2");
}

#[test]
fn live_netting_status_followed_by_pong_applies_live_and_keeps_query_outstanding() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, mut c1) = start_with_first_conn(&listener, RUN_A, &[]);

    c1.send(&netting_settings("SIM-001"));
    let body = json!({
        "op": "submit",
        "command_id": ID_1,
        "instrument": "cfd/SYN",
        "side": "sell",
        "order_type": "market",
        "quantity": "3",
    });
    assert_eq!(
        http(
            gw.addr,
            "POST",
            &format!("{SIM_BASE}/orders"),
            "dev-alice",
            Some(&body.to_string()),
        )
        .0,
        202
    );
    let _ = c1.recv_cmd(Duration::from_secs(2));
    c1.send(&EngineMessage::NettingPlan {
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
                quantity: "1".into(),
                after_closes: false,
            },
            NettingLeg {
                client_order_id: "L-2".into(),
                kind: NettingLegKind::Close,
                side: Side::Sell,
                position_id: Some("P-2".into()),
                quantity: "1".into(),
                after_closes: false,
            },
            NettingLeg {
                client_order_id: "L-3".into(),
                kind: NettingLegKind::Entry,
                side: Side::Sell,
                position_id: None,
                quantity: "1".into(),
                after_closes: true,
            },
        ],
        cut: None,
        last: true,
        ts_event: 50,
    });
    c1.send(&order_event_msg(
        "SIM-001",
        "SYN",
        ID_1,
        "L-1",
        OrderEventKind::Accepted,
        OrderStatus::Accepted,
        "0",
        51,
    ));
    wait_until(Duration::from_secs(2), "plan working", || {
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
        .1["order"]["state"]
            == "working"
    });

    let ws1 = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders/{ID_1}"), "dev-alice");
    let _ = ws1.recv(Duration::from_secs(2));

    c1.close();
    let _ = ws1.recv_until(Duration::from_secs(2), "unknown", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "unknown"
    });

    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c2.send(&ct_announce());
    c2.send(&netting_settings("SIM-001"));
    c2.send_raw(&replay_done_line()).unwrap();

    let q = c2.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["type"], "query_command");
    assert_eq!(q["command_id"], ID_1);

    // A live netting_status for the queried command arrives, followed by a pong (any other line),
    // before the real answer arrives.
    c2.send(&EngineMessage::NettingStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        legs: vec![
            NettingStatusLeg {
                client_order_id: "L-1".into(),
                status: NettingLegStatus::Unknown,
            },
            NettingStatusLeg {
                client_order_id: "L-3".into(),
                status: NettingLegStatus::NotSent,
            },
        ],
        stopped: None,
        ts_event: 90,
    });
    c2.send(&EngineMessage::Pong { nonce: 1 });

    // The live netting_status must be applied immediately once the pong interrupts the run,
    // while the query stays outstanding (Gateway still in `asking` -> 503).
    let live_up = ws1.recv_until(Duration::from_secs(2), "live netting_status applied", |m| {
        m["type"] == "order_update" && m["order"]["netting"]["legs"][2]["status"] == "not_sent"
    });
    assert_eq!(live_up["order"]["netting"]["legs"][2]["status"], "not_sent");
    assert_eq!(
        submit_sim(gw.addr, ID_2, "99.50").0,
        503,
        "query must stay outstanding after live run is flushed"
    );

    // Now send the real answer: L-1 and L-2 accepted, command_status in_progress. The earlier live
    // netting_status (L-1 unknown) must NOT overwrite L-1 back to unknown!
    c2.send(&EngineMessage::OrderSnapshot {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        client_order_id: "L-1".into(),
        venue_order_id: Some("V-L1".into()),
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
        reduce_only: true,
        closes_position: Some("P-1".into()),
        reason: None,
        ts_event: 100,
        ts_init: 100,
    });
    c2.send(&EngineMessage::OrderSnapshot {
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
        reduce_only: true,
        closes_position: Some("P-2".into()),
        reason: None,
        ts_event: 101,
        ts_init: 101,
    });
    c2.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::InProgress,
        code: None,
        message: None,
    });

    let answered = ws1.recv_until(Duration::from_secs(2), "real answer applied", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "working"
    });
    assert_eq!(
        answered["order"]["netting"]["legs"][0]["status"],
        "accepted"
    );
    assert_eq!(
        answered["order"]["netting"]["legs"][1]["status"],
        "accepted"
    );
    assert_eq!(
        answered["order"]["netting"]["legs"][2]["status"],
        "not_sent"
    );
    wait_until(
        Duration::from_secs(2),
        "gateway live after real answer",
        || submit_sim(gw.addr, ID_3, "99.50").0 == 202,
    );
}

#[test]
fn unlisted_order_refuses_cancel_and_modify_and_never_updates_list_watch() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, mut c1) = start_with_first_conn(&listener, RUN_A, &[]);

    assert_eq!(submit_sim(gw.addr, ID_1, "99.75").0, 202);
    let _ = c1.recv_cmd(Duration::from_secs(2));
    c1.send(&order_event_msg(
        "SIM-001",
        "SYN",
        ID_1,
        "O-1",
        OrderEventKind::Accepted,
        OrderStatus::Accepted,
        "0",
        20,
    ));
    wait_until(Duration::from_secs(2), "accepted", || {
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
        .1["order"]["state"]
            == "accepted"
    });

    let list_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders"), "dev-alice");
    let _ = list_ws.recv(Duration::from_secs(2));
    let id1_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders/{ID_1}"), "dev-alice");
    let _ = id1_ws.recv(Duration::from_secs(2));

    c1.close();
    let _ = id1_ws.recv_until(Duration::from_secs(2), "unknown", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "unknown"
    });

    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_B)).unwrap();
    c2.send(&ct_announce());
    c2.send_raw(&replay_done_line()).unwrap();
    let q = c2.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["command_id"], ID_1);
    c2.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::NotReceived,
        code: None,
        message: None,
    });
    let _ = list_ws.recv_until(Duration::from_secs(2), "empty snapshot", |m| {
        m["type"] == "snapshot" && m["orders"] == json!([])
    });

    // Cancel and modify of the order that left the list are both 409 conflict; nothing is sent.
    let (st_c, body_c) = http(
        gw.addr,
        "POST",
        &format!("{SIM_BASE}/orders/{ID_1}"),
        "dev-alice",
        Some(&json!({"op": "cancel", "command_id": ID_2}).to_string()),
    );
    assert_eq!(
        (st_c, body_c["error"]["code"].as_str()),
        (409, Some("conflict")),
        "cancel of unlisted order must be refused as conflict: {body_c}"
    );
    let (st_m, body_m) = http(
        gw.addr,
        "POST",
        &format!("{SIM_BASE}/orders/{ID_1}"),
        "dev-alice",
        Some(&json!({"op": "modify", "command_id": ID_3, "price": "99.50"}).to_string()),
    );
    assert_eq!(
        (st_m, body_m["error"]["code"].as_str()),
        (409, Some("conflict")),
        "modify of unlisted order must be refused as conflict: {body_m}"
    );
    assert!(c2.assert_no_forbidden(Duration::from_millis(80)).is_empty());

    // Even if a late event updates the unlisted order, no order_update reaches the list watch.
    c2.send(&order_event_msg(
        "SIM-001",
        "SYN",
        ID_1,
        "O-1",
        OrderEventKind::Canceled,
        OrderStatus::Canceled,
        "0",
        99,
    ));
    let _ = id1_ws.recv_until(Duration::from_secs(2), "order watch sees late event", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "canceled"
    });
    list_ws.assert_none(
        Duration::from_millis(80),
        "no order_update of an unlisted order may reach a list watch",
    );
}

#[test]
fn in_progress_answer_with_existing_plan_resets_unsent_leg_from_unknown_to_null() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, mut c1) = start_with_first_conn(&listener, RUN_A, &[]);

    c1.send(&netting_settings("SIM-001"));
    let body = json!({
        "op": "submit",
        "command_id": ID_1,
        "instrument": "cfd/SYN",
        "side": "sell",
        "order_type": "market",
        "quantity": "3",
    });
    assert_eq!(
        http(
            gw.addr,
            "POST",
            &format!("{SIM_BASE}/orders"),
            "dev-alice",
            Some(&body.to_string()),
        )
        .0,
        202
    );
    let _ = c1.recv_cmd(Duration::from_secs(2));

    let plan_msg = EngineMessage::NettingPlan {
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
        ts_event: 50,
    };
    c1.send(&plan_msg);
    c1.send(&order_event_msg(
        "SIM-001",
        "SYN",
        ID_1,
        "L-1",
        OrderEventKind::Accepted,
        OrderStatus::Accepted,
        "0",
        51,
    ));
    wait_until(Duration::from_secs(2), "working with unsent L-2", || {
        let o = http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/orders/{ID_1}"),
            "dev-alice",
            None,
        )
        .1["order"]
            .clone();
        o["state"] == "working" && o["netting"]["legs"][1]["status"].is_null()
    });

    let ws1 = WsClient::connect(gw.addr, &format!("{SIM_BASE}/orders/{ID_1}"), "dev-alice");
    let _ = ws1.recv(Duration::from_secs(2));

    c1.close();
    let unk = ws1.recv_until(Duration::from_secs(2), "unknown", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "unknown"
    });
    assert_eq!(unk["order"]["netting"]["legs"][1]["status"], "unknown");

    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c2.send(&ct_announce());
    c2.send(&netting_settings("SIM-001"));
    c2.send_raw(&replay_done_line()).unwrap();
    let q = c2.recv_cmd(Duration::from_secs(2));
    assert_eq!(q["command_id"], ID_1);

    // Same plan + L-1 already filled + L-2 waiting to be sent (no snapshot) + in_progress.
    c2.send(&plan_msg);
    c2.send(&EngineMessage::OrderSnapshot {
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
    c2.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: CommandState::InProgress,
        code: None,
        message: None,
    });

    let up = ws1.recv_until(Duration::from_secs(2), "working after in_progress", |m| {
        m["type"] == "order_update" && m["order"]["state"] == "working"
    });
    assert_eq!(up["order"]["netting"]["status"], "working", "{up}");
    assert_eq!(up["order"]["netting"]["legs"][0]["status"], "filled");
    assert!(
        up["order"]["netting"]["legs"][1]["status"].is_null(),
        "unsent leg waiting in an in_progress plan must reset to null, not stay unknown: {up}"
    );
}

#[test]
fn new_run_ctrader_hedged_different_ts_opened_replay_incomplete_and_live() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, mut c1) = start_with_first_conn(&listener, RUN_A, &[]);

    c1.send(&EngineMessage::AccountLink {
        account: "CT-1".into(),
        state: LinkState::Current,
        connected: true,
        ts_event: 100,
    });
    c1.send(&pos_msg(
        "CT-1",
        "EURUSD",
        "CP1",
        PositionEventKind::Closed,
        "0",
        None,
        5,
    ));
    c1.send(&pos_msg(
        "CT-1",
        "EURUSD",
        "CP1",
        PositionEventKind::Opened,
        "1000",
        None,
        10,
    ));
    c1.send(&pos_msg(
        "CT-1",
        "EURUSD",
        "CP2",
        PositionEventKind::Opened,
        "500",
        None,
        11,
    ));
    wait_until(Duration::from_secs(2), "initial ct positions", || {
        http(
            gw.addr,
            "GET",
            &format!("{CT_BASE}/positions"),
            "dev-alice",
            None,
        )
        .1["positions"]
            .as_array()
            .is_some_and(|a| a.len() == 3)
    });

    let list_ws = WsClient::connect(gw.addr, &format!("{CT_BASE}/positions"), "dev-alice");
    let _ = list_ws.recv(Duration::from_secs(2));
    let raw_ws = WsClient::connect(gw.addr, &format!("{CT_BASE}/raw_positions"), "dev-alice");
    let _ = raw_ws.recv(Duration::from_secs(2));

    c1.close();
    let _ = list_ws.recv_until(Duration::from_secs(2), "CP2 unknown on list", |m| {
        m["type"] == "position_update"
            && m["position"]["position_id"] == "CP2"
            && m["position"]["state"] == "unknown"
    });
    let _ = raw_ws.recv_until(Duration::from_secs(2), "CP2 unknown on raw", |m| {
        m["type"] == "position_update"
            && m["position"]["position_id"] == "CP2"
            && m["position"]["state"] == "unknown"
    });

    // New engine run replays CP1 with a new ts_opened (20); CP2 is absent; link stays incomplete.
    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_B)).unwrap();
    c2.send(&ct_announce());
    c2.send(&EngineMessage::AccountLink {
        account: "CT-1".into(),
        state: LinkState::Incomplete,
        connected: true,
        ts_event: 200,
    });
    c2.send(&pos_msg(
        "CT-1",
        "EURUSD",
        "CP1",
        PositionEventKind::Opened,
        "1000",
        None,
        20,
    ));
    c2.send_raw(&replay_done_line()).unwrap();

    // Open watches receive a snapshot removing old CP1@10, keeping closed CP1@5, unknown CP2@11, and open CP1@20.
    let list_snap = list_ws.recv_until(
        Duration::from_secs(2),
        "list snapshot after replay_done",
        |m| {
            assert!(
                !m.to_string().contains("engine_restarted"),
                "unexpected engine_restarted on cTrader list watch: {m}"
            );
            m["type"] == "snapshot"
        },
    );
    let raw_snap = raw_ws.recv_until(
        Duration::from_secs(2),
        "raw snapshot after replay_done",
        |m| {
            assert!(
                !m.to_string().contains("engine_restarted"),
                "unexpected engine_restarted on cTrader raw watch: {m}"
            );
            m["type"] == "snapshot"
        },
    );
    let expected = [
        ("CP1", 5u64, "closed"),
        ("CP2", 11u64, "unknown"),
        ("CP1", 20u64, "open"),
    ];
    let project = |arr: &Value| -> Vec<(String, u64, String)> {
        arr.as_array()
            .unwrap()
            .iter()
            .map(|p| {
                (
                    p["position_id"].as_str().unwrap().to_owned(),
                    p["ts_opened"].as_u64().unwrap(),
                    p["state"].as_str().unwrap().to_owned(),
                )
            })
            .collect()
    };
    let expected_vec: Vec<(String, u64, String)> = expected
        .iter()
        .map(|(id, ts, s)| ((*id).to_owned(), *ts, (*s).to_owned()))
        .collect();
    assert_eq!(project(&list_snap["positions"]), expected_vec);
    assert_eq!(project(&raw_snap["positions"]), expected_vec);

    let list_body = http(
        gw.addr,
        "GET",
        &format!("{CT_BASE}/positions"),
        "dev-alice",
        None,
    )
    .1;
    let raw_body = http(
        gw.addr,
        "GET",
        &format!("{CT_BASE}/raw_positions"),
        "dev-alice",
        None,
    )
    .1;
    assert_eq!(list_body["link"]["state"], "incomplete");
    assert_eq!(project(&list_body["positions"]), expected_vec);
    assert_eq!(project(&raw_body["positions"]), expected_vec);

    // Live after replay_done while link stays incomplete: CP2 arrives closed with a new ts_opened (21).
    c2.send(&pos_msg(
        "CT-1",
        "EURUSD",
        "CP2",
        PositionEventKind::Closed,
        "0",
        None,
        21,
    ));
    let list_snap2 = list_ws.recv_until(
        Duration::from_secs(2),
        "list snapshot after live CP2",
        |m| {
            assert!(
                !m.to_string().contains("engine_restarted"),
                "unexpected engine_restarted on live cTrader list watch: {m}"
            );
            m["type"] == "snapshot"
        },
    );
    let raw_snap2 = raw_ws.recv_until(Duration::from_secs(2), "raw snapshot after live CP2", |m| {
        assert!(
            !m.to_string().contains("engine_restarted"),
            "unexpected engine_restarted on live cTrader raw watch: {m}"
        );
        m["type"] == "snapshot"
    });
    let expected_after: Vec<(String, u64, String)> = [
        ("CP1", 5u64, "closed"),
        ("CP1", 20u64, "open"),
        ("CP2", 21u64, "closed"),
    ]
    .iter()
    .map(|(id, ts, s)| ((*id).to_owned(), *ts, (*s).to_owned()))
    .collect();
    assert_eq!(project(&list_snap2["positions"]), expected_after);
    assert_eq!(project(&raw_snap2["positions"]), expected_after);
    assert_eq!(
        project(
            &http(
                gw.addr,
                "GET",
                &format!("{CT_BASE}/positions"),
                "dev-alice",
                None,
            )
            .1["positions"]
        ),
        expected_after
    );
    assert_eq!(
        project(
            &http(
                gw.addr,
                "GET",
                &format!("{CT_BASE}/raw_positions"),
                "dev-alice",
                None,
            )
            .1["positions"]
        ),
        expected_after
    );
}

#[test]
fn new_run_ctrader_reported_closed_and_absent_position_waits_for_current() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, mut c1) = start_with_first_conn(&listener, RUN_A, &[]);

    c1.send(&EngineMessage::AccountLink {
        account: "CT-1".into(),
        state: LinkState::Current,
        connected: true,
        ts_event: 100,
    });
    c1.send(&pos_msg(
        "CT-1",
        "EURUSD",
        "CP1",
        PositionEventKind::Opened,
        "1000",
        None,
        10,
    ));
    c1.send(&pos_msg(
        "CT-1",
        "EURUSD",
        "CP2",
        PositionEventKind::Opened,
        "500",
        None,
        11,
    ));
    wait_until(Duration::from_secs(2), "two ct positions open", || {
        http(
            gw.addr,
            "GET",
            &format!("{CT_BASE}/positions"),
            "dev-alice",
            None,
        )
        .1["positions"]
            .as_array()
            .is_some_and(|a| a.len() == 2)
    });

    let list_ws = WsClient::connect(gw.addr, &format!("{CT_BASE}/positions"), "dev-alice");
    let _ = list_ws.recv(Duration::from_secs(2));
    let raw_ws = WsClient::connect(gw.addr, &format!("{CT_BASE}/raw_positions"), "dev-alice");
    let _ = raw_ws.recv(Duration::from_secs(2));

    c1.close();
    let _ = list_ws.recv_until(Duration::from_secs(2), "CP2 unknown", |m| {
        m["type"] == "position_update"
            && m["position"]["position_id"] == "CP2"
            && m["position"]["state"] == "unknown"
    });
    let _ = raw_ws.recv_until(Duration::from_secs(2), "CP2 raw unknown", |m| {
        m["type"] == "position_update"
            && m["position"]["position_id"] == "CP2"
            && m["position"]["state"] == "unknown"
    });

    // Run B: CP1 reported closed with a different ts_opened (20); CP2 absent; link catching_up.
    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_B)).unwrap();
    c2.send(&ct_announce());
    c2.send(&EngineMessage::AccountLink {
        account: "CT-1".into(),
        state: LinkState::CatchingUp,
        connected: true,
        ts_event: 200,
    });
    c2.send(&pos_msg(
        "CT-1",
        "EURUSD",
        "CP1",
        PositionEventKind::Closed,
        "0",
        None,
        20,
    ));
    c2.send_raw(&replay_done_line()).unwrap();

    let list_snap = list_ws.recv_until(Duration::from_secs(2), "list snapshot closed CP1", |m| {
        assert!(!m.to_string().contains("engine_restarted"));
        m["type"] == "snapshot"
    });
    let raw_snap = raw_ws.recv_until(Duration::from_secs(2), "raw snapshot closed CP1", |m| {
        assert!(!m.to_string().contains("engine_restarted"));
        m["type"] == "snapshot"
    });
    let ids_states = |arr: &Value| -> Vec<(String, u64, String)> {
        arr.as_array()
            .unwrap()
            .iter()
            .map(|p| {
                (
                    p["position_id"].as_str().unwrap().to_owned(),
                    p["ts_opened"].as_u64().unwrap(),
                    p["state"].as_str().unwrap().to_owned(),
                )
            })
            .collect()
    };
    let during = vec![
        ("CP2".to_owned(), 11, "unknown".to_owned()),
        ("CP1".to_owned(), 20, "closed".to_owned()),
    ];
    assert_eq!(ids_states(&list_snap["positions"]), during);
    assert_eq!(ids_states(&raw_snap["positions"]), during);
    assert_eq!(
        ids_states(
            &http(
                gw.addr,
                "GET",
                &format!("{CT_BASE}/positions"),
                "dev-alice",
                None,
            )
            .1["positions"]
        ),
        during
    );
    assert_eq!(
        ids_states(
            &http(
                gw.addr,
                "GET",
                &format!("{CT_BASE}/raw_positions"),
                "dev-alice",
                None,
            )
            .1["positions"]
        ),
        during
    );

    // Once link reaches current and connected, absent CP2 leaves via snapshot.
    c2.send(&EngineMessage::AccountLink {
        account: "CT-1".into(),
        state: LinkState::Current,
        connected: true,
        ts_event: 300,
    });
    let list_final =
        list_ws.recv_until(Duration::from_secs(2), "list snapshot after current", |m| {
            assert!(!m.to_string().contains("engine_restarted"));
            m["type"] == "snapshot"
        });
    let raw_final = raw_ws.recv_until(Duration::from_secs(2), "raw snapshot after current", |m| {
        assert!(!m.to_string().contains("engine_restarted"));
        m["type"] == "snapshot"
    });
    let after = vec![("CP1".to_owned(), 20, "closed".to_owned())];
    assert_eq!(ids_states(&list_final["positions"]), after);
    assert_eq!(ids_states(&raw_final["positions"]), after);
    assert_eq!(
        ids_states(
            &http(
                gw.addr,
                "GET",
                &format!("{CT_BASE}/positions"),
                "dev-alice",
                None,
            )
            .1["positions"]
        ),
        after
    );
    assert_eq!(
        ids_states(
            &http(
                gw.addr,
                "GET",
                &format!("{CT_BASE}/raw_positions"),
                "dev-alice",
                None,
            )
            .1["positions"]
        ),
        after
    );
}

#[test]
fn new_run_ctrader_netting_apart_and_raw_different_ts_opened() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, mut c1) = start_with_first_conn(&listener, RUN_A, &[]);

    c1.send(&netting_settings("CT-1"));
    c1.send(&EngineMessage::AccountLink {
        account: "CT-1".into(),
        state: LinkState::Current,
        connected: true,
        ts_event: 100,
    });
    c1.send(&pos_msg(
        "CT-1",
        "EURUSD",
        "AP1",
        PositionEventKind::Opened,
        "200",
        None,
        10,
    ));
    c1.send(&pos_msg(
        "CT-1",
        "EURUSD",
        "MP1",
        PositionEventKind::Opened,
        "1000",
        Some("virtual-EURUSD"),
        11,
    ));
    c1.send(&vpos_msg(
        "CT-1",
        "EURUSD",
        "virtual-EURUSD",
        VirtualState::Open,
        "1000",
        &["MP1"],
        11,
    ));
    c1.send(&pos_msg(
        "CT-1",
        "EURUSD",
        "AP2",
        PositionEventKind::Opened,
        "300",
        None,
        12,
    ));
    wait_until(
        Duration::from_secs(2),
        "initial netting ct positions",
        || {
            http(
                gw.addr,
                "GET",
                &format!("{CT_BASE}/positions"),
                "dev-alice",
                None,
            )
            .1["positions"]
                .as_array()
                .is_some_and(|a| a.len() == 3)
        },
    );

    let list_ws = WsClient::connect(gw.addr, &format!("{CT_BASE}/positions"), "dev-alice");
    let _ = list_ws.recv(Duration::from_secs(2));
    let raw_ws = WsClient::connect(gw.addr, &format!("{CT_BASE}/raw_positions"), "dev-alice");
    let _ = raw_ws.recv(Duration::from_secs(2));

    c1.close();
    let _ = list_ws.recv_until(Duration::from_secs(2), "AP2 unknown on list", |m| {
        m["type"] == "position_update"
            && m["position"]["position_id"] == "AP2"
            && m["position"]["state"] == "unknown"
    });
    let _ = raw_ws.recv_until(Duration::from_secs(2), "AP2 unknown on raw", |m| {
        m["type"] == "position_update"
            && m["position"]["position_id"] == "AP2"
            && m["position"]["state"] == "unknown"
    });

    // Run B replays AP1, MP1, and virtual-EURUSD with new ts_opened; AP2 is absent; link incomplete.
    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_B)).unwrap();
    c2.send(&ct_announce());
    c2.send(&netting_settings("CT-1"));
    c2.send(&EngineMessage::AccountLink {
        account: "CT-1".into(),
        state: LinkState::Incomplete,
        connected: true,
        ts_event: 200,
    });
    c2.send(&pos_msg(
        "CT-1",
        "EURUSD",
        "AP1",
        PositionEventKind::Opened,
        "200",
        None,
        20,
    ));
    c2.send(&pos_msg(
        "CT-1",
        "EURUSD",
        "MP1",
        PositionEventKind::Opened,
        "1000",
        Some("virtual-EURUSD"),
        21,
    ));
    c2.send(&vpos_msg(
        "CT-1",
        "EURUSD",
        "virtual-EURUSD",
        VirtualState::Open,
        "1000",
        &["MP1"],
        21,
    ));
    c2.send_raw(&replay_done_line()).unwrap();

    let project = |arr: &Value| -> Vec<(String, u64, String)> {
        arr.as_array()
            .unwrap()
            .iter()
            .map(|p| {
                (
                    p["position_id"].as_str().unwrap().to_owned(),
                    p["ts_opened"].as_u64().unwrap(),
                    p["state"].as_str().unwrap().to_owned(),
                )
            })
            .collect()
    };
    let expected_list = vec![
        ("AP2".to_owned(), 12, "unknown".to_owned()),
        ("AP1".to_owned(), 20, "open".to_owned()),
        ("virtual-EURUSD".to_owned(), 21, "open".to_owned()),
    ];
    let expected_raw = vec![
        ("AP2".to_owned(), 12, "unknown".to_owned()),
        ("AP1".to_owned(), 20, "open".to_owned()),
        ("MP1".to_owned(), 21, "open".to_owned()),
    ];
    let list_snap = list_ws.recv_until(Duration::from_secs(2), "netting list settled", |m| {
        assert!(!m.to_string().contains("engine_restarted"));
        m["type"] == "snapshot" && project(&m["positions"]) == expected_list
    });
    let raw_snap = raw_ws.recv_until(Duration::from_secs(2), "netting raw settled", |m| {
        assert!(!m.to_string().contains("engine_restarted"));
        m["type"] == "snapshot" && project(&m["positions"]) == expected_raw
    });
    assert_eq!(project(&list_snap["positions"]), expected_list);
    assert_eq!(project(&raw_snap["positions"]), expected_raw);
    assert_eq!(
        project(
            &http(
                gw.addr,
                "GET",
                &format!("{CT_BASE}/positions"),
                "dev-alice",
                None,
            )
            .1["positions"]
        ),
        expected_list
    );
    assert_eq!(
        project(
            &http(
                gw.addr,
                "GET",
                &format!("{CT_BASE}/raw_positions"),
                "dev-alice",
                None,
            )
            .1["positions"]
        ),
        expected_raw
    );

    // Live after replay_done while link stays incomplete: AP2 arrives with a new ts_opened (22).
    c2.send(&pos_msg(
        "CT-1",
        "EURUSD",
        "AP2",
        PositionEventKind::Opened,
        "300",
        None,
        22,
    ));
    let expected_list_after = vec![
        ("AP1".to_owned(), 20, "open".to_owned()),
        ("virtual-EURUSD".to_owned(), 21, "open".to_owned()),
        ("AP2".to_owned(), 22, "open".to_owned()),
    ];
    let expected_raw_after = vec![
        ("AP1".to_owned(), 20, "open".to_owned()),
        ("MP1".to_owned(), 21, "open".to_owned()),
        ("AP2".to_owned(), 22, "open".to_owned()),
    ];
    let _ = list_ws.recv_until(Duration::from_secs(2), "netting list live AP2", |m| {
        assert!(!m.to_string().contains("engine_restarted"));
        m["type"] == "snapshot" && project(&m["positions"]) == expected_list_after
    });
    let _ = raw_ws.recv_until(Duration::from_secs(2), "netting raw live AP2", |m| {
        assert!(!m.to_string().contains("engine_restarted"));
        m["type"] == "snapshot" && project(&m["positions"]) == expected_raw_after
    });
    assert_eq!(
        project(
            &http(
                gw.addr,
                "GET",
                &format!("{CT_BASE}/positions"),
                "dev-alice",
                None,
            )
            .1["positions"]
        ),
        expected_list_after
    );
    assert_eq!(
        project(
            &http(
                gw.addr,
                "GET",
                &format!("{CT_BASE}/raw_positions"),
                "dev-alice",
                None,
            )
            .1["positions"]
        ),
        expected_raw_after
    );
}

#[test]
fn new_run_simulated_same_id_different_ts_opened_still_emits_engine_restarted() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, mut c1) = start_with_first_conn(&listener, RUN_A, &[]);

    c1.send(&pos_msg(
        "SIM-001",
        "SYN",
        "SP1",
        PositionEventKind::Opened,
        "4",
        None,
        10,
    ));
    wait_until(Duration::from_secs(2), "initial sim position open", || {
        http(
            gw.addr,
            "GET",
            &format!("{SIM_BASE}/positions"),
            "dev-alice",
            None,
        )
        .1["positions"]
            .as_array()
            .is_some_and(|a| a.len() == 1 && a[0]["state"] == "open")
    });

    let list_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/positions"), "dev-alice");
    let _ = list_ws.recv(Duration::from_secs(2));
    let raw_ws = WsClient::connect(gw.addr, &format!("{SIM_BASE}/raw_positions"), "dev-alice");
    let _ = raw_ws.recv(Duration::from_secs(2));

    c1.close();
    let _ = list_ws.recv_until(Duration::from_secs(2), "sim list unknown", |m| {
        m["type"] == "position_update" && m["position"]["state"] == "unknown"
    });
    let _ = raw_ws.recv_until(Duration::from_secs(2), "sim raw unknown", |m| {
        m["type"] == "position_update" && m["position"]["state"] == "unknown"
    });

    // New engine run replays SP1 with a different ts_opened (20): on a simulated account it is
    // another position and the old SP1@10 must still be reported as engine_restarted.
    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_B)).unwrap();
    c2.send(&ct_announce());
    c2.send(&pos_msg(
        "SIM-001",
        "SYN",
        "SP1",
        PositionEventKind::Opened,
        "2",
        None,
        20,
    ));
    c2.send_raw(&replay_done_line()).unwrap();

    let list_restarted =
        list_ws.recv_until(Duration::from_secs(2), "sim list engine_restarted", |m| {
            m["type"] == "position_update"
                && m["position"]["position_id"] == "SP1"
                && m["position"]["ts_opened"] == 10
                && m["position"]["state"] == "unknown"
                && m["position"]["unknown_reason"] == "engine_restarted"
        });
    assert_eq!(list_restarted["position"]["quantity"], "4");
    let list_snap = list_ws.recv_until(Duration::from_secs(2), "sim list snapshot", |m| {
        m["type"] == "snapshot"
    });
    assert_eq!(list_snap["positions"].as_array().unwrap().len(), 1);
    assert_eq!(list_snap["positions"][0]["ts_opened"], 20);
    assert_eq!(list_snap["positions"][0]["state"], "open");

    let raw_restarted =
        raw_ws.recv_until(Duration::from_secs(2), "sim raw engine_restarted", |m| {
            m["type"] == "position_update"
                && m["position"]["position_id"] == "SP1"
                && m["position"]["ts_opened"] == 10
                && m["position"]["state"] == "unknown"
                && m["position"]["unknown_reason"] == "engine_restarted"
        });
    assert_eq!(raw_restarted["position"]["quantity"], "4");
    let raw_snap = raw_ws.recv_until(Duration::from_secs(2), "sim raw snapshot", |m| {
        m["type"] == "snapshot"
    });
    assert_eq!(raw_snap["positions"].as_array().unwrap().len(), 1);
    assert_eq!(raw_snap["positions"][0]["ts_opened"], 20);
    assert_eq!(raw_snap["positions"][0]["state"], "open");

    let list_after = http(
        gw.addr,
        "GET",
        &format!("{SIM_BASE}/positions"),
        "dev-alice",
        None,
    )
    .1["positions"]
        .clone();
    let raw_after = http(
        gw.addr,
        "GET",
        &format!("{SIM_BASE}/raw_positions"),
        "dev-alice",
        None,
    )
    .1["positions"]
        .clone();
    assert_eq!(list_after.as_array().unwrap().len(), 1);
    assert_eq!(list_after[0]["ts_opened"], 20);
    assert_eq!(list_after[0]["state"], "open");
    assert_eq!(raw_after.as_array().unwrap().len(), 1);
    assert_eq!(raw_after[0]["ts_opened"], 20);
    assert_eq!(raw_after[0]["state"], "open");
}

#[test]
fn new_run_ctrader_older_closed_cycle_replay_and_live_keeps_newer_unknown_until_current() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (gw, mut c1) = start_with_first_conn(&listener, RUN_A, &[]);

    c1.send(&EngineMessage::AccountLink {
        account: "CT-1".into(),
        state: LinkState::Current,
        connected: true,
        ts_event: 100,
    });
    c1.send(&pos_msg(
        "CT-1",
        "EURUSD",
        "701",
        PositionEventKind::Closed,
        "0",
        None,
        5,
    ));
    c1.send(&pos_msg(
        "CT-1",
        "EURUSD",
        "701",
        PositionEventKind::Opened,
        "1000",
        None,
        10,
    ));
    wait_until(Duration::from_secs(2), "initial 701@5 and 701@10", || {
        http(
            gw.addr,
            "GET",
            &format!("{CT_BASE}/positions"),
            "dev-alice",
            None,
        )
        .1["positions"]
            .as_array()
            .is_some_and(|a| a.len() == 2)
    });

    let list_ws = WsClient::connect(gw.addr, &format!("{CT_BASE}/positions"), "dev-alice");
    let _ = list_ws.recv(Duration::from_secs(2));
    let raw_ws = WsClient::connect(gw.addr, &format!("{CT_BASE}/raw_positions"), "dev-alice");
    let _ = raw_ws.recv(Duration::from_secs(2));

    let project = |arr: &Value| -> Vec<(String, u64, String)> {
        arr.as_array()
            .unwrap()
            .iter()
            .map(|p| {
                (
                    p["position_id"].as_str().unwrap().to_owned(),
                    p["ts_opened"].as_u64().unwrap(),
                    p["state"].as_str().unwrap().to_owned(),
                )
            })
            .collect()
    };

    // 1. Replay path: new run replays only the older closed 701@5 while link is incomplete.
    c1.close();
    let _ = list_ws.recv_until(Duration::from_secs(2), "701@10 unknown on list", |m| {
        m["type"] == "position_update"
            && m["position"]["position_id"] == "701"
            && m["position"]["ts_opened"] == 10
            && m["position"]["state"] == "unknown"
    });
    let _ = raw_ws.recv_until(Duration::from_secs(2), "701@10 unknown on raw", |m| {
        m["type"] == "position_update"
            && m["position"]["position_id"] == "701"
            && m["position"]["ts_opened"] == 10
            && m["position"]["state"] == "unknown"
    });

    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_B)).unwrap();
    c2.send(&ct_announce());
    c2.send(&EngineMessage::AccountLink {
        account: "CT-1".into(),
        state: LinkState::Incomplete,
        connected: true,
        ts_event: 200,
    });
    c2.send(&pos_msg(
        "CT-1",
        "EURUSD",
        "701",
        PositionEventKind::Closed,
        "0",
        None,
        5,
    ));
    c2.send_raw(&replay_done_line()).unwrap();

    wait_until(
        Duration::from_secs(2),
        "link incomplete after run B",
        || {
            http(
                gw.addr,
                "GET",
                &format!("{CT_BASE}/link"),
                "dev-alice",
                None,
            )
            .1["state"]
                == "incomplete"
        },
    );

    // Neither open watch may receive a snapshot removing 701@10.
    assert!(
        list_ws.rx.recv_timeout(Duration::from_millis(200)).is_err(),
        "list watch must not emit a frame when replay brings only older closed 701@5"
    );
    assert!(
        raw_ws.rx.recv_timeout(Duration::from_millis(200)).is_err(),
        "raw watch must not emit a frame when replay brings only older closed 701@5"
    );

    let expected_replay: Vec<(String, u64, String)> =
        [("701", 5u64, "closed"), ("701", 10u64, "unknown")]
            .into_iter()
            .map(|(id, ts, s)| (id.to_owned(), ts, s.to_owned()))
            .collect();
    let list_body = http(
        gw.addr,
        "GET",
        &format!("{CT_BASE}/positions"),
        "dev-alice",
        None,
    )
    .1;
    let raw_body = http(
        gw.addr,
        "GET",
        &format!("{CT_BASE}/raw_positions"),
        "dev-alice",
        None,
    )
    .1;
    assert_eq!(project(&list_body["positions"]), expected_replay);
    assert_eq!(project(&raw_body["positions"]), expected_replay);

    // 2. Live path: an older closed 701@7 arriving live while waiting for current also keeps 701@10.
    c2.send(&pos_msg(
        "CT-1",
        "EURUSD",
        "701",
        PositionEventKind::Closed,
        "0",
        None,
        7,
    ));
    let live_list_msg =
        list_ws.recv_until(Duration::from_secs(2), "live 701@7 on list watch", |m| {
            assert_ne!(
                m["type"], "snapshot",
                "live older closed cycle must not replace 701@10 via snapshot: {m}"
            );
            m["type"] == "position_update"
                && m["position"]["position_id"] == "701"
                && m["position"]["ts_opened"] == 7
                && m["position"]["state"] == "closed"
        });
    assert_eq!(live_list_msg["position"]["ts_opened"], 7);
    let live_raw_msg = raw_ws.recv_until(Duration::from_secs(2), "live 701@7 on raw watch", |m| {
        assert_ne!(
            m["type"], "snapshot",
            "live older closed cycle must not replace 701@10 via snapshot: {m}"
        );
        m["type"] == "position_update"
            && m["position"]["position_id"] == "701"
            && m["position"]["ts_opened"] == 7
            && m["position"]["state"] == "closed"
    });
    assert_eq!(live_raw_msg["position"]["ts_opened"], 7);

    let expected_live: Vec<(String, u64, String)> = [
        ("701", 5u64, "closed"),
        ("701", 10u64, "unknown"),
        ("701", 7u64, "closed"),
    ]
    .into_iter()
    .map(|(id, ts, s)| (id.to_owned(), ts, s.to_owned()))
    .collect();
    let list_after_live = http(
        gw.addr,
        "GET",
        &format!("{CT_BASE}/positions"),
        "dev-alice",
        None,
    )
    .1;
    let raw_after_live = http(
        gw.addr,
        "GET",
        &format!("{CT_BASE}/raw_positions"),
        "dev-alice",
        None,
    )
    .1;
    assert_eq!(project(&list_after_live["positions"]), expected_live);
    assert_eq!(project(&raw_after_live["positions"]), expected_live);

    // 3. Only when the account link becomes current and connected does 701@10 leave via snapshot.
    c2.send(&EngineMessage::AccountLink {
        account: "CT-1".into(),
        state: LinkState::Current,
        connected: true,
        ts_event: 300,
    });
    let list_snap = list_ws.recv_until(
        Duration::from_secs(2),
        "list snapshot after link current",
        |m| {
            assert!(
                !m.to_string().contains("engine_restarted"),
                "cTrader must never emit engine_restarted: {m}"
            );
            m["type"] == "snapshot"
        },
    );
    let raw_snap = raw_ws.recv_until(
        Duration::from_secs(2),
        "raw snapshot after link current",
        |m| {
            assert!(
                !m.to_string().contains("engine_restarted"),
                "cTrader must never emit engine_restarted: {m}"
            );
            m["type"] == "snapshot"
        },
    );
    let expected_final: Vec<(String, u64, String)> =
        [("701", 5u64, "closed"), ("701", 7u64, "closed")]
            .into_iter()
            .map(|(id, ts, s)| (id.to_owned(), ts, s.to_owned()))
            .collect();
    assert_eq!(project(&list_snap["positions"]), expected_final);
    assert_eq!(project(&raw_snap["positions"]), expected_final);
    let list_final = http(
        gw.addr,
        "GET",
        &format!("{CT_BASE}/positions"),
        "dev-alice",
        None,
    )
    .1;
    let raw_final = http(
        gw.addr,
        "GET",
        &format!("{CT_BASE}/raw_positions"),
        "dev-alice",
        None,
    )
    .1;
    assert_eq!(project(&list_final["positions"]), expected_final);
    assert_eq!(project(&raw_final["positions"]), expected_final);
}
