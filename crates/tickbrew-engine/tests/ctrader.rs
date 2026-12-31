//! End to end: the built engine binary and the in-process Gateway against the scripted local cTrader server.
//!
//! One engine runs a real NautilusTrader node with the cTrader data and execution clients; the Gateway serves it
//! over HTTP and WebSocket. Scratch state (credentials files with mode 600, sockets, configuration) lives in
//! `tempfile` directories under the system temp dir, never in the worktree. Nothing here reaches a real venue: the
//! session's URL allow-list admits only the demo host and the loopback scripted server.

use std::{
    io::{BufRead, Read, Write},
    net::{SocketAddr, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command},
    sync::{Arc, Mutex, mpsc},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use prost::Message;
use serde_json::{Value, json};
use tickbrew_ctrader::{
    framing::wrap,
    pb::*,
    testing::{P, Script, Server, spawn, write_config},
};
use tungstenite::{Message as WsMessage, client::IntoClientRequest};

/// Engines are heavy (a full NautilusTrader node): tests run one at a time.
static SERIAL: Mutex<()> = Mutex::new(());

const ALICE: &str = "dev-alice";
const BOB: &str = "dev-bob";
const ACCOUNT: &str = "/v1/ns/adapter/cTrader/Fusion%20Markets/demo/10161651";
const VENUE_REFUSAL: &str = "TRADING_BAD_PRICE: price is too far from the market";

fn reply<M: Message>(req: P, res: P, m: &M) -> (u32, ProtoMessage) {
    (req as u32, wrap(res as u32, m, Some(String::new())))
}

/// What the scripted venue says about the account: Fusion Markets, login 10161651, hedged, USD, one open
/// position and the symbol EURUSD.
fn venue(live: bool) -> Vec<(u32, ProtoMessage)> {
    let entry = ProtoOaCtidTraderAccount {
        ctid_trader_account_id: 1,
        is_live: Some(live),
        trader_login: Some(10_161_651),
        broker_title_short: Some("Fusion Markets".into()),
        ..Default::default()
    };
    let trader = ProtoOaTrader {
        ctid_trader_account_id: 1,
        balance: 1_234_500,
        deposit_asset_id: 11,
        money_digits: Some(2),
        account_type: Some(ProtoOaAccountType::Hedged as i32),
        trader_login: Some(10_161_651),
        ..Default::default()
    };
    let light = ProtoOaLightSymbol {
        symbol_id: 1,
        symbol_name: Some("EURUSD".into()),
        description: Some("Euro vs US Dollar".into()),
        base_asset_id: Some(10),
        quote_asset_id: Some(11),
        symbol_category_id: Some(20),
        ..Default::default()
    };
    let full = ProtoOaSymbol {
        symbol_id: 1,
        digits: 5,
        pip_position: 4,
        step_volume: Some(1_000),
        min_volume: Some(1_000),
        lot_size: Some(10_000_000),
        ..Default::default()
    };
    let position = ProtoOaPosition {
        position_id: 701,
        trade_data: ProtoOaTradeData {
            symbol_id: 1,
            volume: 100_000,
            trade_side: ProtoOaTradeSide::Buy as i32,
            open_timestamp: Some(1_700_000_000_000),
            ..Default::default()
        },
        position_status: ProtoOaPositionStatus::PositionStatusOpen as i32,
        swap: 0,
        price: Some(1.10123),
        utc_last_update_timestamp: Some(1_700_000_200_000),
        ..Default::default()
    };
    vec![
        reply(
            P::ProtoOaGetAccountsByAccessTokenReq,
            P::ProtoOaGetAccountsByAccessTokenRes,
            &ProtoOaGetAccountListByAccessTokenRes {
                access_token: "x".into(),
                ctid_trader_account: vec![entry],
                ..Default::default()
            },
        ),
        reply(
            P::ProtoOaTraderReq,
            P::ProtoOaTraderRes,
            &ProtoOaTraderRes {
                ctid_trader_account_id: 1,
                trader,
                ..Default::default()
            },
        ),
        reply(
            P::ProtoOaReconcileReq,
            P::ProtoOaReconcileRes,
            &ProtoOaReconcileRes {
                ctid_trader_account_id: 1,
                position: vec![position],
                ..Default::default()
            },
        ),
        reply(
            P::ProtoOaSymbolsListReq,
            P::ProtoOaSymbolsListRes,
            &ProtoOaSymbolsListRes {
                ctid_trader_account_id: 1,
                symbol: vec![light],
                ..Default::default()
            },
        ),
        reply(
            P::ProtoOaSymbolByIdReq,
            P::ProtoOaSymbolByIdRes,
            &ProtoOaSymbolByIdRes {
                ctid_trader_account_id: 1,
                symbol: vec![full],
                ..Default::default()
            },
        ),
        reply(
            P::ProtoOaAssetListReq,
            P::ProtoOaAssetListRes,
            &ProtoOaAssetListRes {
                ctid_trader_account_id: 1,
                asset: vec![
                    ProtoOaAsset {
                        asset_id: 10,
                        name: "EUR".into(),
                        ..Default::default()
                    },
                    ProtoOaAsset {
                        asset_id: 11,
                        name: "USD".into(),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
        ),
        reply(
            P::ProtoOaAssetClassListReq,
            P::ProtoOaAssetClassListRes,
            &ProtoOaAssetClassListRes {
                ctid_trader_account_id: 1,
                asset_class: vec![ProtoOaAssetClass {
                    id: Some(1),
                    name: Some("Forex".into()),
                    ..Default::default()
                }],
                ..Default::default()
            },
        ),
        reply(
            P::ProtoOaSymbolCategoryReq,
            P::ProtoOaSymbolCategoryRes,
            &ProtoOaSymbolCategoryListRes {
                ctid_trader_account_id: 1,
                symbol_category: vec![ProtoOaSymbolCategory {
                    id: 20,
                    asset_class_id: 1,
                    name: "Majors".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        ),
    ]
}

/// The scripted venue on its own runtime thread, with a ticker pushing EURUSD spots while the test runs.
struct Venue {
    server: Arc<Server>,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Venue {
    fn start(live: bool) -> Self {
        Self::start_with_oms(live, ProtoOaAccountType::Hedged)
    }

    fn start_with_oms(live: bool, oms: ProtoOaAccountType) -> Self {
        let (tx, rx) = mpsc::channel();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let thread = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let server = Arc::new(spawn(Script::default()).await);
                let mut responses = venue(live);
                for (request, response) in &mut responses {
                    if *request == P::ProtoOaTraderReq as u32 {
                        let mut trader =
                            ProtoOaTraderRes::decode(response.payload.as_ref().unwrap().as_slice())
                                .unwrap();
                        trader.trader.account_type = Some(oms as i32);
                        *response = wrap(P::ProtoOaTraderRes as u32, &trader, Some(String::new()));
                    }
                }
                server.set_replace(responses);
                tx.send(Arc::clone(&server)).unwrap();
                let ticker = Arc::clone(&server);
                tokio::spawn(async move {
                    let mut n = 0u64;
                    loop {
                        n += 1;
                        let spot = ProtoOaSpotEvent {
                            ctid_trader_account_id: 1,
                            symbol_id: 1,
                            bid: Some(110_000 + n),
                            ask: Some(110_020 + n),
                            timestamp: Some(venue_ms()),
                            ..Default::default()
                        };
                        ticker.push(wrap(P::ProtoOaSpotEvent as u32, &spot, None));
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                });
                let _ = stopped.await;
            });
        });
        let server = rx.recv().unwrap();
        Self {
            server,
            stop: Some(stop),
            thread: Some(thread),
        }
    }

    fn url(&self) -> String {
        self.server.url.clone()
    }

    fn count(&self, t: P) -> usize {
        self.server.count(t as u32)
    }
}

impl Drop for Venue {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

const SYN: &str = r#"{"symbol":"SYN","tick_size":"0.25","size_increment":"1","quote_currency":"USD","start_price":"100.00","top_size":"10"}"#;

fn gateway_config(url: &str, credentials: &Path) -> String {
    format!(
        r#"{{"users":[{{"name":"alice","token":"dev-alice"}},{{"name":"bob","token":"dev-bob"}}],
            "accounts":[{{"id":"SIM-001","owner":"alice","currency":"USD","starting_balance":"1000000"}},
                        {{"id":"CT-1","owner":"bob"}}],
            "instruments":[{SYN}],
            "ctrader":[{{"id":"CT-1","credentials":{creds},"ctid_trader_account_id":1,"symbols":["EURUSD"],"url":"{url}"}}]}}"#,
        creds = serde_json::to_string(credentials.to_str().unwrap()).unwrap()
    )
}

struct Engine {
    child: Child,
    socket: PathBuf,
    config: PathBuf,
    log: PathBuf,
}

impl Engine {
    fn spawn(dir: &Path, config: &Path) -> Self {
        Self::spawn_at(dir, config, &dir.join("engine.sock"), &[])
    }

    /// An engine on an explicit socket path, with extra arguments; its standard error goes to `dir`.
    fn spawn_at(dir: &Path, config: &Path, socket: &Path, extra: &[&std::ffi::OsStr]) -> Self {
        let socket = socket.to_owned();
        let log = dir.join("engine.err");
        std::fs::File::create(&log).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
            .args(["--socket"])
            .arg(&socket)
            .arg("--config")
            .arg(config)
            .args(["--interval-ms", "100"])
            .args(extra)
            .stdout(std::fs::OpenOptions::new().append(true).open(&log).unwrap())
            .stderr(std::fs::OpenOptions::new().append(true).open(&log).unwrap())
            .spawn()
            .expect("spawn engine");
        Self {
            child,
            socket,
            config: config.to_owned(),
            log,
        }
    }

    /// The engine's exit status and standard error once it has exited (the test fails if it stays up).
    fn exit(mut self, within: Duration) -> (Option<i32>, String) {
        let deadline = Instant::now() + within;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return (
                    status.code(),
                    std::fs::read_to_string(&self.log).unwrap_or_default(),
                );
            }
            assert!(
                Instant::now() < deadline,
                "the engine kept running ({})",
                self.config.display()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The Gateway on its own runtime thread, connected to the engine socket.
struct Gateway {
    addr: SocketAddr,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Gateway {
    /// The tail of the engine's standard error, for a failure message.
    fn tail(log: &Path) -> String {
        let text = std::fs::read_to_string(log).unwrap_or_default();
        let lines: Vec<&str> = text.lines().collect();
        lines[lines.len().saturating_sub(40)..].join("\n")
    }

    fn start(config_file: &Path, socket: &Path) -> Self {
        let (tx, rx) = mpsc::channel();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let (config_file, socket) = (config_file.to_owned(), socket.to_owned());
        let thread = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let mut config = tickbrew_gateway::config::Config::dev(socket);
                config
                    .load_file(&config_file)
                    .expect("gateway configuration");
                let router = tickbrew_gateway::build(config)
                    .await
                    .expect("gateway build");
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                tx.send(listener.local_addr().unwrap()).unwrap();
                tokio::select! {
                    _ = tickbrew_gateway::serve(listener, router) => {}
                    _ = stopped => {}
                }
            });
        });
        let addr = rx
            .recv_timeout(Duration::from_secs(120))
            .expect("the gateway never came up");
        Self {
            addr,
            stop: Some(stop),
            thread: Some(thread),
        }
    }

    fn get(&self, path: &str, token: &str) -> (u16, Value) {
        http(self.addr, "GET", path, token, None)
    }

    fn post(&self, path: &str, token: &str, body: &Value) -> (u16, Value) {
        http(self.addr, "POST", path, token, Some(&body.to_string()))
    }

    /// Polls `path` until `pred` holds for its body.
    fn wait(
        &self,
        path: &str,
        token: &str,
        what: &str,
        pred: impl Fn(u16, &Value) -> bool,
    ) -> Value {
        self.wait_logged(None, path, token, what, pred)
    }

    fn wait_logged(
        &self,
        log: Option<&Path>,
        path: &str,
        token: &str,
        what: &str,
        pred: impl Fn(u16, &Value) -> bool,
    ) -> Value {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let (status, body) = self.get(path, token);
            if pred(status, &body) {
                return body;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {what}: {status} {body}\n{}",
                log.map(Self::tail).unwrap_or_default()
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

impl Drop for Gateway {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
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
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    let mut request = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nAuthorization: Bearer {token}\r\n"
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
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let text = String::from_utf8_lossy(&raw);
    let (head, body) = text.split_once("\r\n\r\n").expect("http response");
    (
        head.split_whitespace().nth(1).unwrap().parse().unwrap(),
        serde_json::from_str(body.trim()).unwrap_or(Value::Null),
    )
}

/// Opens a watch and returns its next `n` JSON frames.
fn watch(addr: SocketAddr, path: &str, token: &str, n: usize) -> Vec<Value> {
    let mut request = format!("ws://{addr}{path}").into_client_request().unwrap();
    request.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        format!("tickbrew.v1, bearer.{token}").parse().unwrap(),
    );
    let (mut socket, _) = tungstenite::connect(request).expect("websocket handshake");
    if let tungstenite::stream::MaybeTlsStream::Plain(tcp) = socket.get_mut() {
        tcp.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    }
    let mut frames = Vec::new();
    while frames.len() < n {
        match socket.read().expect("watch frame") {
            WsMessage::Text(t) => frames.push(serde_json::from_str(t.as_str()).unwrap()),
            WsMessage::Close(_) => break,
            _ => {}
        }
    }
    frames
}

struct Rig {
    _scratch: tempfile::TempDir,
    _credentials: tempfile::TempDir,
    venue: Venue,
    engine: Engine,
    gateway: Gateway,
}

fn rig() -> Rig {
    let scratch = tempfile::tempdir().unwrap();
    let creds_dir = tempfile::Builder::new()
        .prefix("ctrader-e2e-")
        .tempdir_in("/var/tmp")
        .unwrap();
    let credentials = write_config(&creds_dir, "demo", 0o600);
    let venue = Venue::start(false);
    let gateway_file = scratch.path().join("gateway.json");
    std::fs::write(&gateway_file, gateway_config(&venue.url(), &credentials)).unwrap();
    // The engine's part of the configuration is what `tickbrew serve` writes for its child.
    let mut config = tickbrew_gateway::config::Config::dev(PathBuf::from("unused"));
    config.load_file(&gateway_file).unwrap();
    let engine_file = scratch.path().join("engine-config.json");
    std::fs::write(&engine_file, config.engine_config_json()).unwrap();
    let engine = Engine::spawn(scratch.path(), &engine_file);
    wait_for_socket(&engine.socket);
    let gateway = Gateway::start(&gateway_file, &engine.socket);
    Rig {
        _scratch: scratch,
        _credentials: creds_dir,
        venue,
        engine,
        gateway,
    }
}

/// Waits until the engine has published its socket. The path is never probed with a connection: the engine
/// serves one client at a time, so a probe would take the slot and the Gateway could be answered `Busy`. The
/// engine links the path only after the listener is bound, so existence is enough.
fn wait_for_socket(socket: &Path) {
    let deadline = Instant::now() + Duration::from_secs(120);
    while !socket.exists() {
        assert!(
            Instant::now() < deadline,
            "the engine socket never appeared"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn paths(body: &Value) -> Vec<String> {
    body["results"]
        .as_array()
        .map(|r| {
            r.iter()
                .map(|x| x["path"].as_str().unwrap().to_owned())
                .collect()
        })
        .unwrap_or_default()
}

const TRADING_TYPES: [P; 5] = [
    P::ProtoOaNewOrderReq,
    P::ProtoOaAmendOrderReq,
    P::ProtoOaAmendPositionSltpReq,
    P::ProtoOaCancelOrderReq,
    P::ProtoOaClosePositionReq,
];

// S6: the account is announced under the name the venue delivers and only its owner finds it.
#[test]
fn the_ctrader_account_appears_under_its_delivered_name_for_its_owner_only() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let r = rig();
    let account = "adapter:/cTrader/Fusion%20Markets/demo/10161651";
    let found = r.gateway.wait(
        "/v1/ns/search?kind=account",
        BOB,
        "the announced account",
        |_, b| paths(b).iter().any(|p| p == account),
    );
    let entry = found["results"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["path"] == account)
        .unwrap();
    assert_eq!(
        (
            entry["adapter"].as_str(),
            entry["broker"].as_str(),
            entry["environment"].as_str()
        ),
        (Some("cTrader"), Some("Fusion Markets"), Some("demo"))
    );
    assert!(
        !paths(&r.gateway.get("/v1/ns/search?kind=account", ALICE).1)
            .iter()
            .any(|p| p == account),
        "another user's account is not listed"
    );
    assert_eq!(
        r.gateway.get(ACCOUNT, ALICE).0,
        403,
        "another user's account is forbidden"
    );
    let (status, body) = r.gateway.get(ACCOUNT, BOB);
    assert_eq!(status, 200, "{body}");
    // The instrument is announced with what the venue delivered.
    let instruments = r.gateway.get(&format!("{ACCOUNT}/instruments"), BOB).1;
    let eurusd = &instruments["instruments"][0];
    assert_eq!(eurusd["path"], format!("{account}/instruments/cfd/EURUSD"));
    assert_eq!(
        (eurusd["kind"].as_str(), eurusd["description"].as_str()),
        (Some("cfd"), Some("Euro vs US Dollar"))
    );
    assert_eq!(eurusd["lot_size"], "100000");
    assert_eq!(
        eurusd["attributes"],
        json!({"asset_class": "Forex", "category": "Majors"})
    );
    assert_eq!(eurusd["tick_size"], "0.00001");
    // The credentials never leave the engine: no response mentions the secrets.
    for secret in ["CID-SECRET", "CSEC-SECRET", "ACC-SECRET", "REF-SECRET"] {
        assert!(!body.to_string().contains(secret) && !instruments.to_string().contains(secret));
    }
    drop(r.engine);
}

// S6, S10: quotes of the venue reach a watcher scoped to the account, as decimal strings with the venue's time.
#[test]
fn quotes_balance_and_positions_of_the_ctrader_account_are_served_to_its_owner() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let r = rig();
    let quotes = format!("{ACCOUNT}/instruments/cfd/EURUSD/quotes");
    r.gateway
        .wait(&quotes, BOB, "the first quote", |s, _| s == 200);
    assert_eq!(r.gateway.get(&quotes, ALICE).0, 403);
    let frames = watch(r.gateway.addr, &quotes, BOB, 3);
    let quotes_seen: Vec<&Value> = frames.iter().filter(|f| f["type"] == "quote").collect();
    assert!(!quotes_seen.is_empty(), "{frames:?}");
    for q in &quotes_seen {
        assert_eq!(
            q["path"],
            "adapter:/cTrader/Fusion%20Markets/demo/10161651/instruments/cfd/EURUSD"
        );
        let (bid, ask) = (q["bid"].as_str().unwrap(), q["ask"].as_str().unwrap());
        assert!(
            bid.starts_with("1.1") && bid.len() == 7 && ask.starts_with("1.1") && ask.len() == 7,
            "{q}"
        );
        assert!(
            q["ts_event"].as_u64().unwrap() >= 1_700_000_000_000_000_000,
            "the venue's own time: {q}"
        );
    }
    // The balance of the venue, with moneyDigits applied.
    let balance = r
        .gateway
        .wait(&format!("{ACCOUNT}/balance"), BOB, "the balance", |s, _| {
            s == 200
        });
    assert_eq!(
        (balance["currency"].as_str(), balance["balance"].as_str()),
        (Some("USD"), Some("12345.00")),
        "{balance}"
    );
    // The position reconciled at startup, through the usual position translation.
    let positions = r.gateway.wait_logged(
        Some(&r.engine.log),
        &format!("{ACCOUNT}/positions"),
        BOB,
        "the reconciled position",
        |s, b| s == 200 && b["positions"].as_array().is_some_and(|p| !p.is_empty()),
    );
    let position = &positions["positions"][0];
    assert_eq!(
        (
            position["symbol"].as_str(),
            position["side"].as_str(),
            position["quantity"].as_str()
        ),
        (Some("EURUSD"), Some("long"), Some("1000")),
        "{positions}"
    );
    assert_eq!(r.gateway.get(&format!("{ACCOUNT}/positions"), ALICE).0, 403);
    // Reconciliation read the venue and wrote nothing.
    for t in TRADING_TYPES {
        assert_eq!(r.venue.count(t), 0, "{t:?} reached the venue");
    }
    // The simulated account is untouched by the cTrader one.
    let sim = r
        .gateway
        .get("/v1/ns/adapter/sim/TickBrew/sim/SIM-001/positions", ALICE);
    assert_eq!(sim.0, 200, "{:?}", sim.1);
    assert_eq!(sim.1["positions"].as_array().map(Vec::len), Some(0));
    drop(r.engine);
}

// S3 and S6: an order for the account reaches the venue as a new order request; the venue's refusal comes back as the
// order's rejection with its code and description verbatim, and no other trading request is sent.
#[test]
fn an_order_for_the_ctrader_account_reaches_the_venue_and_its_refusal_comes_back() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let r = rig();
    r.venue.server.set_queue(vec![(
        P::ProtoOaNewOrderReq as u32,
        wrap(
            P::ProtoOaOrderErrorEvent as u32,
            &ProtoOaOrderErrorEvent {
                ctid_trader_account_id: 1,
                error_code: "TRADING_BAD_PRICE".into(),
                description: Some("price is too far from the market".into()),
                ..Default::default()
            },
            Some(String::new()),
        ),
    )]);
    r.gateway.wait(
        &format!("{ACCOUNT}/instruments/cfd/EURUSD/quotes"),
        BOB,
        "the first quote",
        |s, _| s == 200,
    );
    let id = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b01";
    let (status, body) = r.gateway.post(
        &format!("{ACCOUNT}/orders"),
        BOB,
        &json!({"op":"submit","command_id":id,"instrument":"cfd/EURUSD","side":"buy","order_type":"limit","quantity":"1000","price":"1.00000"}),
    );
    assert_eq!(status, 202, "{body}");
    let orders = r.gateway.wait(
        &format!("{ACCOUNT}/orders"),
        BOB,
        "the rejection",
        |_, b| {
            b["orders"].as_array().is_some_and(|o| {
                o.iter().any(|o| {
                    o["command_id"] == id
                        && matches!(
                            o["state"].as_str(),
                            Some(
                                "filled"
                                    | "canceled"
                                    | "expired"
                                    | "denied"
                                    | "rejected"
                                    | "refused"
                                    | "unknown"
                            )
                        )
                })
            })
        },
    );
    let order = orders["orders"]
        .as_array()
        .unwrap()
        .iter()
        .find(|o| o["command_id"] == id)
        .unwrap();
    assert_eq!(order["state"], "rejected", "{order}");
    assert!(
        order["reason"].as_str().unwrap().contains(VENUE_REFUSAL),
        "{order}"
    );
    // Alice has no right on the account: her submit never reaches it.
    let (status, _) = r.gateway.post(&format!("{ACCOUNT}/orders"), ALICE, &json!({"op":"submit","command_id":"0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b02","instrument":"cfd/EURUSD","side":"buy","order_type":"market","quantity":"1000"}));
    assert_eq!(status, 403);
    // Only Bob's order was sent, as one new order request; nothing else that trades.
    assert_eq!(r.venue.count(P::ProtoOaNewOrderReq), 1);
    for t in TRADING_TYPES {
        if t != P::ProtoOaNewOrderReq {
            assert_eq!(r.venue.count(t), 0, "{t:?} reached the venue");
        }
    }
    drop(r.engine);
}

fn engine_with(config: &str) -> (tempfile::TempDir, Engine) {
    let scratch = tempfile::tempdir().unwrap();
    let file = scratch.path().join("engine-config.json");
    std::fs::write(&file, config).unwrap();
    let engine = Engine::spawn(scratch.path(), &file);
    (scratch, engine)
}

fn engine_config(credentials: &str, url: &str) -> String {
    format!(
        r#"{{"accounts":[{{"id":"SIM-001","currency":"USD","starting_balance":"1000"}}],"instruments":[{SYN}],
            "ctrader":[{{"id":"CT-1","credentials":{creds},"ctid_trader_account_id":1,"symbols":["EURUSD"],"url":"{url}"}}]}}"#,
        creds = serde_json::to_string(credentials).unwrap()
    )
}

// S2: a credentials file that is not a demo file, is open to others or is missing stops the engine before it
// opens its socket, with a message that names the account and holds no secret.
#[test]
fn bad_credentials_files_stop_the_engine_with_status_2_before_the_socket() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let venue = Venue::start(false);
    for (name, env, mode, needle) in [
        ("live file", "live", 0o600, "demo"),
        ("open mode", "demo", 0o644, "chmod 600"),
    ] {
        let dir = tempfile::Builder::new()
            .prefix("ctrader-e2e-")
            .tempdir_in("/var/tmp")
            .unwrap();
        let path = write_config(&dir, env, mode);
        let (scratch, engine) = engine_with(&engine_config(path.to_str().unwrap(), &venue.url()));
        let socket = engine.socket.clone();
        let (code, err) = engine.exit(Duration::from_secs(60));
        assert_eq!(code, Some(2), "{name}: {err}");
        assert!(
            err.contains("CT-1") && err.contains(needle),
            "{name}: {err}"
        );
        for secret in ["CID-SECRET", "CSEC-SECRET", "ACC-SECRET", "REF-SECRET"] {
            assert!(!err.contains(secret), "{name}: {secret} leaked");
        }
        assert!(!socket.exists(), "{name}: the socket was opened");
        drop(scratch);
    }
    let (_scratch, engine) = engine_with(&engine_config("/nonexistent/ctrader.toml", &venue.url()));
    let (code, err) = engine.exit(Duration::from_secs(60));
    assert_eq!(code, Some(2), "{err}");
    assert!(err.contains("CT-1") && err.contains("credentials"), "{err}");
    assert_eq!(
        venue.server.all_types().len(),
        0,
        "nothing was sent to the venue"
    );
}

// S2: an account the venue lists as live is refused: the engine fails to start and no account is authenticated.
#[test]
fn a_live_account_stops_the_engine_and_is_never_authenticated() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let venue = Venue::start(true);
    let dir = tempfile::Builder::new()
        .prefix("ctrader-e2e-")
        .tempdir_in("/var/tmp")
        .unwrap();
    let path = write_config(&dir, "demo", 0o600);
    let (_scratch, engine) = engine_with(&engine_config(path.to_str().unwrap(), &venue.url()));
    let (code, err) = engine.exit(Duration::from_secs(90));
    assert!(code.is_some_and(|c| c != 0), "{code:?} {err}");
    assert!(err.contains("live"), "{err}");
    assert_eq!(
        venue.count(P::ProtoOaAccountAuthReq),
        0,
        "a live account was authenticated"
    );
    for t in TRADING_TYPES {
        assert_eq!(venue.count(t), 0);
    }
    for secret in ["CID-SECRET", "CSEC-SECRET", "ACC-SECRET", "REF-SECRET"] {
        assert!(!err.contains(secret), "{secret} leaked");
    }
}

// S6: an unknown symbol is a startup error naming it.
#[test]
fn an_unknown_symbol_is_a_startup_error_naming_it() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let venue = Venue::start(false);
    let dir = tempfile::Builder::new()
        .prefix("ctrader-e2e-")
        .tempdir_in("/var/tmp")
        .unwrap();
    let path = write_config(&dir, "demo", 0o600);
    let config =
        engine_config(path.to_str().unwrap(), &venue.url()).replace("\"EURUSD\"", "\"NOSUCH\"");
    let (_scratch, engine) = engine_with(&config);
    let (code, err) = engine.exit(Duration::from_secs(90));
    assert!(code.is_some_and(|c| c != 0), "{code:?} {err}");
    assert!(err.contains("NOSUCH"), "{err}");
}

// S2: a `ctrader[].url` the allow-list refuses is a configuration error (status 2) before credentials are loaded
// and before the socket is bound.
#[test]
fn a_disallowed_url_is_a_configuration_error_before_anything_is_bound() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::Builder::new()
        .prefix("ctrader-e2e-")
        .tempdir_in("/var/tmp")
        .unwrap();
    let path = write_config(&dir, "demo", 0o600);
    let (_scratch, engine) = engine_with(&engine_config(
        path.to_str().unwrap(),
        "wss://live.ctraderapi.com:5035",
    ));
    let socket = engine.socket.clone();
    let (code, err) = engine.exit(Duration::from_secs(60));
    assert_eq!(code, Some(2), "{err}");
    assert!(err.contains("ctrader[0].url"), "{err}");
    assert!(!socket.exists(), "the socket was opened");
    for secret in ["CID-SECRET", "CSEC-SECRET", "ACC-SECRET", "REF-SECRET"] {
        assert!(!err.contains(secret), "{secret} leaked");
    }
}

// A startup failure after the node began (here the venue lists the account as live) leaves no socket file.
#[test]
fn a_ctrader_startup_failure_leaves_no_socket_file() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let venue = Venue::start(true);
    let dir = tempfile::Builder::new()
        .prefix("ctrader-e2e-")
        .tempdir_in("/var/tmp")
        .unwrap();
    let path = write_config(&dir, "demo", 0o600);
    let (_scratch, engine) = engine_with(&engine_config(path.to_str().unwrap(), &venue.url()));
    let socket = engine.socket.clone();
    let (code, err) = engine.exit(Duration::from_secs(90));
    assert!(code.is_some_and(|c| c != 0), "{code:?} {err}");
    assert!(!socket.exists(), "the socket file stayed on disk");
}

// The fail-fast checks still run before the node starts: a file that is not a socket is refused untouched, and
// the venue is never contacted.
#[test]
fn a_non_socket_file_at_the_path_fails_fast_before_the_node_starts() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let venue = Venue::start(false);
    let dir = tempfile::Builder::new()
        .prefix("ctrader-e2e-")
        .tempdir_in("/var/tmp")
        .unwrap();
    let path = write_config(&dir, "demo", 0o600);
    // The file exists before the engine is spawned, so the check cannot race with the write.
    let scratch = tempfile::tempdir().unwrap();
    let config = scratch.path().join("engine-config.json");
    std::fs::write(&config, engine_config(path.to_str().unwrap(), &venue.url())).unwrap();
    let socket = scratch.path().join("engine.sock");
    std::fs::write(&socket, "not a socket").unwrap();
    let engine = Engine::spawn_at(scratch.path(), &config, &socket, &[]);
    let (code, err) = engine.exit(Duration::from_secs(60));
    assert_eq!(code, Some(1), "{err}");
    assert!(err.contains("not a socket"), "{err}");
    assert_eq!(std::fs::read_to_string(&socket).unwrap(), "not a socket");
    assert_eq!(venue.server.all_types().len(), 0, "the node started anyway");
}

fn plain_config() -> String {
    format!(
        r#"{{"accounts":[{{"id":"SIM-001","currency":"USD","starting_balance":"1000"}}],"instruments":[{SYN}]}}"#
    )
}

// F2: a socket path whose parent directory is missing fails fast, before the node starts, with `bind`'s kind of
// error and the same exit code as the other fail-fast checks. The venue is never contacted.
#[test]
fn a_missing_socket_directory_fails_fast_before_the_node_starts() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let venue = Venue::start(false);
    let dir = tempfile::Builder::new()
        .prefix("ctrader-e2e-")
        .tempdir_in("/var/tmp")
        .unwrap();
    let path = write_config(&dir, "demo", 0o600);
    let scratch = tempfile::tempdir().unwrap();
    let config = scratch.path().join("engine-config.json");
    std::fs::write(&config, engine_config(path.to_str().unwrap(), &venue.url())).unwrap();
    let socket = scratch.path().join("missing").join("engine.sock");
    let engine = Engine::spawn_at(scratch.path(), &config, &socket, &[]);
    let started = Instant::now();
    let (code, err) = engine.exit(Duration::from_secs(60));
    assert_eq!(code, Some(1), "{err}");
    assert!(err.contains("binding"), "{err}");
    assert!(err.to_lowercase().contains("no such file"), "{err}");
    assert!(!socket.exists());
    assert_eq!(venue.server.all_types().len(), 0, "the node started anyway");
    // Fail-fast: well before a node could have connected and authenticated.
    assert!(started.elapsed() < Duration::from_secs(30));
}

// F3: an unopenable `--command-log` exits nonzero and leaves no socket file.
#[test]
fn an_unopenable_command_log_leaves_no_socket_file() {
    let scratch = tempfile::tempdir().unwrap();
    let config = scratch.path().join("engine-config.json");
    std::fs::write(&config, plain_config()).unwrap();
    let socket = scratch.path().join("engine.sock");
    let bad_log = scratch.path().join("missing").join("commands.log");
    let engine = Engine::spawn_at(
        scratch.path(),
        &config,
        &socket,
        &[std::ffi::OsStr::new("--command-log"), bad_log.as_os_str()],
    );
    let (code, err) = engine.exit(Duration::from_secs(60));
    assert!(code.is_some_and(|c| c != 0), "{code:?} {err}");
    assert!(err.contains("command log"), "{err}");
    assert!(!socket.exists(), "the socket file stayed on disk");
}

// F6: a credentials file inside a git working tree is a configuration error (status 2) that names the rule and
// the path, never the contents, before the socket is opened or the venue is contacted.
#[test]
fn a_credentials_file_inside_a_git_working_tree_stops_the_engine_with_status_2() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let venue = Venue::start(false);
    let dir = tempfile::Builder::new()
        .prefix("ctrader-e2e-")
        .tempdir_in("/var/tmp")
        .unwrap();
    std::fs::create_dir(dir.path().join(".git")).unwrap();
    let path = write_config(&dir, "demo", 0o600);
    let (_scratch, engine) = engine_with(&engine_config(path.to_str().unwrap(), &venue.url()));
    let socket = engine.socket.clone();
    let (code, err) = engine.exit(Duration::from_secs(60));
    assert_eq!(code, Some(2), "{err}");
    assert!(
        err.contains("CT-1")
            && err.contains("git working tree")
            && err.contains(path.to_str().unwrap()),
        "{err}"
    );
    for secret in ["CID-SECRET", "CSEC-SECRET", "ACC-SECRET", "REF-SECRET"] {
        assert!(!err.contains(secret), "{secret} leaked");
    }
    assert!(!socket.exists());
    assert_eq!(venue.server.all_types().len(), 0);
}

// F6: a symlink inside a git working tree that points to a file outside is refused as well.
#[test]
fn a_credentials_symlink_inside_a_git_working_tree_stops_the_engine_with_status_2() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let venue = Venue::start(false);
    let dir = tempfile::Builder::new()
        .prefix("ctrader-e2e-")
        .tempdir_in("/var/tmp")
        .unwrap();
    let real = write_config(&dir, "demo", 0o600);
    let repo = tempfile::Builder::new()
        .prefix("ctrader-e2e-repo-")
        .tempdir_in("/var/tmp")
        .unwrap();
    std::fs::create_dir(repo.path().join(".git")).unwrap();
    let link = repo.path().join("link-out.toml");
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let (_scratch, engine) = engine_with(&engine_config(link.to_str().unwrap(), &venue.url()));
    let socket = engine.socket.clone();
    let (code, err) = engine.exit(Duration::from_secs(60));
    assert_eq!(code, Some(2), "{err}");
    assert!(
        err.contains("CT-1") && err.contains("git working tree"),
        "{err}"
    );
    for secret in ["CID-SECRET", "CSEC-SECRET", "ACC-SECRET", "REF-SECRET"] {
        assert!(!err.contains(secret), "{secret} leaked");
    }
    assert!(!socket.exists());
    assert_eq!(venue.server.all_types().len(), 0);
}

// S7/S8: resolved OMS governs persisted and live settings through the scripted local venue.
#[test]
fn settings_use_resolved_ctrader_oms_at_startup_set_and_replay() {
    use std::io::BufReader;
    use std::os::unix::net::UnixStream;
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    for (oms, persisted) in [
        (ProtoOaAccountType::Hedged, true),
        (ProtoOaAccountType::Netted, true),
        (ProtoOaAccountType::Netted, false),
    ] {
        let scratch = tempfile::tempdir().unwrap();
        let creds = tempfile::Builder::new()
            .prefix("ctrader-e2e-")
            .tempdir_in("/var/tmp")
            .unwrap();
        let credentials = write_config(&creds, "demo", 0o600);
        let venue = Venue::start_with_oms(false, oms);
        let config = scratch.path().join("config.json");
        std::fs::write(
            &config,
            engine_config(credentials.to_str().unwrap(), &venue.url()),
        )
        .unwrap();
        let settings = scratch.path().join("settings.json");
        if persisted {
            std::fs::write(
                &settings,
                r#"{"v":1,"accounts":{"CT-1":{"position_mode":"netting","external_positions":"join"}}}"#,
            )
            .unwrap();
        }
        let socket = scratch.path().join("engine.sock");
        let engine = Engine::spawn_at(
            scratch.path(),
            &config,
            &socket,
            &[
                std::ffi::OsStr::new("--settings-file"),
                settings.as_os_str(),
            ],
        );
        if oms == ProtoOaAccountType::Netted && persisted {
            let (status, error) = engine.exit(Duration::from_secs(20));
            assert_eq!(status, Some(2));
            assert!(
                error.contains("CT-1") && error.contains("netting natively"),
                "{error}"
            );
            assert!(!socket.exists());
            continue;
        }
        wait_for_socket(&socket);
        let connect = || {
            let stream = UnixStream::connect(&socket).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            BufReader::new(stream)
        };
        let through_pong = |reader: &mut BufReader<UnixStream>| {
            let mut messages = Vec::new();
            loop {
                let mut line = String::new();
                assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                let message: Value = serde_json::from_str(&line).unwrap();
                let done = message["type"] == "pong";
                messages.push(message);
                if done {
                    return messages;
                }
            }
        };
        let mut client = connect();
        let id = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b01";
        writeln!(client.get_mut(), "{}", json!({"v":1,"type":"set_account_settings","command_id":id,"account":"CT-1","settings":{"position_mode":"netting","warnings_confirm":"off"}})).unwrap();
        writeln!(
            client.get_mut(),
            "{}",
            json!({"v":1,"type":"ping","nonce":1})
        )
        .unwrap();
        let messages = through_pong(&mut client);
        if oms == ProtoOaAccountType::Hedged && persisted {
            let position = messages
                .iter()
                .position(|m| m["type"] == "position_event" && m["position_id"] == "701")
                .expect("reconciliation precedes readiness");
            let virtual_position = messages
                .iter()
                .position(|m| {
                    m["type"] == "virtual_position"
                        && m["position_ids"]
                            .as_array()
                            .is_some_and(|ids| ids.contains(&json!("701")))
                })
                .expect("persisted netting announces reconciled membership before readiness");
            let settings = messages
                .iter()
                .position(|m| m["type"] == "account_settings")
                .unwrap();
            assert!(position < virtual_position && virtual_position < settings);
        }
        let answers: Vec<_> = messages.iter().filter(|m| m["command_id"] == id).collect();
        assert_eq!(answers.len(), 1, "{messages:?}");
        if oms == ProtoOaAccountType::Netted {
            assert_eq!(answers[0]["type"], "error");
            assert_eq!(answers[0]["code"], "unsupported_setting");
            assert!(!settings.exists());
        } else {
            assert_eq!(answers[0]["type"], "account_settings");
            assert_eq!(answers[0]["settings"]["position_mode"], "netting");
            assert_eq!(answers[0]["settings"]["warnings_confirm"], "off");
            client
                .get_mut()
                .shutdown(std::net::Shutdown::Write)
                .unwrap();
            let mut tail = String::new();
            client.read_to_string(&mut tail).unwrap();
            drop(client);
            let mut replay = connect();
            writeln!(
                replay.get_mut(),
                "{}",
                json!({"v":1,"type":"ping","nonce":2})
            )
            .unwrap();
            let messages = through_pong(&mut replay);
            assert!(
                messages.iter().all(|m| m["command_id"].is_null()),
                "{messages:?}"
            );
            assert!(
                messages.iter().any(|m| m["type"] == "account_settings"
                    && m["account"] == "CT-1"
                    && m["settings"]["position_mode"] == "netting"
                    && m["settings"]["warnings_confirm"] == "off"),
                "{messages:?}"
            );
            replay
                .get_mut()
                .shutdown(std::net::Shutdown::Write)
                .unwrap();
            let mut tail = String::new();
            replay.read_to_string(&mut tail).unwrap();
        }
        if oms == ProtoOaAccountType::Hedged {
            // Startup joined the external position. Raw must erase that membership on reconnect,
            // including after a later netting switch under `own`, which keeps external positions apart.
            for (n, mode) in ["raw", "netting"].into_iter().enumerate() {
                let mut client = connect();
                let id = format!("0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b{:02}", n + 10);
                writeln!(client.get_mut(), "{}", json!({"v":1,"type":"set_account_settings","command_id":id,"account":"CT-1","settings":{"position_mode":mode,"authority":"own"}})).unwrap();
                writeln!(
                    client.get_mut(),
                    "{}",
                    json!({"v":1,"type":"ping","nonce":3})
                )
                .unwrap();
                let messages = through_pong(&mut client);
                assert!(
                    messages
                        .iter()
                        .any(|m| m["type"] == "account_settings" && m["command_id"] == id)
                );
                client
                    .get_mut()
                    .shutdown(std::net::Shutdown::Write)
                    .unwrap();
                let mut tail = String::new();
                client.read_to_string(&mut tail).unwrap();
                drop(client);
                let mut replay = connect();
                writeln!(
                    replay.get_mut(),
                    "{}",
                    json!({"v":1,"type":"ping","nonce":4})
                )
                .unwrap();
                let messages = through_pong(&mut replay);
                let position = messages
                    .iter()
                    .find(|m| m["type"] == "position_event" && m["position_id"] == "701")
                    .expect("live external position replays");
                assert!(position.get("virtual_id").is_none(), "{messages:?}");
                replay
                    .get_mut()
                    .shutdown(std::net::Shutdown::Write)
                    .unwrap();
                let mut tail = String::new();
                replay.read_to_string(&mut tail).unwrap();
            }
        }
        for request in TRADING_TYPES {
            assert_eq!(venue.count(request), 0);
        }
    }
}

/// An engine over the scripted venue, which reports one open EURUSD position per `(id, label)`.
struct Direct {
    venue: Venue,
    engine: Engine,
    _scratch: tempfile::TempDir,
    _credentials: tempfile::TempDir,
}

/// Restarts in place, probing the listener because a killed engine leaves a stale socket.
fn restart_direct(d: &mut Direct, extra: &[&std::ffi::OsStr]) {
    d.engine.child.kill().unwrap();
    d.engine.child.wait().unwrap();
    d.engine = Engine::spawn_at(d._scratch.path(), &d.engine.config, &d.engine.socket, extra);
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        if let Some(status) = d.engine.child.try_wait().unwrap() {
            panic!(
                "restarted engine exited with {status}: {}",
                std::fs::read_to_string(&d.engine.log).unwrap()
            );
        }
        match std::os::unix::net::UnixStream::connect(&d.engine.socket) {
            Ok(stream) => {
                drop(stream);
                return;
            }
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::NotFound
                ) =>
            {
                assert!(
                    Instant::now() < deadline,
                    "restarted engine socket never accepted a connection: {error}: {}",
                    std::fs::read_to_string(&d.engine.log).unwrap()
                );
            }
            Err(error) => panic!("connecting to restarted engine: {error}"),
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn direct(oms: ProtoOaAccountType, positions: &[(i64, Option<&str>)]) -> Direct {
    direct_with_orders(oms, positions, Vec::new())
}

fn direct_with_orders(
    oms: ProtoOaAccountType,
    positions: &[(i64, Option<&str>)],
    orders: Vec<ProtoOaOrder>,
) -> Direct {
    let scratch = tempfile::tempdir().unwrap();
    let credentials_dir = tempfile::Builder::new()
        .prefix("ctrader-e2e-")
        .tempdir_in("/var/tmp")
        .unwrap();
    let credentials = write_config(&credentials_dir, "demo", 0o600);
    let venue = Venue::start_with_oms(false, oms);
    let mut responses = self::venue(false);
    for (request, response) in &mut responses {
        if *request == P::ProtoOaTraderReq as u32 {
            let mut trader =
                ProtoOaTraderRes::decode(response.payload.as_ref().unwrap().as_slice()).unwrap();
            trader.trader.account_type = Some(oms as i32);
            *response = wrap(P::ProtoOaTraderRes as u32, &trader, Some(String::new()));
        }
        if *request == P::ProtoOaReconcileReq as u32 {
            let mut snapshot =
                ProtoOaReconcileRes::decode(response.payload.as_ref().unwrap().as_slice()).unwrap();
            snapshot.order = orders.clone();
            let template = snapshot.position[0].clone();
            snapshot.position = positions
                .iter()
                .map(|(id, label)| {
                    let mut p = template.clone();
                    p.position_id = *id;
                    p.trade_data.label = label.map(str::to_owned);
                    p.trade_data.open_timestamp = Some(1_700_000_000_000);
                    p.utc_last_update_timestamp = Some(1_700_000_000_000);
                    p
                })
                .collect();
            *response = wrap(
                P::ProtoOaReconcileRes as u32,
                &snapshot,
                Some(String::new()),
            );
        }
    }
    venue.server.set_replace(responses);
    let config = scratch.path().join("config.json");
    std::fs::write(
        &config,
        engine_config(credentials.to_str().unwrap(), &venue.url()),
    )
    .unwrap();
    let settings = scratch.path().join("settings.json");
    let engine = Engine::spawn_at(
        scratch.path(),
        &config,
        &scratch.path().join("engine.sock"),
        &[
            std::ffi::OsStr::new("--settings-file"),
            settings.as_os_str(),
        ],
    );
    wait_for_socket(&engine.socket);
    Direct {
        venue,
        engine,
        _scratch: scratch,
        _credentials: credentials_dir,
    }
}

/// One protocol connection; `send` returns every line up to the answer of a following ping.
struct Line {
    stream: std::io::BufReader<std::os::unix::net::UnixStream>,
    nonce: u64,
    commands: u32,
    initial: Vec<Value>,
}

impl Line {
    fn connect(socket: &Path) -> Self {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let stream = std::os::unix::net::UnixStream::connect(socket).unwrap();
            let remaining = deadline.saturating_duration_since(Instant::now());
            // A zero timeout is an error to set.
            stream
                .set_read_timeout(Some(remaining.max(Duration::from_millis(1))))
                .unwrap();
            let mut stream = std::io::BufReader::new(stream);
            let mut first = String::new();
            assert_ne!(stream.read_line(&mut first).unwrap(), 0);
            let first: Value = serde_json::from_str(&first).unwrap();
            if first["type"] == "error"
                && first["code"] == "busy"
                && first["message"] == "another client is already connected"
            {
                assert!(Instant::now() < deadline, "client slot stayed busy for 5 s");
                std::thread::sleep(Duration::from_millis(10));
                continue;
            }
            assert_eq!(first["type"], "hello", "{first}");
            stream
                .get_mut()
                .set_read_timeout(Some(Duration::from_secs(20)))
                .unwrap();
            return Self {
                stream,
                nonce: 0,
                commands: 0,
                initial: vec![first],
            };
        }
    }

    fn command_id(&mut self) -> String {
        self.commands += 1;
        format!("0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4d{:04}", self.commands)
    }

    fn write(&mut self, message: &Value) {
        writeln!(self.stream.get_mut(), "{message}").unwrap();
    }

    fn read_until(&mut self, done: impl Fn(&Value) -> bool) -> Vec<Value> {
        let mut messages = std::mem::take(&mut self.initial);
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(
                !remaining.is_zero(),
                "read_until exceeded 20 s; last 20 messages: {:?}",
                &messages[messages.len().saturating_sub(20)..]
            );
            self.stream
                .get_mut()
                .set_read_timeout(Some(remaining))
                .unwrap();
            let mut line = String::new();
            let read = self.stream.read_line(&mut line).unwrap_or_else(|error| {
                panic!(
                    "read_until failed: {error}; last 20 messages: {:?}",
                    &messages[messages.len().saturating_sub(20)..]
                )
            });
            assert_ne!(read, 0, "{messages:?}");
            let message: Value = serde_json::from_str(&line).unwrap();
            let end = done(&message);
            messages.push(message);
            assert!(
                Instant::now() < deadline,
                "read_until exceeded 20 s; last 20 messages: {:?}",
                &messages[messages.len().saturating_sub(20)..]
            );
            if end {
                return messages;
            }
        }
    }

    fn settle(&mut self) -> Vec<Value> {
        self.nonce += 1;
        let nonce = self.nonce;
        self.write(&json!({"v":1,"type":"ping","nonce":nonce}));
        self.read_until(|m| m["type"] == "pong" && m["nonce"] == nonce)
    }

    /// Sends a command and returns its answer (`account_settings`, `command_received` or `error`) and
    /// everything read up to the following pong.
    fn command(&mut self, mut message: Value) -> (Value, Vec<Value>) {
        let id = self.command_id();
        message["v"] = json!(1);
        message["command_id"] = json!(id);
        self.write(&message);
        let mut messages = self.settle();
        let answered = |m: &Value| {
            m["command_id"] == id.as_str()
                && ["account_settings", "command_received", "error"]
                    .iter()
                    .any(|t| m["type"] == *t)
        };
        if !messages.iter().any(answered) {
            messages.extend(self.read_until(answered));
        }
        let answer = messages.iter().find(|m| answered(m)).unwrap().clone();
        (answer, messages)
    }

    fn set(&mut self, settings: Value) -> (Value, Vec<Value>) {
        self.command(json!({"type":"set_account_settings","account":"CT-1","settings":settings}))
    }

    fn close(&mut self, position: &str) -> Value {
        self.command(json!({"type":"close_position","account":"CT-1","position_id":position}))
            .0
    }
}

fn owners(messages: &[Value]) -> std::collections::BTreeMap<String, String> {
    messages
        .iter()
        .filter(|m| m["type"] == "position_event")
        .map(|m| {
            (
                m["position_id"].as_str().unwrap().to_owned(),
                m["owner"].as_str().unwrap_or("missing").to_owned(),
            )
        })
        .collect()
}

fn members(messages: &[Value]) -> Vec<String> {
    let line = messages
        .iter()
        .rfind(|m| m["type"] == "virtual_position")
        .expect("a virtual position");
    let mut ids: Vec<String> = line["position_ids"]
        .as_array()
        .unwrap()
        .iter()
        .map(|id| id.as_str().unwrap().to_owned())
        .collect();
    ids.sort();
    ids
}

fn refused(answer: &Value, code: &str, message: &str) {
    assert_eq!(answer["type"], "error", "{answer}");
    assert_eq!(answer["code"], code, "{answer}");
    assert!(
        answer["message"].as_str().unwrap().contains(message),
        "{answer}"
    );
}

// S9 (T10): the venue's label decides who opened a position the cache does not know, on every line and replay;
// `own` refuses to close and to adopt what TickBrew did not open, `full` does both.
#[test]
fn the_venue_label_decides_the_owner_and_authority_decides_what_is_reached() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let d = direct(
        ProtoOaAccountType::Hedged,
        &[(701, None), (702, Some("tickbrew")), (703, Some("other"))],
    );
    let expected: std::collections::BTreeMap<String, String> = [
        ("701", "external"),
        ("702", "tickbrew"),
        ("703", "external"),
    ]
    .map(|(a, b)| (a.to_owned(), b.to_owned()))
    .into();
    let mut line = Line::connect(&d.engine.socket);
    assert_eq!(owners(&line.settle()), expected);
    drop(line);
    // The replay to a later connection carries the same owners.
    let mut line = Line::connect(&d.engine.socket);
    assert_eq!(owners(&line.settle()), expected);

    assert_eq!(
        line.set(json!({"authority":"own"})).0["settings"]["authority"],
        "own"
    );
    let (answer, messages) = line.set(json!({"position_mode":"netting"}));
    assert_eq!(answer["type"], "account_settings", "{answer}");
    assert_eq!(members(&messages), ["702"]);
    refused(
        &line.set(json!({"authority":"full"})).0,
        "invalid_state",
        "authority",
    );
    // A patch that does not change the authority is not affected, and a refused patch saves nothing.
    refused(
        &line
            .set(json!({"authority":"full","warnings_popup":"off"}))
            .0,
        "invalid_state",
        "authority",
    );
    let answer = line
        .set(json!({"authority":"own","warnings_confirm":"off"}))
        .0;
    assert_eq!(answer["settings"]["warnings_popup"], "on", "{answer}");

    assert_eq!(
        line.set(json!({"position_mode":"raw","authority":"full"}))
            .0["type"],
        "account_settings"
    );
    let (answer, messages) = line.set(json!({"position_mode":"netting"}));
    assert_eq!(answer["type"], "account_settings", "{answer}");
    assert_eq!(members(&messages), ["701", "702", "703"]);
    refused(
        &line.set(json!({"authority":"own"})).0,
        "invalid_state",
        "authority",
    );
    assert_eq!(
        line.set(json!({"position_mode":"raw","authority":"own"})).0["type"],
        "account_settings"
    );

    refused(&line.close("701"), "not_owned", "701");
    refused(&line.close("703"), "not_owned", "703");
    assert_eq!(d.venue.count(P::ProtoOaClosePositionReq), 0);
    // TickBrew's own position, known only by its label, can be closed.
    assert_eq!(line.close("702")["type"], "command_received");
    assert_eq!(
        line.set(json!({"authority":"full"})).0["type"],
        "account_settings"
    );
    assert_eq!(line.close("701")["type"], "command_received");
    let deadline = Instant::now() + Duration::from_secs(20);
    while d.venue.count(P::ProtoOaClosePositionReq) < 2 {
        assert!(Instant::now() < deadline, "the closes never reached");
        std::thread::sleep(Duration::from_millis(20));
    }
}

// S9 (T10): with `netting` and only TickBrew's positions open, the authority may change.
#[test]
fn authority_changes_under_netting_when_every_position_is_tickbrew_s() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let d = direct(ProtoOaAccountType::Hedged, &[(702, Some("tickbrew"))]);
    let mut line = Line::connect(&d.engine.socket);
    for patch in [
        json!({"position_mode":"netting"}),
        json!({"authority":"own"}),
        json!({"authority":"full"}),
    ] {
        let answer = line.set(patch).0;
        assert_eq!(answer["type"], "account_settings", "{answer}");
    }
}

// S9 (T10): a natively netting account has no "only what TickBrew opened".
#[test]
fn own_is_refused_on_a_natively_netting_ctrader_account() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let d = direct(ProtoOaAccountType::Netted, &[]);
    let mut line = Line::connect(&d.engine.socket);
    refused(
        &line
            .set(json!({"authority":"own","warnings_confirm":"off"}))
            .0,
        "unsupported_setting",
        "the venue merges every order into one position",
    );
    let answer = line.set(json!({"warnings_popup":"off"})).0;
    assert_eq!(answer["settings"]["authority"], "full", "{answer}");
    assert_eq!(answer["settings"]["warnings_confirm"], "on", "{answer}");
}

// S4 and S9 (T10): the authority does not change under a panic close.
#[test]
fn authority_cannot_change_during_a_panic_close() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let d = direct(ProtoOaAccountType::Hedged, &[(701, None)]);
    let mut line = Line::connect(&d.engine.socket);
    line.settle();
    // The venue never answers the close, so the panic close stays active until its deadline.
    line.write(
        &json!({"v":1,"type":"panic_close","command_id":"0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5bff",
        "accounts":["CT-1"]}),
    );
    refused(
        &line.set(json!({"authority":"own"})).0,
        "invalid_state",
        "panic close",
    );
    let answer = line.set(json!({"warnings_popup":"off"})).0;
    assert_eq!(answer["type"], "account_settings", "{answer}");
    assert_eq!(answer["settings"]["authority"], "full", "{answer}");
}

// A panic close adopts a single close the venue has not answered, and sends none of its own.
#[test]
fn clx_adopts_a_single_close_in_flight_and_never_sends_a_second_one() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let d = direct(ProtoOaAccountType::Hedged, &[(701, Some("tickbrew"))]);
    // The venue takes the close and stays silent until the test releases the fill.
    d.venue
        .server
        .set_silent(vec![P::ProtoOaClosePositionReq as u32]);
    let mut line = Line::connect(&d.engine.socket);
    line.settle();
    let (answer, mut messages) =
        line.command(json!({"type":"close_position","account":"CT-1","position_id":"701"}));
    assert_eq!(answer["type"], "command_received", "{answer}");
    let close_id = answer["command_id"].clone();
    let deadline = Instant::now() + Duration::from_secs(20);
    while d.venue.count(P::ProtoOaClosePositionReq) == 0 {
        assert!(Instant::now() < deadline, "the close never reached");
        std::thread::sleep(Duration::from_millis(5));
    }
    let (answer, more) = line.command(json!({"type":"panic_close","accounts":["CT-1"]}));
    assert_eq!(answer["type"], "command_received", "{answer}");
    let id = answer["command_id"].clone();
    messages.extend(more);
    let planned = |m: &Value| m["type"] == "clx_plan" && m["command_id"] == id;
    if !messages.iter().any(planned) {
        messages.extend(line.read_until(planned));
    }
    // Adopted while the close is still in flight: the only action is the single close.
    let actions: Vec<&Value> = messages
        .iter()
        .filter(|m| planned(m))
        .flat_map(|m| m["actions"].as_array().unwrap())
        .collect();
    assert_eq!(actions.len(), 1, "{actions:?}");
    assert_eq!(actions[0]["target"], "position", "{actions:?}");
    assert_eq!(actions[0]["child_command_id"], close_id, "{actions:?}");
    let finished =
        |m: &Value| m["type"] == "clx_summary" && m["command_id"] == id && m["last"] != false;
    assert!(!messages.iter().any(finished), "{messages:?}");

    let fill = recovery_fill(
        911,
        701,
        ProtoOaTradeSide::Sell,
        0,
        Some("tickbrew"),
        venue_ms(),
    );
    d.venue
        .server
        .push(wrap(P::ProtoOaExecutionEvent as u32, &fill, None));
    messages.extend(line.read_until(finished));
    messages.extend(line.settle());

    assert!(
        !messages.iter().any(|m| m["type"] == "error"),
        "{messages:?}"
    );
    let results: Vec<&Value> = messages
        .iter()
        .filter(|m| m["type"] == "clx_summary" && m["command_id"] == id)
        .flat_map(|m| m["results"].as_array().unwrap())
        .collect();
    assert_eq!(results.len(), 1, "{results:?}");
    assert_eq!(results[0]["outcome"], "closed", "{results:?}");
    let events = |kind: &str, event: &str| -> Vec<&Value> {
        messages
            .iter()
            .filter(|m| m["type"] == kind && m["event"] == event)
            .collect()
    };
    let submitted = events("order_event", "submitted");
    assert_eq!(
        submitted.len(),
        1,
        "exactly one closing order: {messages:?}"
    );
    assert_eq!(submitted[0]["command_id"], close_id, "{submitted:?}");
    assert_eq!(events("order_event", "filled").len(), 1, "{messages:?}");
    assert_eq!(events("position_event", "closed").len(), 1, "{messages:?}");
    assert_eq!(d.venue.count(P::ProtoOaClosePositionReq), 1);
    assert_eq!(d.venue.count(P::ProtoOaNewOrderReq), 0);
    assert_eq!(d.venue.count(P::ProtoOaCancelOrderReq), 0);
}

// S2, S4, S7: an unlabelled position and working order are external; own never sends venue requests for them.
#[test]
fn clx_own_never_closes_or_cancels_unlabelled_venue_items() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let order = ProtoOaOrder {
        order_id: 801,
        trade_data: ProtoOaTradeData {
            symbol_id: 1,
            volume: 100_000,
            trade_side: ProtoOaTradeSide::Buy as i32,
            open_timestamp: Some(1_700_000_000_000),
            ..Default::default()
        },
        order_type: ProtoOaOrderType::Limit as i32,
        order_status: ProtoOaOrderStatus::OrderStatusAccepted as i32,
        limit_price: Some(1.095),
        time_in_force: Some(ProtoOaTimeInForce::GoodTillCancel as i32),
        utc_last_update_timestamp: Some(1_700_000_100_000),
        ..Default::default()
    };
    let d = direct_with_orders(ProtoOaAccountType::Hedged, &[(701, None)], vec![order]);
    let mut line = Line::connect(&d.engine.socket);
    assert_eq!(
        line.set(json!({"authority":"own"})).0["type"],
        "account_settings"
    );
    let (answer, mut messages) = line.command(json!({"type":"panic_close","accounts":["CT-1"]}));
    assert_eq!(answer["type"], "command_received");
    let id = answer["command_id"].clone();
    let finished =
        |m: &Value| m["type"] == "clx_summary" && m["command_id"] == id && m["last"] != false;
    if !messages.iter().any(finished) {
        messages.extend(line.read_until(finished));
    }
    messages.extend(line.settle());
    let results: Vec<_> = messages
        .iter()
        .filter(|m| m["type"] == "clx_summary" && m["command_id"] == id)
        .flat_map(|m| m["results"].as_array().unwrap())
        .collect();
    assert_eq!(results.len(), 2, "{messages:?}");
    for result in &results {
        assert_eq!(result["outcome"], "left_external");
        assert_eq!(result["action"]["child_command_id"], "");
    }
    assert!(
        results
            .iter()
            .any(|r| r["action"]["target"] == "position" && r["action"]["target_id"] == "701")
    );
    assert!(results.iter().any(|r| r["action"]["target"] == "order"));
    assert_eq!(d.venue.count(P::ProtoOaClosePositionReq), 0);
    assert_eq!(d.venue.count(P::ProtoOaCancelOrderReq), 0);
}

// S2, S4, S7: a reconciled unlabelled order is visible and individually cancelable under full only.
#[test]
fn external_reconciled_order_cancel_reaches_fake_venue_under_full_only() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    for own in [false, true] {
        let order = ProtoOaOrder {
            order_id: 801,
            trade_data: ProtoOaTradeData {
                symbol_id: 1,
                volume: 100_000,
                trade_side: ProtoOaTradeSide::Buy as i32,
                open_timestamp: Some(1_700_000_000_000),
                ..Default::default()
            },
            order_type: ProtoOaOrderType::Limit as i32,
            order_status: ProtoOaOrderStatus::OrderStatusAccepted as i32,
            limit_price: Some(1.095),
            time_in_force: Some(ProtoOaTimeInForce::GoodTillCancel as i32),
            utc_last_update_timestamp: Some(1_700_000_100_000),
            ..Default::default()
        };
        let d = direct_with_orders(ProtoOaAccountType::Hedged, &[], vec![order]);
        let mut line = Line::connect(&d.engine.socket);
        let initial = line.settle();
        let external = initial
            .iter()
            .find(|m| m["type"] == "external_order")
            .expect("reconciled external working order");
        assert_eq!(external["owner"], "external");
        assert_eq!(external["state"], "working");
        assert_eq!(external["venue_order_id"], "801");
        let id = external["order_id"].clone();
        if own {
            assert_eq!(
                line.set(json!({"authority":"own"})).0["type"],
                "account_settings"
            );
        }
        let (answer, mut messages) =
            line.command(json!({"type":"cancel_external_order","account":"CT-1","order_id":id}));
        if own {
            assert_eq!(answer["code"], "not_owned");
            messages.extend(line.settle());
            assert_eq!(d.venue.count(P::ProtoOaCancelOrderReq), 0);
        } else {
            assert_eq!(answer["type"], "command_received");
            if !messages
                .iter()
                .any(|m| m["type"] == "external_order" && m["cancel"]["state"] == "pending")
            {
                messages.extend(line.read_until(|m| {
                    m["type"] == "external_order" && m["cancel"]["state"] == "pending"
                }));
            }
            // A following repeated command must never dispatch another venue request.
            line.write(&json!({"v":1,"type":"cancel_external_order","command_id":answer["command_id"],"account":"CT-1","order_id":id}));
            line.read_until(|m| m["type"] == "command_received" && m["duplicate"] == true);
            let deadline = Instant::now() + Duration::from_secs(5);
            while d.venue.count(P::ProtoOaCancelOrderReq) == 0 && Instant::now() < deadline {
                std::thread::yield_now();
            }
            assert_eq!(d.venue.count(P::ProtoOaCancelOrderReq), 1);
        }
    }
}

// S8-S10 (T12): the venue's FIFO price and NautilusTrader's weighted average remain distinct.
#[test]
fn venue_entry_price_survives_an_add_a_fifo_reduction_and_replay() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let r = direct(ProtoOaAccountType::Hedged, &[(701, Some("tickbrew"))]);
    let mut line = Line::connect(&r.engine.socket);
    let initial = line.settle();
    let first = initial
        .iter()
        .find(|m| m["type"] == "position_event")
        .unwrap();
    assert_eq!(first["venue_avg_px_open"], "1.10123");
    assert_eq!(first["avg_px_open"], "1.10123");
    assert_eq!(
        line.set(json!({"position_mode":"netting"})).0["type"],
        "account_settings"
    );
    let mut previous_ts = 0_i64;
    for (n, side, volume, remaining, fill_price, venue_price, event) in [
        (
            1,
            ProtoOaTradeSide::Buy,
            100_000,
            200_000,
            1.10323,
            1.10223,
            "changed",
        ),
        (
            2,
            ProtoOaTradeSide::Sell,
            100_000,
            100_000,
            1.10423,
            1.10323,
            "changed",
        ),
        (
            3,
            ProtoOaTradeSide::Sell,
            100_000,
            0,
            1.10423,
            1.10323,
            "closed",
        ),
    ] {
        // Fills must follow NautilusTrader's synthetic opening, which uses the engine's startup clock.
        let ts = i64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap()
        .max(previous_ts + 1);
        previous_ts = ts;
        let data = ProtoOaTradeData {
            symbol_id: 1,
            volume,
            trade_side: side as i32,
            label: Some("tickbrew".into()),
            open_timestamp: Some(ts),
            ..Default::default()
        };
        let position = ProtoOaPosition {
            position_id: 701,
            trade_data: ProtoOaTradeData {
                volume: remaining,
                trade_side: ProtoOaTradeSide::Buy as i32,
                open_timestamp: Some(1_700_000_000_000),
                ..data.clone()
            },
            position_status: if remaining == 0 {
                ProtoOaPositionStatus::PositionStatusClosed
            } else {
                ProtoOaPositionStatus::PositionStatusOpen
            } as i32,
            price: Some(venue_price),
            utc_last_update_timestamp: Some(ts),
            ..Default::default()
        };
        // The venue answers with the position as of this fill from before the fill is pushed.
        r.venue.server.set_replace(recovery_responses(
            ProtoOaReconcileRes {
                ctid_trader_account_id: 1,
                position: if remaining == 0 {
                    Vec::new()
                } else {
                    vec![position.clone()]
                },
                ..Default::default()
            },
            &[],
        ));
        r.venue.server.push(wrap(
            P::ProtoOaExecutionEvent as u32,
            &ProtoOaExecutionEvent {
                ctid_trader_account_id: 1,
                execution_type: ProtoOaExecutionType::OrderFilled as i32,
                order: Some(ProtoOaOrder {
                    order_id: 800 + n,
                    trade_data: data.clone(),
                    order_type: ProtoOaOrderType::Market as i32,
                    order_status: ProtoOaOrderStatus::OrderStatusFilled as i32,
                    execution_price: Some(fill_price),
                    executed_volume: Some(volume),
                    position_id: Some(701),
                    utc_last_update_timestamp: Some(ts),
                    ..Default::default()
                }),
                position: Some(position),
                deal: Some(ProtoOaDeal {
                    deal_id: 900 + n,
                    order_id: 800 + n,
                    position_id: 701,
                    symbol_id: 1,
                    volume,
                    filled_volume: volume,
                    trade_side: side as i32,
                    create_timestamp: ts,
                    execution_timestamp: ts,
                    execution_price: Some(fill_price),
                    deal_status: ProtoOaDealStatus::Filled as i32,
                    commission: Some(0),
                    money_digits: Some(2),
                    ..Default::default()
                }),
                ..Default::default()
            },
            None,
        ));
        let messages = line.read_until(|m| m["type"] == "position_event" && m["event"] == event);
        let position = messages.last().unwrap();
        assert_eq!(position["avg_px_open"], "1.10223", "{messages:?}");
        if remaining == 0 {
            assert!(position.get("venue_avg_px_open").is_none(), "{position}");
        } else {
            assert_eq!(
                position["venue_avg_px_open"],
                venue_price.to_string(),
                "{position}"
            );
        }
        let projections = line.read_until(|m| {
            m["type"] == "virtual_position"
                && m["state"] == if remaining == 0 { "closed" } else { "open" }
        });
        let projection = projections.last().unwrap();
        if remaining != 0 {
            assert_eq!(projection["avg_px_open"], "1.10223", "{projection}");
            assert_eq!(projection["quantity"], if n == 1 { "2000" } else { "1000" });
        }
        assert!(
            projection.get("venue_avg_px_open").is_none(),
            "{projection}"
        );
        if n == 2 {
            line.stream
                .get_mut()
                .shutdown(std::net::Shutdown::Write)
                .unwrap();
            let mut tail = String::new();
            line.stream.read_to_string(&mut tail).unwrap();
            drop(line);
            line = Line::connect(&r.engine.socket);
            let replay = line.settle();
            let p = replay
                .iter()
                .find(|m| m["type"] == "position_event" && m["position_id"] == "701")
                .unwrap();
            assert_eq!(p["avg_px_open"], "1.10223");
            assert_eq!(p["venue_avg_px_open"], "1.10323");
        }
    }
}

fn venue_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis()
        .try_into()
        .unwrap()
}

fn recovery_fill(
    order_id: i64,
    position_id: i64,
    side: ProtoOaTradeSide,
    remaining: i64,
    label: Option<&str>,
    ts: i64,
) -> ProtoOaExecutionEvent {
    let closing = side == ProtoOaTradeSide::Sell;
    let data = ProtoOaTradeData {
        symbol_id: 1,
        volume: 100_000,
        trade_side: side as i32,
        label: label.map(str::to_owned),
        open_timestamp: Some(ts),
        ..Default::default()
    };
    ProtoOaExecutionEvent {
        ctid_trader_account_id: 1,
        execution_type: ProtoOaExecutionType::OrderFilled as i32,
        order: Some(ProtoOaOrder {
            order_id,
            trade_data: data.clone(),
            order_type: ProtoOaOrderType::Market as i32,
            order_status: ProtoOaOrderStatus::OrderStatusFilled as i32,
            time_in_force: Some(ProtoOaTimeInForce::ImmediateOrCancel as i32),
            executed_volume: Some(100_000),
            execution_price: Some(1.10123),
            closing_order: Some(closing),
            position_id: Some(position_id),
            utc_last_update_timestamp: Some(ts),
            ..Default::default()
        }),
        position: Some(ProtoOaPosition {
            position_id,
            trade_data: ProtoOaTradeData {
                volume: remaining,
                trade_side: ProtoOaTradeSide::Buy as i32,
                ..data
            },
            position_status: if remaining == 0 {
                ProtoOaPositionStatus::PositionStatusClosed
            } else {
                ProtoOaPositionStatus::PositionStatusOpen
            } as i32,
            price: Some(1.10123),
            utc_last_update_timestamp: Some(ts),
            ..Default::default()
        }),
        deal: Some(ProtoOaDeal {
            deal_id: order_id + 10_000,
            order_id,
            position_id,
            symbol_id: 1,
            volume: 100_000,
            filled_volume: 100_000,
            trade_side: side as i32,
            create_timestamp: ts,
            execution_timestamp: ts,
            execution_price: Some(1.10123),
            deal_status: ProtoOaDealStatus::Filled as i32,
            commission: Some(0),
            money_digits: Some(2),
            close_position_detail: closing.then(|| ProtoOaClosePositionDetail {
                entry_price: 1.10123,
                closed_volume: Some(100_000),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn recovery_responses(
    snapshot: ProtoOaReconcileRes,
    events: &[ProtoOaExecutionEvent],
) -> Vec<(u32, ProtoMessage)> {
    let mut responses = venue(false);
    responses.retain(|(t, _)| *t != P::ProtoOaReconcileReq as u32);
    responses.extend([
        reply(P::ProtoOaReconcileReq, P::ProtoOaReconcileRes, &snapshot),
        reply(
            P::ProtoOaDealListReq,
            P::ProtoOaDealListRes,
            &ProtoOaDealListRes {
                ctid_trader_account_id: 1,
                deal: events.iter().filter_map(|e| e.deal.clone()).collect(),
                has_more: false,
                ..Default::default()
            },
        ),
        reply(
            P::ProtoOaOrderListReq,
            P::ProtoOaOrderListRes,
            &ProtoOaOrderListRes {
                ctid_trader_account_id: 1,
                order: events.iter().filter_map(|e| e.order.clone()).collect(),
                has_more: false,
                ..Default::default()
            },
        ),
    ]);
    responses
}

/// Stops holding the order lists and answers the one asked last with `orders`.
fn release_order_list_with(venue: &Venue, orders: Vec<ProtoOaOrder>) {
    venue.server.set_silent(vec![]);
    let id = venue
        .server
        .log
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find(|(_, m)| m.payload_type == P::ProtoOaOrderListReq as u32)
        .expect("no order list request to answer")
        .1
        .client_msg_id
        .clone();
    let answer = ProtoOaOrderListRes {
        ctid_trader_account_id: 1,
        order: orders,
        has_more: false,
        ..Default::default()
    };
    venue
        .server
        .push(wrap(P::ProtoOaOrderListRes as u32, &answer, id));
}

/// Stops holding the order lists and answers the one asked last.
fn release_order_list(venue: &Venue, order: ProtoOaOrder) {
    release_order_list_with(venue, vec![order]);
}

fn wait_recovery_log(engine: &Engine, state: &str, previous: usize) {
    let expected = format!("account CT-1 reconciliation {state}");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let log = std::fs::read_to_string(&engine.log).unwrap();
        if log.matches(&expected).count() > previous {
            return;
        }
        assert!(Instant::now() < deadline, "missing {expected}: {log}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn recovery_working_order(id: i64, price: f64) -> ProtoOaOrder {
    let mut order = recovery_fill(id, 701, ProtoOaTradeSide::Buy, 0, None, venue_ms())
        .order
        .unwrap();
    order.order_type = ProtoOaOrderType::Limit as i32;
    order.order_status = ProtoOaOrderStatus::OrderStatusAccepted as i32;
    order.limit_price = Some(price);
    order.executed_volume = Some(0);
    order.position_id = None;
    order.time_in_force = Some(ProtoOaTimeInForce::GoodTillCancel as i32);
    order
}

// S13: the venue link state of the account is announced on its own, with no order or position to report.
#[test]
fn a_cut_link_and_its_recovery_are_announced_without_any_trading_command() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let d = direct(ProtoOaAccountType::Hedged, &[]);
    d.venue.server.set_replace(recovery_responses(
        ProtoOaReconcileRes {
            ctid_trader_account_id: 1,
            ..Default::default()
        },
        &[],
    ));
    let is_link = |m: &Value, state: &str, connected: bool| {
        m["type"] == "account_link" && m["state"] == state && m["connected"] == connected
    };
    let mut line = Line::connect(&d.engine.socket);
    let replay = line.settle();
    let links: Vec<_> = replay
        .iter()
        .filter(|m| m["type"] == "account_link")
        .collect();
    // One line, for the cTrader account only: the simulated SIM-001 has no link.
    assert_eq!(links.len(), 1, "{replay:?}");
    assert_eq!(links[0]["account"], "CT-1");
    assert!(is_link(links[0], "current", true), "{replay:?}");
    let position = |kind: &str| replay.iter().position(|m| m["type"] == kind).unwrap();
    assert!(position("account_update") < position("account_link"));
    // Part of the replay, in its place: not a line that happens to arrive after it.
    assert!(
        position("account_link") < position("account_settings"),
        "{replay:?}"
    );

    d.venue.server.kick();
    let mut messages = line.read_until(|m| is_link(m, "current", true));
    messages.extend(line.settle());
    let links: Vec<_> = messages
        .iter()
        .filter(|m| m["type"] == "account_link")
        .collect();
    assert!(links.iter().all(|m| m["account"] == "CT-1"), "{messages:?}");
    let cut = links
        .iter()
        .position(|m| is_link(m, "catching_up", false))
        .unwrap_or_else(|| panic!("the cut link was not announced: {links:?}"));
    assert!(cut + 1 < links.len(), "{links:?}");
    assert!(is_link(links.last().unwrap(), "current", true), "{links:?}");
    // Never the same pair twice in a row.
    for pair in links.windows(2) {
        assert!(
            pair[0]["state"] != pair[1]["state"] || pair[0]["connected"] != pair[1]["connected"],
            "{links:?}"
        );
    }
    for request in TRADING_TYPES {
        assert_eq!(d.venue.count(request), 0);
    }
}

// S2/S4/S13: recovered fills use the ordinary event path and survive a fresh startup.
#[test]
fn lost_link_recovers_changed_closed_and_new_positions_and_an_unknown_submit_once() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut d = direct_with_orders(
        ProtoOaAccountType::Hedged,
        &[(701, Some("tickbrew")), (702, Some("tickbrew"))],
        vec![
            recovery_working_order(805, 1.09),
            recovery_working_order(806, 1.09),
        ],
    );
    let mut line = Line::connect(&d.engine.socket);
    line.settle();
    wait_recovery_log(&d.engine, "Current", 0);
    line.set(json!({"position_mode":"netting", "netting_entries":"one_per_entry"}));
    d.venue
        .server
        .set_silent(vec![P::ProtoOaNewOrderReq as u32]);
    let (answer, _) = line.command(
        json!({"type":"submit_order", "account":"CT-1", "symbol":"EURUSD",
        "side":"buy", "order_type":"market", "quantity":"1000", "stop_in_market":"reject"}),
    );
    assert_eq!(answer["type"], "command_received", "{answer}");
    // Cut only after receipt: a lost answer must never become a request that was never sent.
    let deadline = Instant::now() + Duration::from_secs(5);
    while d.venue.count(P::ProtoOaNewOrderReq) == 0 {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    let request = d
        .venue
        .server
        .requests::<ProtoOaNewOrderReq>(P::ProtoOaNewOrderReq)
        .pop()
        .unwrap();
    assert_eq!(request.position_id, None, "{request:?}");
    let ts = venue_ms();
    let mut events = vec![
        recovery_fill(801, 701, ProtoOaTradeSide::Sell, 0, Some("tickbrew"), ts),
        recovery_fill(
            802,
            702,
            ProtoOaTradeSide::Buy,
            200_000,
            Some("tickbrew"),
            ts + 1,
        ),
        recovery_fill(803, 703, ProtoOaTradeSide::Buy, 100_000, None, ts + 2),
        recovery_fill(
            804,
            704,
            ProtoOaTradeSide::Buy,
            100_000,
            Some("tickbrew"),
            ts + 3,
        ),
    ];
    events[3].order.as_mut().unwrap().client_order_id = request.client_order_id;
    let changed = recovery_working_order(805, 1.095);
    let mut canceled = recovery_working_order(806, 1.09);
    canceled.order_status = ProtoOaOrderStatus::OrderStatusCancelled as i32;
    let opened = recovery_working_order(807, 1.085);
    let snapshot = ProtoOaReconcileRes {
        ctid_trader_account_id: 1,
        position: events
            .iter()
            .skip(1)
            .filter_map(|e| e.position.clone())
            .collect(),
        order: vec![changed.clone(), opened.clone()],
        ..Default::default()
    };
    let mut history = events.clone();
    history.extend(
        [changed, canceled, opened]
            .into_iter()
            .map(|order| ProtoOaExecutionEvent {
                order: Some(order),
                ..Default::default()
            }),
    );
    d.venue
        .server
        .set_replace(recovery_responses(snapshot, &history));
    d.venue.server.kick();
    wait_recovery_log(&d.engine, "Current", 1);
    // The reports reach the client in no order relative to a ping: wait for each line itself.
    let external = |id: &'static str| {
        move |m: &Value| m["type"] == "external_order" && m["venue_order_id"] == id
    };
    // The startup already listed 805 and 806: only what they became counts.
    let recovered: [&dyn Fn(&Value) -> bool; 5] = [
        &move |m| external("805")(m) && m["price"] == "1.09500",
        &move |m| external("806")(m) && m["state"] == "canceled",
        &external("807"),
        &|m| m["type"] == "virtual_position" && m["quantity"] == "4000",
        &|m| m["type"] == "position_event" && m["position_id"] == "704",
    ];
    let mut messages: Vec<Value> = Vec::new();
    loop {
        let missing: Vec<_> = recovered
            .iter()
            .filter(|wanted| !messages.iter().any(wanted))
            .collect();
        if missing.is_empty() {
            break;
        }
        messages.extend(line.read_until(|m| missing.iter().any(|wanted| wanted(m))));
    }
    messages.extend(line.settle());
    for (id, event, owner, quantity) in [
        ("701", "closed", "tickbrew", "0"),
        ("702", "changed", "tickbrew", "2000"),
        ("703", "opened", "external", "1000"),
        ("704", "opened", "tickbrew", "1000"),
    ] {
        let lines: Vec<_> = messages
            .iter()
            .filter(|m| {
                m["type"] == "position_event" && m["position_id"] == id && m["event"] == event
            })
            .collect();
        assert_eq!(lines.len(), 1, "{messages:?}");
        assert_eq!(lines[0]["owner"], owner);
        assert_eq!(lines[0]["quantity"], quantity);
    }
    assert_eq!(
        messages
            .iter()
            .filter(|m| m["type"] == "order_event"
                && m["command_id"] == answer["command_id"]
                && m["event"] == "filled")
            .count(),
        1,
        "{messages:?}"
    );
    assert!(
        messages
            .iter()
            .any(|m| m["type"] == "virtual_position" && m["quantity"] == "4000"),
        "{messages:?}"
    );
    for (id, state, price) in [
        ("805", "working", "1.09500"),
        ("806", "canceled", "1.09000"),
        ("807", "working", "1.08500"),
    ] {
        let orders: Vec<_> = messages
            .iter()
            .filter(|m| {
                m["type"] == "external_order"
                    && m["venue_order_id"] == id
                    && m["state"] == state
                    && m["price"] == price
            })
            .collect();
        assert_eq!(orders.len(), 1, "{messages:?}");
        assert_eq!(orders[0]["owner"], "external");
    }
    assert_eq!(d.venue.count(P::ProtoOaNewOrderReq), 1);
    assert_eq!(d.venue.count(P::ProtoOaClosePositionReq), 0);
    assert_eq!(d.venue.count(P::ProtoOaCancelOrderReq), 0);
    drop(line);
    let settings = d._scratch.path().join("settings.json");
    restart_direct(
        &mut d,
        &[
            std::ffi::OsStr::new("--settings-file"),
            settings.as_os_str(),
        ],
    );
    let mut restarted = Line::connect(&d.engine.socket);
    let replay = restarted.settle();
    assert_eq!(
        owners(&replay),
        [
            ("702".into(), "tickbrew".into()),
            // cTrader positions without the TickBrew label are external, including at startup.
            ("703".into(), "external".into()),
            ("704".into(), "tickbrew".into())
        ]
        .into()
    );
    for (id, quantity) in [("702", "2000"), ("703", "1000"), ("704", "1000")] {
        assert!(
            replay.iter().any(|m| m["type"] == "position_event"
                && m["position_id"] == id
                && m["quantity"] == quantity),
            "{replay:?}"
        );
    }
    assert!(
        replay
            .iter()
            .any(|m| m["type"] == "virtual_position" && m["quantity"] == "4000"),
        "{replay:?}"
    );
    let working: std::collections::BTreeSet<_> = replay
        .iter()
        .filter(|m| m["type"] == "external_order" && m["state"] == "working")
        .map(|m| m["venue_order_id"].as_str().unwrap())
        .collect();
    assert_eq!(working, ["805", "807"].into());
}

// S13: pin the synthetic-opening time guard for external and prior-process TickBrew fills.
#[test]
fn report_fill_before_startup_opening_is_incomplete_and_later_fill_is_current() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    for own in [false, true] {
        for older in [true, false] {
            let label = own.then_some("tickbrew");
            let mut working =
                recovery_fill(801, 701, ProtoOaTradeSide::Buy, 200_000, label, venue_ms());
            let order = working.order.as_mut().unwrap();
            order.order_type = ProtoOaOrderType::Limit as i32;
            order.order_status = ProtoOaOrderStatus::OrderStatusAccepted as i32;
            order.limit_price = Some(1.10123);
            order.executed_volume = Some(0);
            order.time_in_force = Some(ProtoOaTimeInForce::GoodTillCancel as i32);
            order.client_order_id = own.then(|| "prior-process".into());
            let d = direct_with_orders(
                ProtoOaAccountType::Hedged,
                &[(701, label)],
                vec![order.clone()],
            );
            let mut line = Line::connect(&d.engine.socket);
            line.settle();
            wait_recovery_log(&d.engine, "Current", 0);
            let mut fill = recovery_fill(
                801,
                701,
                ProtoOaTradeSide::Buy,
                200_000,
                label,
                venue_ms() + if older { -60_000 } else { 1 },
            );
            fill.order.as_mut().unwrap().client_order_id = own.then(|| "prior-process".into());
            let snapshot = ProtoOaReconcileRes {
                ctid_trader_account_id: 1,
                position: vec![fill.position.clone().unwrap()],
                ..Default::default()
            };
            d.venue
                .server
                .set_replace(recovery_responses(snapshot, &[]));
            d.venue
                .server
                .push(wrap(P::ProtoOaExecutionEvent as u32, &fill, None));
            wait_recovery_log(
                &d.engine,
                if older { "Incomplete" } else { "Current" },
                usize::from(!older),
            );
            drop(line);
            let mut replay = Line::connect(&d.engine.socket);
            let messages = replay.settle();
            let position = messages
                .iter()
                .find(|m| m["type"] == "position_event" && m["position_id"] == "701")
                .unwrap();
            assert_eq!(
                position["quantity"],
                if older { "1000" } else { "2000" },
                "{messages:?}"
            );
            // cTrader labels prove TickBrew ownership; an absent label means external.
            assert_eq!(position["owner"], if own { "tickbrew" } else { "external" });
            assert_eq!(d.venue.count(P::ProtoOaNewOrderReq), 0);
        }
    }
}

/// TickBrew's position 701 as a snapshot carries it.
fn recovery_position(volume: i64) -> ProtoOaPosition {
    recovery_fill(
        800,
        701,
        ProtoOaTradeSide::Buy,
        volume,
        Some("tickbrew"),
        venue_ms(),
    )
    .position
    .unwrap()
}

// S13: the empty placeholder of a pending order is no position to compare.
#[test]
fn a_pending_order_s_placeholder_leaves_the_recovered_account_current() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let d = direct(ProtoOaAccountType::Hedged, &[(701, Some("tickbrew"))]);
    let mut line = Line::connect(&d.engine.socket);
    line.settle();
    wait_recovery_log(&d.engine, "Current", 0);
    let mut pending = recovery_working_order(805, 1.09);
    pending.position_id = Some(709);
    let mut placeholder = recovery_position(100_000);
    placeholder.position_id = 709;
    placeholder.position_status = ProtoOaPositionStatus::PositionStatusCreated as i32;
    let snapshot = ProtoOaReconcileRes {
        ctid_trader_account_id: 1,
        position: vec![recovery_position(100_000), placeholder],
        order: vec![pending],
        ..Default::default()
    };
    d.venue
        .server
        .set_replace(recovery_responses(snapshot, &[]));
    d.venue.server.kick();
    wait_recovery_log(&d.engine, "Current", 1);
}

// S2/S13: an order event without an executed deal changes no position, so it hides no difference.
#[test]
fn order_events_during_a_comparison_leave_a_real_difference_incomplete() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    for oms in [ProtoOaAccountType::Hedged, ProtoOaAccountType::Netted] {
        let d = direct(oms, &[(701, Some("tickbrew"))]);
        let mut line = Line::connect(&d.engine.socket);
        line.settle();
        wait_recovery_log(&d.engine, "Current", 0);
        // The venue holds more than the node and no deal explains it.
        let snapshot = ProtoOaReconcileRes {
            ctid_trader_account_id: 1,
            position: vec![recovery_position(300_000)],
            ..Default::default()
        };
        let reads = d.venue.count(P::ProtoOaReconcileReq);
        d.venue
            .server
            .set_replace(recovery_responses(snapshot, &[]));
        d.venue.server.kick();
        let deadline = Instant::now() + Duration::from_secs(10);
        while d.venue.count(P::ProtoOaReconcileReq) == reads {
            assert!(Instant::now() < deadline, "{oms:?}: no recovery read");
            std::thread::sleep(Duration::from_millis(10));
        }
        for (kind, price) in [
            (ProtoOaExecutionType::OrderAccepted, 1.09),
            (ProtoOaExecutionType::OrderReplaced, 1.095),
            (ProtoOaExecutionType::OrderCancelled, 1.095),
        ] {
            let mut order = recovery_working_order(805, price);
            order.position_id = Some(701);
            if kind == ProtoOaExecutionType::OrderCancelled {
                order.order_status = ProtoOaOrderStatus::OrderStatusCancelled as i32;
            }
            let event = ProtoOaExecutionEvent {
                ctid_trader_account_id: 1,
                execution_type: kind as i32,
                order: Some(order),
                ..Default::default()
            };
            d.venue
                .server
                .push(wrap(P::ProtoOaExecutionEvent as u32, &event, None));
        }
        // The cancel on the line proves that the three events were processed.
        line.read_until(|m| {
            m["type"] == "external_order"
                && m["venue_order_id"] == "805"
                && m["state"] == "canceled"
        });
        let log = std::fs::read_to_string(&d.engine.log).unwrap();
        assert!(
            !log.contains("account CT-1 reconciliation Incomplete"),
            "{oms:?}: the comparison ended before the events were processed: {log}"
        );
        wait_recovery_log(&d.engine, "Incomplete", 0);
        let log = std::fs::read_to_string(&d.engine.log).unwrap();
        assert_eq!(
            log.matches("account CT-1 reconciliation Current").count(),
            1,
            "{oms:?}: {log}"
        );
    }
}

// S4/S13: an order the node holds as open, which neither list has any more, is asked for by its id.
#[test]
fn an_order_in_neither_list_nor_snapshot_is_ended_by_its_details() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let d = direct_with_orders(
        ProtoOaAccountType::Hedged,
        &[(701, Some("tickbrew"))],
        vec![recovery_working_order(805, 1.09)],
    );
    let mut line = Line::connect(&d.engine.socket);
    line.settle();
    wait_recovery_log(&d.engine, "Current", 0);
    let snapshot = ProtoOaReconcileRes {
        ctid_trader_account_id: 1,
        position: vec![recovery_position(100_000)],
        ..Default::default()
    };
    let mut ended = recovery_working_order(805, 1.09);
    ended.order_status = ProtoOaOrderStatus::OrderStatusCancelled as i32;
    let mut responses = recovery_responses(snapshot, &[]);
    responses.push(reply(
        P::ProtoOaOrderDetailsReq,
        P::ProtoOaOrderDetailsRes,
        &ProtoOaOrderDetailsRes {
            ctid_trader_account_id: 1,
            order: ended,
            ..Default::default()
        },
    ));
    d.venue.server.set_replace(responses);
    d.venue.server.kick();
    wait_recovery_log(&d.engine, "Current", 1);
    line.read_until(|m| {
        m["type"] == "external_order" && m["venue_order_id"] == "805" && m["state"] == "canceled"
    });
    let asked = d
        .venue
        .server
        .requests::<ProtoOaOrderDetailsReq>(P::ProtoOaOrderDetailsReq);
    assert_eq!(
        asked.iter().map(|r| r.order_id).collect::<Vec<_>>(),
        [805],
        "{asked:?}"
    );
    assert_eq!(d.venue.count(P::ProtoOaCancelOrderReq), 0);
}

// S4/S13: a returned transport is not proof that the account has caught up.
#[test]
fn panic_close_right_after_link_returns_reports_the_unchecked_account() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut d = direct_with_orders(ProtoOaAccountType::Hedged, &[(701, None)], vec![]);
    let mut config: Value =
        serde_json::from_str(&std::fs::read_to_string(&d.engine.config).unwrap()).unwrap();
    config["clx_deadline_ms"] = json!(500);
    std::fs::write(&d.engine.config, serde_json::to_vec(&config).unwrap()).unwrap();
    restart_direct(&mut d, &[]);
    let mut line = Line::connect(&d.engine.socket);
    line.settle();
    wait_recovery_log(&d.engine, "Current", 0);
    assert_eq!(
        line.set(json!({"authority":"own"})).0["type"],
        "account_settings"
    );
    let before = d.venue.count(P::ProtoOaOrderListReq);
    d.venue
        .server
        .set_silent(vec![P::ProtoOaOrderListReq as u32]);
    d.venue.server.kick();
    let deadline = Instant::now() + Duration::from_secs(10);
    while d.venue.count(P::ProtoOaOrderListReq) == before {
        assert!(Instant::now() < deadline, "the link never returned");
        std::thread::sleep(Duration::from_millis(5));
    }
    // The first recovery order-list request proves authentication completed and the link is up.
    let (answer, mut messages) = line.command(json!({"type":"panic_close","accounts":["CT-1"]}));
    assert_eq!(answer["type"], "command_received", "{answer}");
    let id = answer["command_id"].clone();
    let finished =
        |m: &Value| m["type"] == "clx_summary" && m["command_id"] == id && m["last"] != false;
    if !messages.iter().any(finished) {
        messages.extend(line.read_until(finished));
    }
    let summary = messages.iter().find(|m| finished(m)).unwrap();
    assert_eq!(
        summary["incomplete_accounts"],
        json!([{"account":"CT-1","reason":"catching up after a lost link"}])
    );
    let results = summary["results"].as_array().unwrap();
    assert_eq!(results.len(), 1, "{summary}");
    assert_eq!(results[0]["outcome"], "left_external");
    assert_eq!(results[0]["action"]["target_id"], "701");
    assert_eq!(results[0]["action"]["child_command_id"], "");
    for request in TRADING_TYPES {
        assert_eq!(d.venue.count(request), 0);
    }
}

// S4/S13: an add to the same venue position can outlive a close of its old volume.
#[test]
fn panic_close_replans_after_recovery_and_the_last_old_volume_fill() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut d = direct_with_orders(
        ProtoOaAccountType::Hedged,
        &[(701, Some("tickbrew"))],
        vec![],
    );
    let mut config: Value =
        serde_json::from_str(&std::fs::read_to_string(&d.engine.config).unwrap()).unwrap();
    config["clx_deadline_ms"] = json!(3000);
    std::fs::write(&d.engine.config, serde_json::to_vec(&config).unwrap()).unwrap();
    restart_direct(&mut d, &[]);
    let mut line = Line::connect(&d.engine.socket);
    line.settle();
    wait_recovery_log(&d.engine, "Current", 0);
    let ts = venue_ms();
    // A same-side entry naming 701 adds to 701, as cTrader does on a hedging account.
    let added = recovery_fill(
        910,
        701,
        ProtoOaTradeSide::Buy,
        200_000,
        Some("tickbrew"),
        ts,
    );
    d.venue.server.set_replace(recovery_responses(
        ProtoOaReconcileRes {
            ctid_trader_account_id: 1,
            position: vec![added.position.clone().unwrap()],
            ..Default::default()
        },
        std::slice::from_ref(&added),
    ));
    // The catch-up cannot end before its first order list is answered, below.
    d.venue
        .server
        .set_silent(vec![P::ProtoOaOrderListReq as u32]);
    let before = d.venue.count(P::ProtoOaOrderListReq);
    d.venue.server.kick();
    let deadline = Instant::now() + Duration::from_secs(10);
    while d.venue.count(P::ProtoOaOrderListReq) == before {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(5));
    }
    let (answer, mut messages) = line.command(json!({"type":"panic_close","accounts":["CT-1"]}));
    assert_eq!(answer["type"], "command_received", "{answer}");
    let id = answer["command_id"].clone();
    while d.venue.count(P::ProtoOaClosePositionReq) == 0 {
        assert!(Instant::now() < deadline, "no initial close");
        std::thread::sleep(Duration::from_millis(5));
    }
    release_order_list(&d.venue, added.order.unwrap());
    wait_recovery_log(&d.engine, "Current", 1);
    let initial = d
        .venue
        .server
        .requests::<ProtoOaClosePositionReq>(P::ProtoOaClosePositionReq);
    assert_eq!(initial.len(), 1, "one close at a time");
    assert_eq!((initial[0].position_id, initial[0].volume), (701, 100_000));
    // The old-volume close fills only after recovery. The remaining volume equals the original volume.
    let first = recovery_fill(
        911,
        701,
        ProtoOaTradeSide::Sell,
        100_000,
        Some("tickbrew"),
        venue_ms(),
    );
    let second = recovery_fill(
        912,
        701,
        ProtoOaTradeSide::Sell,
        0,
        Some("tickbrew"),
        venue_ms() + 1,
    );
    d.venue.server.set_queue(vec![reply(
        P::ProtoOaClosePositionReq,
        P::ProtoOaExecutionEvent,
        &second,
    )]);
    d.venue
        .server
        .push(wrap(P::ProtoOaExecutionEvent as u32, &first, None));
    let finished =
        |m: &Value| m["type"] == "clx_summary" && m["command_id"] == id && m["last"] != false;
    if !messages.iter().any(finished) {
        messages.extend(line.read_until(finished));
    }
    let summary = messages.iter().find(|m| finished(m)).unwrap();
    assert!(summary.get("incomplete_accounts").is_none(), "{summary}");
    let results = summary["results"].as_array().unwrap();
    assert_eq!(results.len(), 2, "{summary}");
    assert_eq!(results[0]["outcome"], "rejected", "{summary}");
    assert_eq!(results[1]["outcome"], "closed", "{summary}");
    assert_ne!(
        results[0]["action"]["child_command_id"],
        results[1]["action"]["child_command_id"]
    );
    let closes = d
        .venue
        .server
        .requests::<ProtoOaClosePositionReq>(P::ProtoOaClosePositionReq);
    assert_eq!(closes.len(), 2);
    assert!(
        closes
            .iter()
            .all(|c| c.position_id == 701 && c.volume == 100_000)
    );
    assert_eq!(d.venue.count(P::ProtoOaNewOrderReq), 0);
    assert_eq!(d.venue.count(P::ProtoOaCancelOrderReq), 0);
}

/// A Unix-socket byte proxy between the Gateway and the engine that can be cut and restored.
struct EngineProxy {
    listen: PathBuf,
    allow: Arc<std::sync::atomic::AtomicBool>,
    stop: Arc<std::sync::atomic::AtomicBool>,
    active: Arc<Mutex<Vec<std::os::unix::net::UnixStream>>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl EngineProxy {
    fn start(listen: &Path, target: PathBuf) -> Self {
        use std::{
            net::Shutdown,
            os::unix::net::{UnixListener, UnixStream},
            sync::atomic::{AtomicBool, Ordering},
        };
        let listener = UnixListener::bind(listen).unwrap();
        let allow = Arc::new(AtomicBool::new(true));
        let stop = Arc::new(AtomicBool::new(false));
        let active: Arc<Mutex<Vec<UnixStream>>> = Arc::default();
        let (allowed, stopped, streams) =
            (Arc::clone(&allow), Arc::clone(&stop), Arc::clone(&active));
        let thread = std::thread::spawn(move || {
            for client in listener.incoming().map_while(Result::ok) {
                if stopped.load(Ordering::SeqCst) {
                    let _ = client.shutdown(Shutdown::Both);
                    break;
                }
                let server = allowed
                    .load(Ordering::SeqCst)
                    .then(|| UnixStream::connect(&target).ok())
                    .flatten();
                let Some(server) = server else {
                    let _ = client.shutdown(Shutdown::Both);
                    continue;
                };
                streams
                    .lock()
                    .unwrap()
                    .extend([client.try_clone().unwrap(), server.try_clone().unwrap()]);
                proxy_pipe(client.try_clone().unwrap(), server.try_clone().unwrap());
                proxy_pipe(server, client);
            }
        });
        Self {
            listen: listen.to_owned(),
            allow,
            stop,
            active,
            thread: Some(thread),
        }
    }

    fn cut(&self) {
        self.allow.store(false, std::sync::atomic::Ordering::SeqCst);
        for stream in self.active.lock().unwrap().drain(..) {
            let _ = stream.shutdown(std::net::Shutdown::Both);
        }
    }

    fn restore(&self) {
        self.allow.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

impl Drop for EngineProxy {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        self.cut();
        let _ = std::os::unix::net::UnixStream::connect(&self.listen);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn proxy_pipe(mut from: std::os::unix::net::UnixStream, mut to: std::os::unix::net::UnixStream) {
    std::thread::spawn(move || {
        let mut buf = [0u8; 4096];
        while let Ok(n) = from.read(&mut buf) {
            if n == 0 || to.write_all(&buf[..n]).is_err() {
                break;
            }
        }
        let _ = to.shutdown(std::net::Shutdown::Both);
    });
}

/// A WebSocket watch kept open across engine link cuts and restarts, recording every JSON frame seen.
struct OpenWatch {
    socket: tungstenite::WebSocket<tungstenite::stream::MaybeTlsStream<TcpStream>>,
    seen: Vec<Value>,
}

impl OpenWatch {
    fn open(addr: SocketAddr, path: &str, token: &str) -> Self {
        let mut request = format!("ws://{addr}{path}").into_client_request().unwrap();
        request.headers_mut().insert(
            "Sec-WebSocket-Protocol",
            format!("tickbrew.v1, bearer.{token}").parse().unwrap(),
        );
        let (socket, _) = tungstenite::connect(request).expect("websocket handshake");
        Self {
            socket,
            seen: Vec::new(),
        }
    }

    /// Reads new frames until one satisfies `pred`, within a 30 s limit.
    fn until(&mut self, what: &str, pred: impl Fn(&Value) -> bool) -> Value {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(
                !remaining.is_zero(),
                "timed out waiting for watch frame ({what}); seen: {:?}",
                self.seen
            );
            if let tungstenite::stream::MaybeTlsStream::Plain(tcp) = self.socket.get_mut() {
                tcp.set_read_timeout(Some(remaining.max(Duration::from_millis(1))))
                    .unwrap();
            }
            match self.socket.read() {
                Ok(WsMessage::Text(t)) => {
                    let frame: Value = serde_json::from_str(t.as_str()).unwrap();
                    self.seen.push(frame.clone());
                    if pred(&frame) {
                        return frame;
                    }
                }
                Ok(WsMessage::Ping(payload)) => {
                    let _ = self.socket.send(WsMessage::Pong(payload));
                }
                Ok(WsMessage::Close(frame)) => {
                    panic!(
                        "watch closed while waiting for {what} ({frame:?}); seen: {:?}",
                        self.seen
                    );
                }
                Ok(_) => {}
                Err(tungstenite::Error::Io(e))
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    assert!(
                        Instant::now() < deadline,
                        "timed out waiting for watch frame ({what}); seen: {:?}",
                        self.seen
                    );
                }
                Err(e) => {
                    panic!(
                        "watch read error while waiting for {what}: {e}; seen: {:?}",
                        self.seen
                    );
                }
            }
        }
    }

    /// Returns a matching frame already seen at or after `from`, or waits for a new one.
    fn since_or_until(&mut self, from: usize, what: &str, pred: impl Fn(&Value) -> bool) -> Value {
        if let Some(frame) = self.seen[from..].iter().find(|f| pred(f)) {
            return frame.clone();
        }
        self.until(what, pred)
    }
}

fn trading_counts(venue: &Venue) -> [usize; 5] {
    TRADING_TYPES.map(|t| venue.count(t))
}

fn reconcile_positions(ids: &[i64]) -> ProtoOaReconcileRes {
    let positions = ids
        .iter()
        .map(|&position_id| ProtoOaPosition {
            position_id,
            trade_data: ProtoOaTradeData {
                symbol_id: 1,
                volume: 100_000,
                trade_side: ProtoOaTradeSide::Buy as i32,
                open_timestamp: Some(1_700_000_000_000),
                ..Default::default()
            },
            position_status: ProtoOaPositionStatus::PositionStatusOpen as i32,
            swap: 0,
            price: Some(1.10123),
            utc_last_update_timestamp: Some(1_700_000_200_000),
            ..Default::default()
        })
        .collect();
    ProtoOaReconcileRes {
        ctid_trader_account_id: 1,
        position: positions,
        ..Default::default()
    }
}

/// Reads the engine's `--command-log` NDJSON file.
fn command_log_lines(log: &Path) -> Vec<Value> {
    std::fs::read_to_string(log)
        .unwrap()
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// Asserts that no actionable trading command was read twice by the engine, each `expected` id was read once,
/// and none of `absent` was ever read.
fn assert_command_log(log: &Path, expected: &[&str], absent: &[&str]) {
    let mut counts: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    for line in command_log_lines(log) {
        if matches!(
            line["type"].as_str(),
            Some(
                "submit_order"
                    | "modify_order"
                    | "close_position"
                    | "keep_side"
                    | "set_account_settings"
                    | "cancel_order"
                    | "cancel_external_order"
                    | "panic_close"
            )
        ) {
            *counts
                .entry(line["command_id"].as_str().unwrap().to_ascii_lowercase())
                .or_default() += 1;
        }
    }
    assert!(
        counts.values().all(|&n| n == 1),
        "a command was read more than once: {counts:?}"
    );
    for id in expected {
        assert_eq!(counts.get(*id), Some(&1), "expected {id} once: {counts:?}");
    }
    for id in absent {
        assert_eq!(counts.get(*id), None, "unexpected {id}: {counts:?}");
    }
}

/// Submits a working limit buy order on the cTrader account via Gateway and confirms it from the scripted venue.
fn submit_working_limit_order(
    gateway: &Gateway,
    venue: &Venue,
    command_id: &str,
    venue_order_id: i64,
    price: f64,
) {
    let before = venue.count(P::ProtoOaNewOrderReq);
    let (status, body) = gateway.post(
        &format!("{ACCOUNT}/orders"),
        BOB,
        &json!({
            "op": "submit",
            "command_id": command_id,
            "instrument": "cfd/EURUSD",
            "side": "buy",
            "order_type": "limit",
            "quantity": "1000",
            "price": format!("{price:.5}"),
        }),
    );
    assert_eq!(status, 202, "{body}");
    let deadline = Instant::now() + Duration::from_secs(15);
    while venue.count(P::ProtoOaNewOrderReq) == before {
        assert!(
            Instant::now() < deadline,
            "new order never reached the venue"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let req = venue
        .server
        .requests::<ProtoOaNewOrderReq>(P::ProtoOaNewOrderReq)
        .pop()
        .unwrap();
    let mut order = recovery_working_order(venue_order_id, price);
    order.client_order_id = req.client_order_id;
    order.trade_data.label = req.label;
    venue.server.push(wrap(
        P::ProtoOaExecutionEvent as u32,
        &ProtoOaExecutionEvent {
            ctid_trader_account_id: 1,
            execution_type: ProtoOaExecutionType::OrderAccepted as i32,
            order: Some(order),
            ..Default::default()
        },
        None,
    ));
    gateway.wait(
        &format!("{ACCOUNT}/orders/{command_id}"),
        BOB,
        "working limit order accepted",
        |s, b| s == 200 && b["order"]["state"] == "accepted",
    );
}

// S4, S5, S8 (R8b item 1 & 3): cutting and restoring the link between the Gateway and the same cTrader engine
// moves the open position, working order and `<account>/link` watch through `unknown` and back to their real
// state, refuses commands with 503 while cut, reads no command twice and sends nothing to the venue.
#[test]
fn gateway_reconnect_to_same_engine_restores_ctrader_position_order_and_link() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let scratch = tempfile::tempdir().unwrap();
    let creds_dir = tempfile::Builder::new()
        .prefix("ctrader-e2e-")
        .tempdir_in("/var/tmp")
        .unwrap();
    let credentials = write_config(&creds_dir, "demo", 0o600);
    let venue = Venue::start(false);
    let gateway_file = scratch.path().join("gateway.json");
    std::fs::write(&gateway_file, gateway_config(&venue.url(), &credentials)).unwrap();
    let mut cfg = tickbrew_gateway::config::Config::dev(PathBuf::from("unused"));
    cfg.load_file(&gateway_file).unwrap();
    let engine_file = scratch.path().join("engine-config.json");
    std::fs::write(&engine_file, cfg.engine_config_json()).unwrap();

    let engine_sock = scratch.path().join("engine.sock");
    let command_log = scratch.path().join("commands.ndjson");
    let engine = Engine::spawn_at(
        scratch.path(),
        &engine_file,
        &engine_sock,
        &[
            std::ffi::OsStr::new("--command-log"),
            command_log.as_os_str(),
        ],
    );
    wait_for_socket(&engine_sock);
    let proxy_sock = scratch.path().join("proxy.sock");
    let proxy = EngineProxy::start(&proxy_sock, engine_sock.clone());
    let gateway = Gateway::start(&gateway_file, &proxy_sock);

    gateway.wait_logged(
        Some(&engine.log),
        &format!("{ACCOUNT}/link"),
        BOB,
        "initial cTrader link current",
        |s, b| s == 200 && b["state"] == "current" && b["connected"] == true,
    );
    gateway.wait_logged(
        Some(&engine.log),
        &format!("{ACCOUNT}/positions"),
        BOB,
        "initial open position 701",
        |s, b| {
            s == 200
                && b["positions"].as_array().is_some_and(|ps| {
                    ps.len() == 1 && ps[0]["position_id"] == "701" && ps[0]["state"] == "open"
                })
        },
    );
    gateway.wait(
        &format!("{ACCOUNT}/instruments/cfd/EURUSD/quotes"),
        BOB,
        "first quote",
        |s, _| s == 200,
    );

    const ORDER_ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c7101";
    const CUT_SUBMIT_ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c7102";
    const CUT_CANCEL_ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c7103";
    submit_working_limit_order(&gateway, &venue, ORDER_ID, 901, 1.09);

    // Before: both position and order are listed in their live states.
    let before_positions = gateway.get(&format!("{ACCOUNT}/positions"), BOB).1;
    assert_eq!(before_positions["positions"].as_array().unwrap().len(), 1);
    assert_eq!(before_positions["positions"][0]["position_id"], "701");
    assert_eq!(before_positions["positions"][0]["state"], "open");
    let before_orders = gateway.get(&format!("{ACCOUNT}/orders"), BOB).1;
    assert!(
        before_orders["orders"]
            .as_array()
            .unwrap()
            .iter()
            .any(|o| o["command_id"] == ORDER_ID && o["state"] == "accepted"),
        "{before_orders}"
    );
    let counts_before = trading_counts(&venue);
    assert_eq!(counts_before, [1, 0, 0, 0, 0]);

    let mut link_ws = OpenWatch::open(gateway.addr, &format!("{ACCOUNT}/link"), BOB);
    let initial_link = link_ws.until("initial current link frame", |f| {
        f["type"] == "link" && f["state"] == "current" && f["connected"] == true
    });
    assert_eq!(initial_link["state"], "current");

    // Cut the Gateway <-> engine link.
    proxy.cut();

    // During: `<account>/link` watch reports `unknown`; position and order are `unknown`; commands get 503.
    let lost_link = link_ws.until("link watch unknown", |f| {
        f["type"] == "link" && f["state"] == "unknown"
    });
    assert_eq!(lost_link["connected"], false, "{lost_link}");

    gateway.wait(
        &format!("{ACCOUNT}/positions"),
        BOB,
        "position 701 unknown while link cut",
        |s, b| {
            s == 200
                && b["positions"].as_array().is_some_and(|ps| {
                    ps.len() == 1 && ps[0]["position_id"] == "701" && ps[0]["state"] == "unknown"
                })
        },
    );
    gateway.wait(
        &format!("{ACCOUNT}/orders"),
        BOB,
        "order listed unknown while link cut",
        |s, b| {
            s == 200
                && b["orders"].as_array().is_some_and(|os| {
                    os.iter()
                        .any(|o| o["command_id"] == ORDER_ID && o["state"] == "unknown")
                })
        },
    );
    let (ord_status, ord_during) = gateway.get(&format!("{ACCOUNT}/orders/{ORDER_ID}"), BOB);
    assert_eq!(ord_status, 200, "{ord_during}");
    assert_eq!(ord_during["order"]["state"], "unknown", "{ord_during}");

    let (submit_503, submit_body) = gateway.post(
        &format!("{ACCOUNT}/orders"),
        BOB,
        &json!({
            "op": "submit",
            "command_id": CUT_SUBMIT_ID,
            "instrument": "cfd/EURUSD",
            "side": "buy",
            "order_type": "limit",
            "quantity": "1000",
            "price": "1.08000",
        }),
    );
    assert_eq!(submit_503, 503, "{submit_body}");
    let (cancel_503, cancel_body) = gateway.post(
        &format!("{ACCOUNT}/orders/{ORDER_ID}"),
        BOB,
        &json!({"op": "cancel", "command_id": CUT_CANCEL_ID}),
    );
    assert_eq!(cancel_503, 503, "{cancel_body}");

    // Restore the link to the same engine.
    proxy.restore();

    // After: `<account>/link` watch returns to what the engine reports (`current` & connected);
    // position and order take back their real states.
    let back_link = link_ws.until("link watch back to current", |f| {
        f["type"] == "link" && f["state"] == "current" && f["connected"] == true
    });
    assert_eq!(back_link["state"], "current");
    assert_eq!(back_link["connected"], true);

    let after_positions = gateway.wait(
        &format!("{ACCOUNT}/positions"),
        BOB,
        "position 701 back to open",
        |s, b| {
            s == 200
                && b["positions"].as_array().is_some_and(|ps| {
                    ps.len() == 1 && ps[0]["position_id"] == "701" && ps[0]["state"] == "open"
                })
        },
    );
    assert_eq!(after_positions["positions"][0]["symbol"], "EURUSD");
    assert_eq!(after_positions["positions"][0]["side"], "long");
    assert_eq!(after_positions["positions"][0]["quantity"], "1000");

    let after_orders = gateway.wait(
        &format!("{ACCOUNT}/orders"),
        BOB,
        "order back to accepted",
        |s, b| {
            s == 200
                && b["orders"].as_array().is_some_and(|os| {
                    os.iter()
                        .any(|o| o["command_id"] == ORDER_ID && o["state"] == "accepted")
                })
        },
    );
    assert_eq!(after_orders["orders"].as_array().unwrap().len(), 1);
    let (after_ord_status, after_ord) = gateway.get(&format!("{ACCOUNT}/orders/{ORDER_ID}"), BOB);
    assert_eq!(after_ord_status, 200, "{after_ord}");
    assert_eq!(after_ord["order"]["state"], "accepted", "{after_ord}");

    let (link_status, link_body) = gateway.get(&format!("{ACCOUNT}/link"), BOB);
    assert_eq!(link_status, 200, "{link_body}");
    assert_eq!(link_body["state"], "current", "{link_body}");
    assert_eq!(link_body["connected"], true, "{link_body}");

    // Nothing was sent to the venue by the reconnection, and the engine read no command twice.
    assert_eq!(trading_counts(&venue), counts_before);
    assert_command_log(&command_log, &[ORDER_ID], &[CUT_SUBMIT_ID, CUT_CANCEL_ID]);

    drop(link_ws);
    drop(gateway);
    drop(proxy);
    drop(engine);
}

// S4, S5, S8 (R8b item 2 & 3): ending the engine and starting a new engine process on the same socket
// (new `run_id`) while the Gateway stays brings back the position the venue still has, keeps a position
// absent from the venue as `unknown` until `<account>/link` is `current` and connected (never with
// `engine_restarted`), keeps an order whose command the new engine does not know listed as `unknown`,
// and sends nothing to the venue.
#[test]
fn gateway_reconnect_to_new_engine_settles_ctrader_positions_and_unknown_order() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let scratch = tempfile::tempdir().unwrap();
    let creds_dir = tempfile::Builder::new()
        .prefix("ctrader-e2e-")
        .tempdir_in("/var/tmp")
        .unwrap();
    let credentials = write_config(&creds_dir, "demo", 0o600);
    let venue = Venue::start(false);
    // Start with two open positions: 701 will remain on the venue; 702 will be gone on the new engine.
    venue
        .server
        .set_replace(recovery_responses(reconcile_positions(&[701, 702]), &[]));

    let gateway_file = scratch.path().join("gateway.json");
    std::fs::write(&gateway_file, gateway_config(&venue.url(), &credentials)).unwrap();
    let mut cfg = tickbrew_gateway::config::Config::dev(PathBuf::from("unused"));
    cfg.load_file(&gateway_file).unwrap();
    let engine_file = scratch.path().join("engine-config.json");
    std::fs::write(&engine_file, cfg.engine_config_json()).unwrap();

    let engine_sock = scratch.path().join("engine.sock");
    let command_log_1 = scratch.path().join("commands-1.ndjson");
    let command_log_2 = scratch.path().join("commands-2.ndjson");
    let mut engine = Engine::spawn_at(
        scratch.path(),
        &engine_file,
        &engine_sock,
        &[
            std::ffi::OsStr::new("--command-log"),
            command_log_1.as_os_str(),
        ],
    );
    wait_for_socket(&engine_sock);
    let proxy_sock = scratch.path().join("proxy.sock");
    let proxy = EngineProxy::start(&proxy_sock, engine_sock.clone());
    let gateway = Gateway::start(&gateway_file, &proxy_sock);

    gateway.wait_logged(
        Some(&engine.log),
        &format!("{ACCOUNT}/link"),
        BOB,
        "initial cTrader link current",
        |s, b| s == 200 && b["state"] == "current" && b["connected"] == true,
    );
    let initial_positions = gateway.wait_logged(
        Some(&engine.log),
        &format!("{ACCOUNT}/positions"),
        BOB,
        "initial open positions 701 and 702",
        |s, b| {
            s == 200
                && b["positions"].as_array().is_some_and(|ps| {
                    ps.len() == 2
                        && ps
                            .iter()
                            .any(|p| p["position_id"] == "701" && p["state"] == "open")
                        && ps
                            .iter()
                            .any(|p| p["position_id"] == "702" && p["state"] == "open")
                })
        },
    );
    let ts_opened_701_first = initial_positions["positions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["position_id"] == "701")
        .unwrap()["ts_opened"]
        .as_u64()
        .unwrap();
    gateway.wait(
        &format!("{ACCOUNT}/instruments/cfd/EURUSD/quotes"),
        BOB,
        "first quote",
        |s, _| s == 200,
    );

    const ORDER_ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c7201";
    submit_working_limit_order(&gateway, &venue, ORDER_ID, 902, 1.09);
    let counts_before = trading_counts(&venue);
    assert_eq!(counts_before, [1, 0, 0, 0, 0]);

    let mut link_ws = OpenWatch::open(gateway.addr, &format!("{ACCOUNT}/link"), BOB);
    link_ws.until("initial link current", |f| {
        f["type"] == "link" && f["state"] == "current" && f["connected"] == true
    });
    let mut pos_ws = OpenWatch::open(gateway.addr, &format!("{ACCOUNT}/positions"), BOB);
    pos_ws.until("initial positions snapshot", |f| {
        f["type"] == "snapshot" && f["positions"].as_array().is_some_and(|ps| ps.len() == 2)
    });
    let mut ord_ws = OpenWatch::open(gateway.addr, &format!("{ACCOUNT}/orders"), BOB);
    ord_ws.until("initial orders snapshot", |f| {
        f["type"] == "snapshot"
            && f["orders"]
                .as_array()
                .is_some_and(|os| os.iter().any(|o| o["command_id"] == ORDER_ID))
    });

    // End the first engine process; the Gateway stays running and marks everything `unknown`.
    let pos_mark = pos_ws.seen.len();
    engine.child.kill().unwrap();
    engine.child.wait().unwrap();

    link_ws.until("link watch unknown after engine exit", |f| {
        f["type"] == "link" && f["state"] == "unknown"
    });
    pos_ws.since_or_until(pos_mark, "position 701 unknown", |f| {
        f["type"] == "position_update"
            && f["position"]["position_id"] == "701"
            && f["position"]["state"] == "unknown"
    });
    pos_ws.since_or_until(pos_mark, "position 702 unknown", |f| {
        f["type"] == "position_update"
            && f["position"]["position_id"] == "702"
            && f["position"]["state"] == "unknown"
    });
    ord_ws.until("order unknown after engine exit", |f| {
        f["type"] == "order_update"
            && f["order"]["command_id"] == ORDER_ID
            && f["order"]["state"] == "unknown"
    });

    // Hold Gateway reconnects while the new engine starts on the same socket and enters `catching_up`.
    proxy.cut();
    let _ = std::fs::remove_file(&engine_sock);
    // The venue now has only position 701 (702 is gone) and no orders.
    venue
        .server
        .set_replace(recovery_responses(reconcile_positions(&[701]), &[]));

    engine = Engine::spawn_at(
        scratch.path(),
        &engine_file,
        &engine_sock,
        &[
            std::ffi::OsStr::new("--command-log"),
            command_log_2.as_os_str(),
        ],
    );
    wait_for_socket(&engine_sock);
    wait_recovery_log(&engine, "Current", 0);

    // Put the new engine's cTrader link into `catching_up` before restoring the Gateway proxy,
    // without starting the 10 s `ProtoOaOrderListReq` request timeout until the Gateway has already
    // started reconnecting: wait for the engine to report `catching_up` (`connected: false`) right
    // after kicking the venue, so the Gateway reconnect/replay/query runs during the 1 s venue
    // reconnect backoff instead of while `ProtoOaOrderListReq` is held.
    let mut probe = Line::connect(&engine_sock);
    probe.read_until(|m| m["type"] == "replay_done");
    venue.server.set_silent(vec![P::ProtoOaOrderListReq as u32]);
    let order_lists_before = venue.count(P::ProtoOaOrderListReq);
    venue.server.kick();
    probe.read_until(|m| {
        m["type"] == "account_link"
            && m["account"] == "CT-1"
            && m["state"] == "catching_up"
            && m["connected"] == false
    });
    drop(probe);

    // Let the Gateway reconnect to the new engine process (new `run_id`).
    proxy.restore();

    let catching_up = link_ws.until("link watch catching_up on new engine", |f| {
        f["type"] == "link" && f["state"] == "catching_up" && f["connected"] == true
    });
    assert_eq!(catching_up["state"], "catching_up");

    // While `<account>/link` is `catching_up` (link is published only after `replay_done` and
    // `query_command` finished):
    // - 701 (still on the venue) is back as `open` with a different `ts_opened` from engine 1;
    // - 702 (absent from the venue) STAYS listed as `unknown`, never `engine_restarted`;
    // - ORDER_ID (unknown to the new engine) STAYS listed as `unknown`, never `engine_restarted`.
    let (pos_status, during_positions) = gateway.get(&format!("{ACCOUNT}/positions"), BOB);
    assert_eq!(pos_status, 200, "{during_positions}");
    let during_list = during_positions["positions"].as_array().unwrap();
    assert_eq!(
        during_list.len(),
        2,
        "expected 701 open and 702 unknown while catching_up: {during_positions}"
    );
    let pos_701 = during_list
        .iter()
        .find(|p| p["position_id"] == "701")
        .unwrap_or_else(|| panic!("position 701 missing while catching_up: {during_positions}"));
    assert_eq!(pos_701["state"], "open", "{pos_701}");
    let ts_opened_701_second = pos_701["ts_opened"].as_u64().unwrap();
    assert_ne!(
        ts_opened_701_second, ts_opened_701_first,
        "second engine reported the same ts_opened ({ts_opened_701_second}) for position 701 as the first engine; without a different ts_opened this test proves nothing"
    );
    let pos_702 = during_list
        .iter()
        .find(|p| p["position_id"] == "702")
        .unwrap_or_else(|| panic!("position 702 missing while catching_up: {during_positions}"));
    assert_eq!(pos_702["state"], "unknown", "{pos_702}");
    assert_ne!(pos_702["unknown_reason"], "engine_restarted", "{pos_702}");

    let (link_status, link_body) = gateway.get(&format!("{ACCOUNT}/link"), BOB);
    assert_eq!(link_status, 200, "{link_body}");
    assert_eq!(link_body["state"], "catching_up", "{link_body}");
    assert_eq!(link_body["connected"], true, "{link_body}");

    let during_orders = gateway.get(&format!("{ACCOUNT}/orders"), BOB).1;
    let listed_ord = during_orders["orders"]
        .as_array()
        .unwrap()
        .iter()
        .find(|o| o["command_id"] == ORDER_ID)
        .unwrap_or_else(|| panic!("unknown order retired prematurely: {during_orders}"));
    assert_eq!(listed_ord["state"], "unknown", "{listed_ord}");
    assert_ne!(
        listed_ord["unknown_reason"], "engine_restarted",
        "{listed_ord}"
    );

    // Release the held catch-up immediately so the new engine reaches `current` and connected.
    venue.server.set_silent(vec![]);
    if venue.count(P::ProtoOaOrderListReq) > order_lists_before {
        release_order_list_with(&venue, Vec::new());
    }
    wait_recovery_log(&engine, "Current", 1);

    let current_link = link_ws.until("link watch current and connected", |f| {
        f["type"] == "link" && f["state"] == "current" && f["connected"] == true
    });
    assert_eq!(current_link["state"], "current");
    assert_eq!(current_link["connected"], true);

    // Only now does position 702 leave the list, while 701 stays open.
    pos_ws.until("positions snapshot without 702", |f| {
        f["type"] == "snapshot"
            && f["positions"].as_array().is_some_and(|ps| {
                ps.len() == 1 && ps[0]["position_id"] == "701" && ps[0]["state"] == "open"
            })
    });
    let final_positions = gateway.wait(
        &format!("{ACCOUNT}/positions"),
        BOB,
        "702 removed and 701 open",
        |s, b| {
            s == 200
                && b["positions"].as_array().is_some_and(|ps| {
                    ps.len() == 1 && ps[0]["position_id"] == "701" && ps[0]["state"] == "open"
                })
        },
    );
    assert_eq!(final_positions["positions"][0]["symbol"], "EURUSD");
    assert_eq!(final_positions["positions"][0]["side"], "long");
    assert_eq!(final_positions["positions"][0]["quantity"], "1000");
    assert_eq!(
        final_positions["positions"][0]["ts_opened"].as_u64(),
        Some(ts_opened_701_second)
    );

    let (raw_status, raw_positions) = gateway.get(&format!("{ACCOUNT}/raw_positions"), BOB);
    assert_eq!(raw_status, 200, "{raw_positions}");
    assert_eq!(raw_positions["positions"].as_array().unwrap().len(), 1);
    assert_eq!(raw_positions["positions"][0]["position_id"], "701");

    // Never `engine_restarted` on cTrader positions or orders.
    assert!(
        !pos_ws
            .seen
            .iter()
            .any(|f| f.to_string().contains("engine_restarted")),
        "cTrader position watch emitted engine_restarted: {:?}",
        pos_ws.seen
    );
    assert!(
        !ord_ws
            .seen
            .iter()
            .any(|f| f.to_string().contains("engine_restarted")),
        "cTrader order watch emitted engine_restarted: {:?}",
        ord_ws.seen
    );

    // Order whose command the new engine does not know STILL stays listed as `unknown` (not retired).
    let (orders_status, final_orders) = gateway.get(&format!("{ACCOUNT}/orders"), BOB);
    assert_eq!(orders_status, 200, "{final_orders}");
    let order = final_orders["orders"]
        .as_array()
        .unwrap()
        .iter()
        .find(|o| o["command_id"] == ORDER_ID)
        .unwrap_or_else(|| panic!("unknown order was retired: {final_orders}"));
    assert_eq!(order["state"], "unknown", "{order}");
    assert_ne!(order["unknown_reason"], "engine_restarted", "{order}");

    let (by_id_status, by_id) = gateway.get(&format!("{ACCOUNT}/orders/{ORDER_ID}"), BOB);
    assert_eq!(by_id_status, 200, "{by_id}");
    assert_eq!(by_id["order"]["state"], "unknown", "{by_id}");
    assert_ne!(
        by_id["order"]["unknown_reason"], "engine_restarted",
        "{by_id}"
    );

    // Nothing was sent to the venue by the reconnection; engine 1 read ORDER_ID once;
    // engine 2 read no trading command (only `query_command` for ORDER_ID).
    assert_eq!(trading_counts(&venue), counts_before);
    assert_command_log(&command_log_1, &[ORDER_ID], &[]);
    assert_command_log(&command_log_2, &[], &[ORDER_ID]);
    assert!(
        command_log_lines(&command_log_2).iter().any(|line| {
            line["type"] == "query_command"
                && line["command_id"] == ORDER_ID
                && line["account"] == "CT-1"
        }),
        "new engine did not receive query_command for {ORDER_ID}: {:?}",
        command_log_lines(&command_log_2)
    );

    drop(ord_ws);
    drop(pos_ws);
    drop(link_ws);
    drop(gateway);
    drop(proxy);
    drop(engine);
}

// An engine whose parent dies during a startup that does not finish (a venue that accepts the connection and never
// answers) ends at once with status 0: it releases its settings file and opens no socket.
#[test]
fn closing_stdin_during_the_startup_stops_the_engine_with_status_0() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let venue = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("ws://{}", venue.local_addr().unwrap());
    let dir = tempfile::Builder::new()
        .prefix("ctrader-e2e-")
        .tempdir_in("/var/tmp")
        .unwrap();
    let credentials = write_config(&dir, "demo", 0o600);
    let config = dir.path().join("engine-config.json");
    std::fs::write(&config, engine_config(credentials.to_str().unwrap(), &url)).unwrap();
    let settings = dir.path().join("settings.json");
    let log = dir.path().join("engine.err");
    let socket = dir.path().join("engine.sock");
    let mut engine = Engine {
        child: Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
            .arg("--socket")
            .arg(&socket)
            .arg("--config")
            .arg(&config)
            .arg("--settings-file")
            .arg(&settings)
            .arg("--exit-on-stdin-eof")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .expect("spawn engine"),
        socket: socket.clone(),
        config,
        log,
    };
    // The engine reaching the venue shows the startup is under way; the connection is held and never answered.
    venue.set_nonblocking(true).unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    let _connection = loop {
        match venue.accept() {
            Ok((connection, _)) => break connection,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(e) => panic!("accept: {e}"),
        }
        assert!(Instant::now() < deadline, "the engine never connected");
        std::thread::sleep(Duration::from_millis(20));
    };
    let lock = std::fs::File::open(dir.path().join("settings.json.lock")).unwrap();
    let locked = || {
        rustix::fs::flock(&lock, rustix::fs::FlockOperation::NonBlockingLockExclusive)
            == Err(rustix::io::Errno::WOULDBLOCK)
    };
    assert!(
        locked(),
        "the engine holds its settings file while it starts"
    );

    drop(engine.child.stdin.take());
    // Nothing is waited for: far shorter than the venue's connection time limit (10 s).
    let (code, err) = engine.exit(Duration::from_secs(3));
    assert_eq!(code, Some(0), "{err}");
    assert!(!socket.exists(), "a socket file was left behind");
    // A second engine takes the same settings file at once (a held one ends it with 1).
    let second = std::process::Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
        .arg("--socket")
        .arg(dir.path().join("second.sock"))
        .arg("--settings-file")
        .arg(&settings)
        .arg("--exit-on-stdin-eof")
        .stdin(std::process::Stdio::null())
        .output()
        .unwrap();
    assert_eq!(
        second.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&second.stderr)
    );
}

// An engine whose input has already ended when it starts ends with status 0 without waiting for its startup, leaves
// no socket, command log or held settings file behind, and a wrong configuration keeps status 2.
#[test]
fn an_input_already_ended_stops_the_engine_with_status_0() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // A venue that never answers: the startup cannot finish.
    let venue = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("ws://{}", venue.local_addr().unwrap());
    let dir = tempfile::Builder::new()
        .prefix("ctrader-e2e-")
        .tempdir_in("/var/tmp")
        .unwrap();
    let credentials = write_config(&dir, "demo", 0o600);
    let config = dir.path().join("engine-config.json");
    std::fs::write(&config, engine_config(credentials.to_str().unwrap(), &url)).unwrap();
    let socket = dir.path().join("engine.sock");
    let command_log = dir.path().join("commands.ndjson");
    let settings = dir.path().join("settings.json");
    let run = |config: &Path| {
        std::process::Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
            .arg("--socket")
            .arg(&socket)
            .arg("--config")
            .arg(config)
            .arg("--command-log")
            .arg(&command_log)
            .arg("--settings-file")
            .arg(&settings)
            .arg("--exit-on-stdin-eof")
            .stdin(std::process::Stdio::null())
            .output()
            .unwrap()
    };

    let started = Instant::now();
    let output = run(&config);
    let err = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{err}");
    assert!(started.elapsed() < Duration::from_secs(3), "{err}");
    assert!(!socket.exists(), "a socket file was left behind");
    assert!(!command_log.exists(), "the command log was opened");
    let lock = std::fs::File::open(dir.path().join("settings.json.lock")).unwrap();
    rustix::fs::flock(&lock, rustix::fs::FlockOperation::NonBlockingLockExclusive)
        .expect("the settings file is still locked");

    let output = run(&dir.path().join("missing.json"));
    assert_eq!(output.status.code(), Some(2));
}
