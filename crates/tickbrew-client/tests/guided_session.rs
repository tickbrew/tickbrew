//! Guided session and review tests: manual reconnect preserving session, engine link loss,
//! watchlist/table widths and horizontal scroll, "Add module" splitting panes along the longer
//! side, chart zoom/scroll/banners/labels, and accessible popup closing.

use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use egui::{Event, Modifiers, MouseWheelUnit, PointerButton, Pos2, Shape, accesskit, vec2};
use egui_kittest::{
    Harness,
    kittest::{NodeT, Queryable},
};
use serde_json::{Value, json};
use tempfile::TempDir;
use tickbrew_client::{
    app::TickBrewApp,
    config::{CliConfig, DEFAULT_SERVER},
    gateway::GatewayEvent,
    layout::tree_to_arrangement,
    rules::build_account_summary,
    state::{AccountOption, Action, AppState, ConnectionState, LiveData, ReconnectAttempt},
};
use tickbrew_client_core::{
    AccountStore, AccountStream, ApiError, ArrangementNode, ClientError, QuoteStore, SplitAxis,
    StreamStatus, WatchEvent, types::Instruments,
};

const SIM: &str = "adapter:/sim/TickBrew/sim/SIM-001";
const SIM2: &str = "adapter:/sim/TickBrew/sim/SIM-002";
const T0: u64 = 1_766_599_200_000_000_000;
const MINUTE: u64 = 60_000_000_000;
const BOUND: Duration = Duration::from_secs(10);

fn sim_instrument(symbol: &str) -> String {
    format!("{SIM}/instruments/cfd/{symbol}")
}

fn build_harness(app: TickBrewApp) -> Harness<'static, TickBrewApp> {
    build_harness_size(app, vec2(1440.0, 900.0))
}

fn build_harness_size(app: TickBrewApp, size: egui::Vec2) -> Harness<'static, TickBrewApp> {
    Harness::builder().with_size(size).build_ui_state(
        |ui, app| {
            app.render_ui(ui);
        },
        app,
    )
}

fn collect_accessible_strings(harness: &Harness<'_, TickBrewApp>) -> Vec<String> {
    let mut out = Vec::new();
    fn visit(node: egui_kittest::Node<'_>, out: &mut Vec<String>) {
        let ak = node.accesskit_node();
        if let Some(name) = ak.label() {
            out.push(name);
        }
        if let Some(value) = ak.value() {
            out.push(value);
        }
        if let Some(desc) = ak.description() {
            out.push(desc);
        }
        for child in node.children() {
            visit(child, out);
        }
    }
    visit(harness.root(), &mut out);
    out
}

fn has_accessible(harness: &Harness<'_, TickBrewApp>, needle: &str) -> bool {
    collect_accessible_strings(harness)
        .iter()
        .any(|s| s.contains(needle))
}

fn wait_until(
    harness: &mut Harness<'_, TickBrewApp>,
    what: &str,
    mut check: impl FnMut(&Harness<'_, TickBrewApp>) -> bool,
) {
    let deadline = Instant::now() + BOUND;
    loop {
        harness.step();
        if check(harness) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {what}; strings={:?}",
            collect_accessible_strings(harness)
        );
        std::thread::sleep(Duration::from_millis(15));
    }
}

fn find_pane_rect(app: &TickBrewApp, view_id: &str) -> egui::Rect {
    let tree = app.tree();
    let tile_id = tree
        .tiles
        .find_pane(&view_id.to_owned())
        .expect("pane should exist in tree");
    tree.tiles.rect(tile_id).expect("pane should have a rect")
}

struct PaintedText {
    text: String,
    pos: egui::Pos2,
    size: egui::Vec2,
    clip_rect: egui::Rect,
    font_size: f32,
}

fn collect_painted_texts(harness: &Harness<'_, TickBrewApp>) -> Vec<PaintedText> {
    let mut out = Vec::new();
    for clipped in &harness.output().shapes {
        collect_shape(&clipped.shape, clipped.clip_rect, &mut out);
    }
    out
}

fn collect_shape(shape: &Shape, clip_rect: egui::Rect, out: &mut Vec<PaintedText>) {
    match shape {
        Shape::Text(ts) => {
            let font_size = ts
                .galley
                .job
                .sections
                .first()
                .map(|s| s.format.font_id.size)
                .unwrap_or(0.0);
            out.push(PaintedText {
                text: ts.galley.job.text.clone(),
                pos: ts.pos,
                size: ts.galley.size(),
                clip_rect,
                font_size,
            });
        }
        Shape::Vec(shapes) => {
            for s in shapes {
                collect_shape(s, clip_rect, out);
            }
        }
        _ => {}
    }
}

fn accesskit_click(harness: &mut Harness<'_, TickBrewApp>, label: &str) {
    let (target_node, target_tree) = harness.get_by_label(label).accesskit_node().locate();
    harness.event(egui::Event::AccessKitActionRequest(
        accesskit::ActionRequest {
            action: accesskit::Action::Click,
            target_tree,
            target_node,
            data: None,
        },
    ));
}

// ---------------------------------------------------------------------------
// Minimal restartable HTTP + WS Gateway stub (pure std) for Item 1 tests
// ---------------------------------------------------------------------------

fn sha1(data: &[u8]) -> [u8; 20] {
    let mut h: [u32; 5] = [0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0];
    let bit_len = (data.len() as u64) * 8;
    let mut msg = data.to_vec();
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    for chunk in msg.as_chunks::<64>().0 {
        let mut w = [0u32; 80];
        for i in 0..16 {
            w[i] = u32::from_be_bytes(chunk[i * 4..i * 4 + 4].try_into().unwrap());
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = h;
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A827999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDCu32),
                _ => (b ^ c ^ d, 0xCA62C1D6u32),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }
    let mut out = [0u8; 20];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

fn base64_encode(bytes: &[u8]) -> String {
    const TABLE: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = chunk.get(1).copied().unwrap_or(0) as u32;
        let b2 = chunk.get(2).copied().unwrap_or(0) as u32;
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3F) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((triple >> 6) & 0x3F) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(triple & 0x3F) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn write_ws_text_frame(stream: &mut TcpStream, text: &str) -> std::io::Result<()> {
    let payload = text.as_bytes();
    let mut frame = Vec::with_capacity(payload.len() + 10);
    frame.push(0x81); // FIN + text frame
    if payload.len() < 126 {
        frame.push(payload.len() as u8);
    } else if payload.len() <= u16::MAX as usize {
        frame.push(126);
        frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    } else {
        frame.push(127);
        frame.extend_from_slice(&(payload.len() as u64).to_be_bytes());
    }
    frame.extend_from_slice(payload);
    stream.write_all(&frame)?;
    stream.flush()
}

struct StubShared {
    balance: Mutex<Option<String>>,
    whoami_calls: AtomicUsize,
    whoami_gate: Mutex<Option<mpsc::Receiver<()>>>,
    fail_next_whoami: AtomicBool,
    warnings_confirm: AtomicBool,
    include_second_account: AtomicBool,
    quote_ws_opens: AtomicUsize,
    clx_posts: AtomicUsize,
    clx_gate: Mutex<Option<mpsc::Receiver<()>>>,
    stop: AtomicBool,
    ws_streams: Mutex<Vec<TcpStream>>,
    quote_streams: Mutex<Vec<TcpStream>>,
}

struct StubGateway {
    addr: SocketAddr,
    url: String,
    shared: Arc<StubShared>,
}

impl StubGateway {
    fn start(balance: &str) -> Self {
        Self::start_with_balance(Some(balance.to_owned()))
    }

    fn start_with_balance(balance: Option<String>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let shared = Arc::new(StubShared {
            balance: Mutex::new(balance),
            whoami_calls: AtomicUsize::new(0),
            whoami_gate: Mutex::new(None),
            fail_next_whoami: AtomicBool::new(false),
            warnings_confirm: AtomicBool::new(false),
            include_second_account: AtomicBool::new(false),
            quote_ws_opens: AtomicUsize::new(0),
            clx_posts: AtomicUsize::new(0),
            clx_gate: Mutex::new(None),
            stop: AtomicBool::new(false),
            ws_streams: Mutex::new(Vec::new()),
            quote_streams: Mutex::new(Vec::new()),
        });
        let mut gw = Self {
            addr,
            url: format!("http://{addr}"),
            shared,
        };
        gw.listen();
        gw
    }

    fn listen(&mut self) {
        self.shared.stop.store(false, Ordering::SeqCst);
        let listener = TcpListener::bind(self.addr).unwrap();
        let shared = Arc::clone(&self.shared);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                if shared.stop.load(Ordering::SeqCst) {
                    break;
                }
                if let Ok(stream) = stream {
                    let shared = Arc::clone(&shared);
                    std::thread::spawn(move || handle_conn(stream, &shared));
                }
            }
        });
    }

    fn stop(&mut self) {
        self.shared.stop.store(true, Ordering::SeqCst);
        // Wake the blocking `accept()` loop and wait until the listener is gone.
        let deadline = Instant::now() + BOUND;
        while TcpStream::connect(self.addr).is_ok() {
            assert!(Instant::now() < deadline, "stub gateway did not stop");
            std::thread::sleep(Duration::from_millis(10));
        }
        let streams = std::mem::take(&mut *self.shared.ws_streams.lock().unwrap());
        for s in streams {
            let _ = s.shutdown(std::net::Shutdown::Both);
        }
        self.shared.quote_streams.lock().unwrap().clear();
    }

    fn set_balance(&self, val: &str) {
        *self.shared.balance.lock().unwrap() = Some(val.to_owned());
    }

    fn set_warnings_confirm(&self, on: bool) {
        self.shared.warnings_confirm.store(on, Ordering::SeqCst);
    }

    fn set_include_second_account(&self, include: bool) {
        self.shared
            .include_second_account
            .store(include, Ordering::SeqCst);
    }

    fn fail_next_whoami(&self) {
        self.shared.fail_next_whoami.store(true, Ordering::SeqCst);
    }

    fn quote_ws_opens(&self) -> usize {
        self.shared.quote_ws_opens.load(Ordering::SeqCst)
    }

    fn push_quote(&self, bid: &str, ask: &str, ts_event: u64) {
        let msg = json!({
            "type": "quote",
            "path": sim_instrument("EURUSD"),
            "bid": bid,
            "ask": ask,
            "ts_event": ts_event
        })
        .to_string();
        let mut streams = self.shared.quote_streams.lock().unwrap();
        streams.retain_mut(|s| write_ws_text_frame(s, &msg).is_ok());
    }

    fn hold_next_whoami(&self) -> mpsc::Sender<()> {
        let (tx, rx) = mpsc::channel();
        *self.shared.whoami_gate.lock().unwrap() = Some(rx);
        tx
    }

    fn hold_next_clx(&self) -> mpsc::Sender<()> {
        let (tx, rx) = mpsc::channel();
        *self.shared.clx_gate.lock().unwrap() = Some(rx);
        tx
    }

    fn clx_posts(&self) -> usize {
        self.shared.clx_posts.load(Ordering::SeqCst)
    }

    fn whoami_calls(&self) -> usize {
        self.shared.whoami_calls.load(Ordering::SeqCst)
    }
}

impl Drop for StubGateway {
    fn drop(&mut self) {
        self.shared.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        let streams = std::mem::take(&mut *self.shared.ws_streams.lock().unwrap());
        for s in streams {
            let _ = s.shutdown(std::net::Shutdown::Both);
        }
    }
}

fn handle_conn(stream: TcpStream, shared: &StubShared) {
    let mut reader = BufReader::new(stream);
    let mut first = String::new();
    if reader.read_line(&mut first).unwrap_or(0) == 0 {
        return;
    }
    let mut content_len = 0usize;
    let mut upgrade = false;
    let mut ws_key = String::new();
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
            break;
        }
        let lower = line.to_ascii_lowercase();
        if let Some(v) = lower.strip_prefix("content-length:") {
            content_len = v.trim().parse().unwrap_or(0);
        } else if lower.starts_with("upgrade:") && lower.contains("websocket") {
            upgrade = true;
        } else if let Some((_, v)) = line.split_once(':')
            && line
                .split_once(':')
                .is_some_and(|(k, _)| k.eq_ignore_ascii_case("sec-websocket-key"))
        {
            ws_key = v.trim().to_owned();
        }
    }
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or("GET");
    let req_path = parts.next().unwrap_or("/");

    if upgrade {
        let accept = base64_encode(&sha1(
            format!("{ws_key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11").as_bytes(),
        ));
        let mut stream = reader.into_inner();
        let handshake = format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Protocol: tickbrew.v1\r\n\r\n"
        );
        if stream.write_all(handshake.as_bytes()).is_err() {
            return;
        }
        let initial: Option<Value> = if req_path.ends_with("/orders") {
            Some(json!({"type": "snapshot", "orders": []}))
        } else if req_path.ends_with("/external_orders") {
            Some(json!({"type": "snapshot", "external_orders": []}))
        } else if req_path.ends_with("/positions") {
            Some(json!({
                "type": "snapshot",
                "positions": [{
                    "position_id": "P-1",
                    "path": SIM,
                    "symbol": "EURUSD",
                    "state": "open",
                    "side": "long",
                    "quantity": "10000",
                    "avg_px_open": "1.08500",
                    "realized_pnl": "0.00",
                    "currency": "USD",
                    "owner": "tickbrew",
                    "ts_opened": T0,
                    "ts_event": T0
                }]
            }))
        } else if req_path.ends_with("/balance") {
            shared.balance.lock().unwrap().clone().map(|bal| {
                json!({
                    "type": "balance",
                    "path": SIM,
                    "currency": "USD",
                    "balance": bal,
                    "ts_event": T0
                })
            })
        } else if req_path.ends_with("/quotes") {
            shared.quote_ws_opens.fetch_add(1, Ordering::SeqCst);
            Some(json!({
                "type": "quote",
                "path": sim_instrument("EURUSD"),
                "bid": "1.08500",
                "ask": "1.08520",
                "ts_event": T0
            }))
        } else {
            None
        };
        if let Some(msg) = initial
            && write_ws_text_frame(&mut stream, &msg.to_string()).is_err()
        {
            return;
        }
        if req_path.ends_with("/quotes")
            && let Ok(cloned) = stream.try_clone()
        {
            shared.quote_streams.lock().unwrap().push(cloned);
        }
        if let Ok(cloned) = stream.try_clone() {
            shared.ws_streams.lock().unwrap().push(cloned);
        }
        let mut buf = [0u8; 256];
        while !shared.stop.load(Ordering::SeqCst) {
            match stream.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
        }
        return;
    }

    let mut body_bytes = vec![0u8; content_len];
    if content_len > 0 && reader.read_exact(&mut body_bytes).is_err() {
        return;
    }
    let mut stream = reader.into_inner();
    let (status, body) = if method == "POST"
        && req_path == "/v1/ns/adapter/sim/TickBrew/sim/SIM-001"
    {
        shared.clx_posts.fetch_add(1, Ordering::SeqCst);
        let req_json: Value = serde_json::from_slice(&body_bytes).unwrap_or_default();
        let cmd_id = req_json["command_id"]
            .as_str()
            .unwrap_or("cmd-1")
            .to_owned();
        let gate = shared.clx_gate.lock().unwrap().take();
        if let Some(rx) = gate {
            let _ = rx.recv_timeout(BOUND);
        }
        (
            200,
            json!({
                "command_id": cmd_id,
                "accounts": [SIM],
                "results": [],
                "complete": true,
                "incomplete_accounts": []
            })
            .to_string(),
        )
    } else if req_path == "/v1/ns/users/me" {
        shared.whoami_calls.fetch_add(1, Ordering::SeqCst);
        let gate = shared.whoami_gate.lock().unwrap().take();
        if let Some(rx) = gate {
            let _ = rx.recv_timeout(BOUND);
        }
        if shared.fail_next_whoami.swap(false, Ordering::SeqCst) {
            (
                503,
                json!({"error": {"code": "unavailable", "message": "temporary error"}}).to_string(),
            )
        } else {
            (200, json!({"user": "alice"}).to_string())
        }
    } else if req_path.starts_with("/v1/ns/search") {
        let mut results = vec![json!({
            "path": SIM,
            "kind": "account",
            "title": "SIM-001",
            "broker": "TickBrew",
            "environment": "sim"
        })];
        if shared.include_second_account.load(Ordering::SeqCst) {
            results.push(json!({
                "path": SIM2,
                "kind": "account",
                "title": "SIM-002",
                "broker": "TickBrew",
                "environment": "sim"
            }));
        }
        (
            200,
            json!({
                "results": results,
                "truncated": false
            })
            .to_string(),
        )
    } else if req_path == "/v1/ns/adapter/sim/TickBrew/sim/SIM-001" {
        (
            200,
            json!({
                "path": SIM,
                "adapter": "sim",
                "broker": "TickBrew",
                "environment": "sim",
                "account": "SIM-001",
                "owner": "alice",
                "oms": "hedging",
                "currency": "USD"
            })
            .to_string(),
        )
    } else if req_path == "/v1/ns/adapter/sim/TickBrew/sim/SIM-002" {
        (
            200,
            json!({
                "path": SIM2,
                "adapter": "sim",
                "broker": "TickBrew",
                "environment": "sim",
                "account": "SIM-002",
                "owner": "alice",
                "oms": "hedging",
                "currency": "USD"
            })
            .to_string(),
        )
    } else if req_path.ends_with("/instruments") {
        (
            200,
            json!({
                "instruments": [{
                    "path": sim_instrument("EURUSD"),
                    "symbol": "EURUSD",
                    "kind": "cfd",
                    "quote_currency": "USD",
                    "price_precision": 5,
                    "tick_size": "0.00001",
                    "size_increment": "1"
                }]
            })
            .to_string(),
        )
    } else if req_path.ends_with("/settings") {
        let confirm = if shared.warnings_confirm.load(Ordering::SeqCst) {
            "on"
        } else {
            "off"
        };
        (
            200,
            json!({
                "settings": {
                    "warnings_confirm": {"value": confirm},
                    "authority": {"value": "full"}
                }
            })
            .to_string(),
        )
    } else {
        (
            404,
            json!({"error": {"code": "not_found", "message": "not found"}}).to_string(),
        )
    };

    let reply = format!(
        "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(reply.as_bytes());
    let _ = stream.flush();
}

// ---------------------------------------------------------------------------
// Item 1 tests
// ---------------------------------------------------------------------------

#[test]
fn same_server_same_token_retry_and_connect_keep_session_rows_and_autoreconnect() {
    let mut gw = StubGateway::start("10000.00");
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");
    let config = CliConfig {
        server: gw.url.clone(),
        token: Some("tok-alice".to_owned()),
        workspace_path: Some(ws_path),
        help: false,
    };
    let mut harness = build_harness(TickBrewApp::new(config));

    // Wait until connected and showing live position & quote.
    wait_until(&mut harness, "initial live rows", |h| {
        has_accessible(h, "Position EURUSD Long") && has_accessible(h, "EURUSD bid 1.08500")
    });

    // Stop the Gateway -> streams lose link, rows stay visible marked as lost.
    gw.stop();
    wait_until(&mut harness, "link lost strip", |h| {
        has_accessible(h, "Link lost - last known data")
    });
    assert!(has_accessible(&harness, "Position EURUSD Long"));

    // Manual attempt to the SAME server with the SAME token while Gateway is down.
    harness.state_mut().dispatch(Action::SubmitConnect {
        server: gw.url.clone(),
        token: "tok-alice".to_owned(),
    });
    wait_until(&mut harness, "manual connect failure cause", |h| {
        has_accessible(h, "cannot connect") || has_accessible(h, "connection refused")
    });

    // Session, selected account, and rows marked as lost MUST still be kept!
    assert_eq!(
        harness.state().state().selected_account.as_deref(),
        Some(SIM),
        "same-server same-token failed attempt must keep selected_account"
    );
    assert!(
        has_accessible(&harness, "Position EURUSD Long"),
        "positions rows must stay visible after failed same-session manual connect"
    );
    assert!(
        has_accessible(&harness, "Link lost - last known data"),
        "rows must remain marked as lost after failed same-session manual connect"
    );

    // RetryConnect while Gateway is still down also keeps the session and rows.
    harness.state_mut().dispatch(Action::RetryConnect);
    wait_until(&mut harness, "retry connect failure cause", |h| {
        has_accessible(h, "cannot connect") || has_accessible(h, "connection refused")
    });
    assert_eq!(
        harness.state().state().selected_account.as_deref(),
        Some(SIM),
        "RetryConnect failure must keep selected_account"
    );
    assert!(has_accessible(&harness, "Position EURUSD Long"));

    // Restart Gateway on the same port with updated balance -> session recovers BY ITSELF!
    gw.set_balance("12345.67");
    gw.listen();
    wait_until(&mut harness, "automatic reconnection", |h| {
        !has_accessible(h, "Link lost - last known data")
            && h.state()
                .state()
                .active_account_view()
                .and_then(|v| v.balance.value.as_ref())
                .is_some_and(|b| b.balance == "12345.67")
    });
    harness.run();
    assert_eq!(
        harness.state().state().reconnect_attempt,
        ReconnectAttempt::Idle,
        "recovered session must clear ReconnectAttempt to Idle"
    );
    assert!(
        !harness.state().state().show_connect_form,
        "recovered session must close the connect form opened by reconnect failure"
    );
    assert!(
        has_accessible(&harness, "Gateway Connected"),
        "top bar must show Gateway Connected after recovery; strings={:?}",
        collect_accessible_strings(&harness)
    );
    assert!(
        has_accessible(&harness, "Gateway connected · alice @"),
        "status bar must show Gateway connected after recovery; strings={:?}",
        collect_accessible_strings(&harness)
    );
}

#[test]
fn different_token_or_server_clears_immediately_and_second_attempt_cancels_first() {
    let gw = StubGateway::start("10000.00");
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");
    let config = CliConfig {
        server: gw.url.clone(),
        token: Some("tok-alice".to_owned()),
        workspace_path: Some(ws_path),
        help: false,
    };
    let mut harness = build_harness(TickBrewApp::new(config));
    wait_until(&mut harness, "initial live rows", |h| {
        has_accessible(h, "Position EURUSD Long")
    });

    // Attempt with a DIFFERENT token on the same server clears immediately (while held in flight).
    let release_other_tok = gw.hold_next_whoami();
    harness.state_mut().dispatch(Action::SubmitConnect {
        server: gw.url.clone(),
        token: "tok-bob".to_owned(),
    });
    harness.step();
    assert!(
        harness.state().state().selected_account.is_none(),
        "different token must clear selected_account immediately"
    );
    assert!(
        !has_accessible(&harness, "Position EURUSD Long"),
        "rows of first token must never show under another token"
    );
    let _ = release_other_tok.send(());
    wait_until(&mut harness, "bob connected", |h| {
        has_accessible(h, "Position EURUSD Long")
    });

    // Second attempt cancels the first, and a running panic close is neither aborted nor resent.
    let release_clx = gw.hold_next_clx();
    harness.get_by_label("Panic close SIM-001").click();
    wait_until(&mut harness, "panic close posted", |_| gw.clx_posts() == 1);

    let release_first = gw.hold_next_whoami();
    let calls_before = gw.whoami_calls();
    harness.state_mut().dispatch(Action::SubmitConnect {
        server: gw.url.clone(),
        token: "tok-bob".to_owned(),
    });
    wait_until(&mut harness, "first reconnect in flight", |_| {
        gw.whoami_calls() > calls_before
    });
    // Second attempt to an unreachable server cancels the first before it finishes!
    harness.state_mut().dispatch(Action::SubmitConnect {
        server: "http://127.0.0.1:1".to_owned(),
        token: "tok-bob".to_owned(),
    });
    harness.step();
    assert!(
        harness.state().state().selected_account.is_none(),
        "different server must clear immediately"
    );
    let _ = release_first.send(());
    wait_until(&mut harness, "second attempt fails", |h| {
        matches!(
            &h.state().state().connection,
            ConnectionState::Failed { server, .. } if server == "http://127.0.0.1:1"
        )
    });
    // Release the panic close: its result must still be shown, and nothing resent.
    let _ = release_clx.send(());
    wait_until(&mut harness, "panic close result shown", |h| {
        has_accessible(h, "Panic close of SIM-001") && has_accessible(h, ": Done")
    });
    assert_eq!(gw.clx_posts(), 1, "panic close must never be resent");
}

// ---------------------------------------------------------------------------
// Item 2 helpers & tests
// ---------------------------------------------------------------------------

fn state_with_link(link_state: &str, connected: bool) -> AppState {
    let mut state = AppState::new(CliConfig {
        server: DEFAULT_SERVER.to_owned(),
        token: Some("tok".to_owned()),
        workspace_path: None,
        help: false,
    });
    state.connection = ConnectionState::Connected {
        server: DEFAULT_SERVER.to_owned(),
        user: "alice".to_owned(),
    };
    state.accounts = vec![
        AccountOption {
            path: SIM.to_owned(),
            title: "SIM-001".to_owned(),
            broker: Some("TickBrew".to_owned()),
            environment: Some("sim".to_owned()),
            currency: Some("USD".to_owned()),
        },
        AccountOption {
            path: SIM2.to_owned(),
            title: "SIM-002".to_owned(),
            broker: Some("TickBrew".to_owned()),
            environment: Some("sim".to_owned()),
            currency: Some("USD".to_owned()),
        },
    ];
    state.selected_account = Some(SIM.to_owned());
    state.show_connect_form = false;

    let mut store = AccountStore::new(SIM);
    store.apply_instruments(Ok(serde_json::from_value::<Instruments>(json!({
        "instruments": [
            {
                "path": sim_instrument("EURUSD"),
                "symbol": "EURUSD",
                "kind": "cfd",
                "quote_currency": "USD",
                "price_precision": 5,
                "tick_size": "0.00001",
                "size_increment": "1"
            },
            {
                "path": sim_instrument("XAUUSD"),
                "symbol": "XAUUSD",
                "kind": "cfd",
                "quote_currency": "USD",
                "price_precision": 2,
                "tick_size": "0.01",
                "size_increment": "1"
            }
        ]
    }))
    .unwrap()));
    store.apply(
        AccountStream::Balance,
        WatchEvent::Message(json!({
            "type": "balance",
            "path": SIM,
            "currency": "USD",
            "balance": "50000.00",
            "ts_event": T0
        })),
    );
    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "positions": [{
                "position_id": "P-1",
                "path": SIM,
                "symbol": "EURUSD",
                "state": "open",
                "side": "long",
                "quantity": "10000",
                "avg_px_open": "1.08500",
                "realized_pnl": "0.00",
                "currency": "USD",
                "owner": "tickbrew",
                "ts_opened": T0,
                "ts_event": T0
            }]
        })),
    );
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "orders": [{
                "command_id": "O-1",
                "path": SIM,
                "symbol": "EURUSD",
                "side": "buy",
                "order_type": "limit",
                "quantity": "1000",
                "price": "1.08400",
                "state": "accepted",
                "custody": "venue",
                "history": [{"state": "accepted", "ts_event": T0}]
            }]
        })),
    );
    store.apply(
        AccountStream::ExternalOrders,
        WatchEvent::Message(json!({"type": "snapshot", "external_orders": []})),
    );
    store.apply(
        AccountStream::Link,
        WatchEvent::Message(json!({
            "type": "link",
            "path": SIM,
            "state": link_state,
            "connected": connected,
            "ts_event": T0
        })),
    );

    let eur_path = sim_instrument("EURUSD");
    let mut eur_q = QuoteStore::new(&format!("{eur_path}/quotes"));
    for i in 0..3u64 {
        eur_q.apply(WatchEvent::Message(json!({
            "type": "quote",
            "path": eur_path,
            "bid": format!("1.085{}0", i + 1),
            "ask": format!("1.085{}0", i + 3),
            "ts_event": T0 + i * MINUTE
        })));
    }
    let xau_path = sim_instrument("XAUUSD");
    let mut xau_q = QuoteStore::new(&format!("{xau_path}/quotes"));
    xau_q.apply(WatchEvent::Message(json!({
        "type": "quote",
        "path": xau_path,
        "bid": "2649.80",
        "ask": "2650.25",
        "ts_event": T0
    })));

    let mut quotes = BTreeMap::new();
    let mut bars = BTreeMap::new();
    bars.insert(eur_path.clone(), eur_q.bars(MINUTE));
    quotes.insert(eur_path.clone(), eur_q.view());
    quotes.insert(xau_path, xau_q.view());

    state.dispatch(
        Action::BindLinkGroup {
            group_id: "A".to_owned(),
            instrument: Some(eur_path),
        },
        Instant::now(),
    );
    state.set_live_data(LiveData {
        account_path: Some(SIM.to_owned()),
        account_view: Some(store.view()),
        quotes,
        bars,
    });
    state
}

#[test]
fn engine_link_lost_shows_words_strip_old_data_and_status_bar() {
    let state = state_with_link("unknown", false);
    // Quote streams stay Current: the account link decides.
    assert!(
        state
            .active_quotes()
            .unwrap()
            .values()
            .all(|q| q.status == StreamStatus::Current)
    );
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    let strings = collect_accessible_strings(&harness);
    // Top bar badge says "Engine link lost" (never raw "unknown").
    assert!(
        strings
            .iter()
            .any(|s| s == "Account link: Engine link lost"),
        "top bar badge must say Engine link lost; strings={strings:?}"
    );
    // Status bar does not stay all green "Gateway connected"; it reports Engine link lost.
    assert!(
        strings
            .iter()
            .any(|s| s.contains("Engine link lost · alice @")),
        "status bar must say Engine link lost; strings={strings:?}"
    );
    assert!(
        !strings.iter().any(|s| s.contains("Gateway connected")),
        "status bar must not say Gateway connected when engine link is lost; strings={strings:?}"
    );
    // Strip "Engine link lost - last known data" appears in Chart, Watchlist, and Positions (3 visible panes at once).
    let strip_count = strings
        .iter()
        .filter(|s| s.as_str() == "Engine link lost - last known data")
        .count();
    assert!(
        strip_count >= 3,
        "expected 'Engine link lost - last known data' strip in Chart, Watchlist and Positions, found {strip_count}; strings={strings:?}"
    );
    // Watchlist rows marked stale/old even though quote streams are Current.
    assert!(
        strings
            .iter()
            .any(|s| s.contains("EURUSD bid 1.08530") && s.contains("stale")),
        "watchlist quote must be marked stale when engine link is lost; strings={strings:?}"
    );
    // Chart lines show Old data.
    assert!(
        strings
            .iter()
            .any(|s| s.contains("Chart line") && s.contains("Old data")),
        "chart lines must be marked Old data when engine link is lost; strings={strings:?}"
    );

    // Switch bottom pane to Orders -> shows strip.
    harness.get_by_label("Orders").click();
    harness.run();
    let ord_strings = collect_accessible_strings(&harness);
    assert!(
        ord_strings
            .iter()
            .filter(|s| s.as_str() == "Engine link lost - last known data")
            .count()
            >= 3,
        "Orders must show 'Engine link lost - last known data'; strings={ord_strings:?}"
    );

    // Switch bottom pane to Account -> shows strip AND Link state: Engine link lost.
    harness.get_by_label("Account").click();
    harness.run();
    let acc_strings = collect_accessible_strings(&harness);
    assert!(
        acc_strings
            .iter()
            .any(|s| s == "Link state: Engine link lost"),
        "Account module must show 'Link state: Engine link lost'; strings={acc_strings:?}"
    );
    assert!(
        acc_strings
            .iter()
            .filter(|s| s.as_str() == "Engine link lost - last known data")
            .count()
            >= 3,
        "Account module must show 'Engine link lost - last known data' strip; strings={acc_strings:?}"
    );
}

#[test]
fn chart_shows_degraded_venue_link_banners() {
    for (link_state, connected, expected_strip) in [
        (
            "incomplete",
            true,
            "Account link: incomplete — state differs from venue",
        ),
        ("catching_up", true, "Account link: catching up"),
        (
            "current",
            false,
            "Account link: disconnected — venue connection is down",
        ),
    ] {
        let mut state = state_with_link(link_state, connected);
        // Close Positions, Orders, Account so ONLY Chart + Watchlist are open; that proves
        // the banner comes from Chart itself!
        let to_close: Vec<String> = state
            .workspace
            .layout
            .views
            .iter()
            .filter(|v| v.kind != "chart")
            .map(|v| v.id.clone())
            .collect();
        for vid in to_close {
            state.dispatch(Action::CloseModule { view_id: vid }, Instant::now());
        }
        let mut harness = build_harness(TickBrewApp::with_state(state));
        harness.run();
        let strings = collect_accessible_strings(&harness);
        assert!(
            strings.iter().any(|s| s == expected_strip),
            "Chart must show account_link_banner {expected_strip:?} for ({link_state}, {connected}); strings={strings:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// Item 3 tests
// ---------------------------------------------------------------------------

#[test]
fn watchlist_never_cuts_prices_and_degrades_in_order() {
    let make_state = || {
        let mut state = state_with_link("current", true);
        // Add a third instrument with a long symbol name to exercise symbol ellipsis.
        let mut store = AccountStore::new(SIM);
        store.apply_instruments(Ok(serde_json::from_value::<Instruments>(json!({
            "instruments": [
                {
                    "path": sim_instrument("XAUUSD"),
                    "symbol": "XAUUSD",
                    "kind": "cfd",
                    "quote_currency": "USD",
                    "price_precision": 2,
                    "tick_size": "0.01",
                    "size_increment": "1"
                },
                {
                    "path": sim_instrument("EURUSD"),
                    "symbol": "EURUSD",
                    "kind": "cfd",
                    "quote_currency": "USD",
                    "price_precision": 5,
                    "tick_size": "0.00001",
                    "size_increment": "1"
                },
                {
                    "path": sim_instrument("LONGSYMBOLNAME"),
                    "symbol": "LONGSYMBOLNAME",
                    "kind": "cfd",
                    "quote_currency": "USD",
                    "price_precision": 2,
                    "tick_size": "0.01",
                    "size_increment": "1"
                }
            ]
        }))
        .unwrap()));
        let mut quotes = BTreeMap::new();
        for (sym, bid, ask) in [
            ("XAUUSD", "2649.80", "2650.25"),
            ("EURUSD", "1.08495", "1.08515"),
            ("LONGSYMBOLNAME", "95432.50", "95433.00"),
        ] {
            let p = sim_instrument(sym);
            let mut qs = QuoteStore::new(&format!("{p}/quotes"));
            qs.apply(WatchEvent::Message(json!({
                "type": "quote",
                "path": p,
                "bid": bid,
                "ask": ask,
                "ts_event": T0
            })));
            quotes.insert(p, qs.view());
        }
        state.set_live_data(LiveData {
            account_path: Some(SIM.to_owned()),
            account_view: Some(store.view()),
            quotes,
            bars: BTreeMap::new(),
        });
        state
    };

    let assert_price_unclipped = |texts: &[PaintedText], price: &str, ctx_name: &str| -> f32 {
        let found = texts
            .iter()
            .find(|t| t.text == price)
            .unwrap_or_else(|| panic!("{ctx_name}: expected full price {price:?} to be painted"));
        let right = found.pos.x + found.size.x;
        assert!(
            found.pos.x >= found.clip_rect.left() - 0.5 && right <= found.clip_rect.right() + 0.5,
            "{ctx_name}: price {price:?} is clipped! pos.x={} right={} clip=[{}, {}]",
            found.pos.x,
            right,
            found.clip_rect.left(),
            found.clip_rect.right()
        );
        found.font_size
    };

    // 1. Default 1440x900 window: all prices AND spreads fit unclipped at normal font size (13.0).
    let mut harness =
        build_harness_size(TickBrewApp::with_state(make_state()), vec2(1440.0, 900.0));
    harness.run();
    let texts = collect_painted_texts(&harness);
    for price in [
        "2649.80", "2650.25", "1.08495", "1.08515", "95432.50", "95433.00",
    ] {
        let size = assert_price_unclipped(&texts, price, "default 1440");
        assert_eq!(
            size, 13.0,
            "default width should keep normal 13px tabular font"
        );
    }

    // Default 1440x900 with standard symbols: Spread is ALSO visible and unclipped.
    let mut h_std = build_harness_size(
        TickBrewApp::with_state(state_with_link("current", true)),
        vec2(1440.0, 900.0),
    );
    h_std.run();
    let t_std = collect_painted_texts(&h_std);
    assert!(t_std.iter().any(|t| t.text == "Spread"));
    assert_eq!(assert_price_unclipped(&t_std, "2649.80", "std 1440"), 13.0);
    assert_eq!(assert_price_unclipped(&t_std, "2650.25", "std 1440"), 13.0);
    assert_price_unclipped(&t_std, "0.45", "std 1440 spread");
    assert_price_unclipped(&t_std, "0.00020", "std 1440 spread");

    // Isolate Watchlist alone so we can test exact pane widths directly.
    let solo_watchlist = |width: f32| {
        let mut state = make_state();
        let to_close: Vec<String> = state
            .workspace
            .layout
            .views
            .iter()
            .filter(|v| v.kind != "watchlist")
            .map(|v| v.id.clone())
            .collect();
        for vid in to_close {
            state.dispatch(Action::CloseModule { view_id: vid }, Instant::now());
        }
        let mut h = build_harness_size(TickBrewApp::with_state(state), vec2(width, 400.0));
        h.run();
        h
    };

    // Wide pane (400px): Spread shown, full symbol, 13px numbers.
    let h_wide = solo_watchlist(400.0);
    let t_wide = collect_painted_texts(&h_wide);
    assert!(t_wide.iter().any(|t| t.text == "Spread"));
    assert!(t_wide.iter().any(|t| t.text == "LONGSYMBOLNAME"));
    assert_eq!(assert_price_unclipped(&t_wide, "2649.80", "400px"), 13.0);
    assert_price_unclipped(&t_wide, "0.00020", "400px spread");

    // Stage 1 (335px): Spread drops first; LONGSYMBOLNAME still whole; Bid/Ask still 13px.
    let h_s1 = solo_watchlist(335.0);
    let t_s1 = collect_painted_texts(&h_s1);
    assert!(
        !t_s1.iter().any(|t| t.text == "Spread"),
        "Spread must drop first when pane narrows"
    );
    assert!(
        t_s1.iter().any(|t| t.text == "LONGSYMBOLNAME"),
        "symbol stays whole before eliding"
    );
    assert_eq!(assert_price_unclipped(&t_s1, "95432.50", "335px"), 13.0);
    assert_eq!(assert_price_unclipped(&t_s1, "2649.80", "335px"), 13.0);

    // Stage 2 (255px): Spread dropped, LONGSYMBOLNAME shortened with ellipsis, Bid/Ask STILL 13px.
    let h_s2 = solo_watchlist(255.0);
    let t_s2 = collect_painted_texts(&h_s2);
    assert!(!t_s2.iter().any(|t| t.text == "Spread"));
    assert!(
        t_s2.iter()
            .any(|t| t.text.starts_with("LONG") && t.text.ends_with('…')),
        "long symbol must shorten with ellipsis before shrinking price font; texts={:?}",
        t_s2.iter().map(|t| &t.text).collect::<Vec<_>>()
    );
    assert_eq!(assert_price_unclipped(&t_s2, "95432.50", "255px"), 13.0);
    assert_eq!(assert_price_unclipped(&t_s2, "2649.80", "255px"), 13.0);

    // Stage 3 (190px): Spread dropped, symbol shortened, numbers step down to 11px and stay unclipped!
    let h_s3 = solo_watchlist(190.0);
    let t_s3 = collect_painted_texts(&h_s3);
    assert!(!t_s3.iter().any(|t| t.text == "Spread"));
    assert!(
        t_s3.iter().any(|t| t.text.ends_with('…')),
        "symbol must remain ellipsized in narrowest stage"
    );
    assert_eq!(assert_price_unclipped(&t_s3, "95432.50", "190px"), 11.0);
    assert_eq!(assert_price_unclipped(&t_s3, "2649.80", "190px"), 11.0);
}

#[test]
fn orders_and_positions_size_columns_to_content_and_scroll_sideways_when_narrow() {
    let mut state = state_with_link("current", true);
    let mut store = AccountStore::new(SIM);
    let huge_price = "123456789.12345";
    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "positions": [{
                "position_id": "P-1",
                "path": SIM,
                "symbol": "EURUSD",
                "state": "open",
                "side": "long",
                "quantity": "100000000",
                "avg_px_open": huge_price,
                "unrealized_pnl": "9876543.21",
                "realized_pnl": "0.00",
                "currency": "USD",
                "owner": "external",
                "ts_opened": T0,
                "ts_event": T0
            }]
        })),
    );
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "orders": [{
                "command_id": "O-1",
                "path": SIM,
                "symbol": "EURUSD",
                "side": "buy",
                "order_type": "limit",
                "quantity": "1000",
                "filled_quantity": "0",
                "price": "80123.45",
                "state": "unknown",
                "custody": "local",
                "history": [{"state": "unknown", "ts_event": T0}]
            }]
        })),
    );
    store.apply(
        AccountStream::ExternalOrders,
        WatchEvent::Message(json!({"type": "snapshot", "external_orders": []})),
    );
    state.live_data.account_view = Some(store.view());

    // Isolate Orders and Positions in a narrow pane (~350px logical = ~700px at scale 2).
    let to_close: Vec<String> = state
        .workspace
        .layout
        .views
        .iter()
        .filter(|v| !matches!(v.kind.as_str(), "positions" | "orders"))
        .map(|v| v.id.clone())
        .collect();
    for vid in to_close {
        state.dispatch(Action::CloseModule { view_id: vid }, Instant::now());
    }

    let mut harness = build_harness_size(TickBrewApp::with_state(state), vec2(360.0, 420.0));
    harness.run();

    // Positions: every painted text must be whole (never elided with '…') and must not be clipped
    // against its own cell; horizontal scroll moves header and rows together.
    let pos_texts = collect_painted_texts(&harness);
    assert!(
        !pos_texts.iter().any(|t| t.text.contains('…')),
        "Positions must never elide cells when narrow; texts={:?}",
        pos_texts.iter().map(|t| &t.text).collect::<Vec<_>>()
    );
    let pos_sym_header = pos_texts
        .iter()
        .find(|t| t.text == "Symbol")
        .expect("Positions Symbol header");
    let pos_sym_cell = pos_texts
        .iter()
        .find(|t| t.text == "EURUSD" && t.pos.y > pos_sym_header.pos.y)
        .expect("Positions EURUSD cell");
    assert!(
        (pos_sym_header.pos.x - pos_sym_cell.pos.x).abs() < 2.0,
        "header and row symbol must align before scroll: hdr={} cell={}",
        pos_sym_header.pos.x,
        pos_sym_cell.pos.x
    );
    let pos_header_x_before = pos_sym_header.pos.x;
    let pos_cell_x_before = pos_sym_cell.pos.x;

    // Scroll Positions sideways to the right to reveal Avg Entry (huge_price).
    let pane_center = Pos2::new(180.0, 200.0);
    harness.hover_at(pane_center);
    harness.event(Event::MouseWheel {
        unit: MouseWheelUnit::Point,
        delta: vec2(-260.0, 0.0),
        modifiers: Modifiers::NONE,
        phase: egui::TouchPhase::Move,
        source: egui::MouseWheelSource::Wheel,
    });
    harness.run();
    let pos_after = collect_painted_texts(&harness);
    assert!(
        pos_after.iter().any(|t| t.text == huge_price),
        "Positions full avg_entry {huge_price} must be readable after scrolling sideways; texts={:?}",
        pos_after.iter().map(|t| &t.text).collect::<Vec<_>>()
    );
    let pos_sym_header_after = pos_after
        .iter()
        .find(|t| t.text == "Symbol")
        .expect("Symbol header after scroll");
    let pos_header_x_after = pos_sym_header_after.pos.x;
    let pos_cell_x_after = pos_after
        .iter()
        .find(|t| t.text == "EURUSD" && t.pos.y > pos_sym_header_after.pos.y)
        .expect("EURUSD cell after scroll")
        .pos
        .x;
    assert!(
        pos_header_x_after < pos_header_x_before - 20.0,
        "Positions header must scroll sideways with rows: before={pos_header_x_before} after={pos_header_x_after}"
    );
    assert!(
        ((pos_header_x_after - pos_header_x_before) - (pos_cell_x_after - pos_cell_x_before)).abs()
            < 2.0,
        "Positions header and rows must scroll together by the same offset"
    );

    // Switch to Orders at the same narrow width (~360px): no text or number cut or elided.
    harness.get_by_label("Orders").click();
    harness.run();
    let ord_texts = collect_painted_texts(&harness);
    assert!(
        !ord_texts.iter().any(|t| t.text.contains('…')),
        "Orders must never elide price or text when narrow; texts={:?}",
        ord_texts.iter().map(|t| &t.text).collect::<Vec<_>>()
    );
    let ord_sym_header = ord_texts
        .iter()
        .find(|t| t.text == "Symbol")
        .expect("Orders Symbol header");
    // Check visible left-side columns are completely unclipped within their own column width.
    for expected in ["Time", "Symbol", "Side", "Type", "EURUSD", "Buy", "Limit"] {
        let item = ord_texts
            .iter()
            .find(|t| {
                t.text == expected && (expected != "EURUSD" || t.pos.y > ord_sym_header.pos.y)
            })
            .unwrap_or_else(|| {
                panic!(
                    "Orders missing {expected:?}; texts={:?}",
                    ord_texts.iter().map(|t| &t.text).collect::<Vec<_>>()
                )
            });
        // Check it is not cut off by a narrower column clip (allow only the ScrollArea viewport edge).
        if item.pos.x + item.size.x <= 340.0 {
            assert!(
                item.pos.x + item.size.x <= item.clip_rect.right() + 0.5,
                "Orders text {expected:?} is clipped inside its column: pos={} size={} clip={:?}",
                item.pos.x,
                item.size.x,
                item.clip_rect
            );
        }
    }

    let ord_hdr_before = ord_sym_header.pos.x;
    let ord_cell_before = ord_texts
        .iter()
        .find(|t| t.text == "EURUSD" && t.pos.y > ord_sym_header.pos.y)
        .expect("Orders EURUSD cell")
        .pos
        .x;

    // Scroll Orders sideways to reveal Filled, Price ("80123.45"), State ("unknown"), Tags.
    harness.hover_at(pane_center);
    harness.event(Event::MouseWheel {
        unit: MouseWheelUnit::Point,
        delta: vec2(-320.0, 0.0),
        modifiers: Modifiers::NONE,
        phase: egui::TouchPhase::Move,
        source: egui::MouseWheelSource::Wheel,
    });
    harness.run();
    let ord_after = collect_painted_texts(&harness);
    assert!(
        !ord_after.iter().any(|t| t.text.contains('…')),
        "Orders must never elide price after scroll; texts={:?}",
        ord_after.iter().map(|t| &t.text).collect::<Vec<_>>()
    );
    for expected in ["Filled", "Price", "State", "80123.45", "unknown"] {
        let item = ord_after
            .iter()
            .find(|t| t.text == expected)
            .unwrap_or_else(|| {
                panic!(
                    "Orders missing {expected:?} after horizontal scroll; texts={:?}",
                    ord_after.iter().map(|t| &t.text).collect::<Vec<_>>()
                )
            });
        if item.pos.x >= 10.0 && item.pos.x + item.size.x <= 345.0 {
            assert!(
                item.pos.x + item.size.x <= item.clip_rect.right() + 0.5,
                "Orders text {expected:?} clipped after scroll: pos={} size={} clip={:?}",
                item.pos.x,
                item.size.x,
                item.clip_rect
            );
        }
    }
    let ord_sym_header_after = ord_after
        .iter()
        .find(|t| t.text == "Symbol")
        .expect("Orders Symbol header after scroll");
    let ord_hdr_after = ord_sym_header_after.pos.x;
    let ord_cell_after = ord_after
        .iter()
        .find(|t| t.text == "EURUSD" && t.pos.y > ord_sym_header_after.pos.y)
        .expect("Orders EURUSD cell after scroll")
        .pos
        .x;
    assert!(
        ord_hdr_after < ord_hdr_before - 20.0,
        "Orders header must scroll sideways with rows: before={ord_hdr_before} after={ord_hdr_after}"
    );
    assert!(
        ((ord_hdr_after - ord_hdr_before) - (ord_cell_after - ord_cell_before)).abs() < 2.0,
        "Orders header and rows must scroll together by the same offset"
    );

    // With room enough (1440x900), Orders and Positions fit in the pane width without horizontal
    // scroll and keep their proportional layout.
    let wide_state = state_with_link("current", true);
    let mut wide_harness =
        build_harness_size(TickBrewApp::with_state(wide_state), vec2(1440.0, 900.0));
    wide_harness.run();
    wide_harness.get_by_label("Orders").click();
    wide_harness.run();
    let wide_ord = collect_painted_texts(&wide_harness);
    let wide_sym_before = wide_ord
        .iter()
        .find(|t| t.text == "Symbol")
        .expect("wide Orders Symbol header")
        .pos
        .x;
    wide_harness.hover_at(Pos2::new(720.0, 760.0));
    wide_harness.event(Event::MouseWheel {
        unit: MouseWheelUnit::Point,
        delta: vec2(-200.0, 0.0),
        modifiers: Modifiers::NONE,
        phase: egui::TouchPhase::Move,
        source: egui::MouseWheelSource::Wheel,
    });
    wide_harness.run();
    let wide_ord_after = collect_painted_texts(&wide_harness);
    let wide_sym_after = wide_ord_after
        .iter()
        .find(|t| t.text == "Symbol")
        .expect("wide Orders Symbol header after wheel")
        .pos
        .x;
    assert!(
        (wide_sym_after - wide_sym_before).abs() < 0.5,
        "Orders with enough room must not scroll sideways: before={wide_sym_before} after={wide_sym_after}"
    );
}

// ---------------------------------------------------------------------------
// Item 4 tests
// ---------------------------------------------------------------------------

#[test]
fn add_module_splits_along_longer_side_handles_none_empty_and_persists() {
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");
    let state = AppState::from_workspace_file(
        ws_path.clone(),
        CliConfig {
            server: DEFAULT_SERVER.to_owned(),
            token: Some("tok".to_owned()),
            workspace_path: Some(ws_path.clone()),
            help: false,
        },
    );
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    // 1. Chart is active and wide (width > height) -> Add Orders splits Chart horizontally (right).
    let chart_id = harness
        .state()
        .state()
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "chart")
        .unwrap()
        .id
        .clone();
    let chart_rect_before = find_pane_rect(harness.state(), &chart_id);
    assert!(chart_rect_before.width() > chart_rect_before.height());
    let rev_before = harness.state().state().workspace.revision;

    harness.get_by_label("Add module").click();
    harness.run();
    harness.get_by_label("Add Orders").click();
    harness.run();

    let new_orders_id = harness
        .state()
        .state()
        .workspace
        .layout
        .views
        .last()
        .unwrap()
        .id
        .clone();
    assert_eq!(
        harness.state().state().active_view_id.as_deref(),
        Some(new_orders_id.as_str()),
        "new module must become active"
    );
    assert_eq!(
        harness.state().state().workspace.revision,
        rev_before + 1,
        "AddView + Arrange must happen in one apply (one revision)"
    );
    let chart_rect_after = find_pane_rect(harness.state(), &chart_id);
    let new_orders_rect = find_pane_rect(harness.state(), &new_orders_id);
    assert!(
        new_orders_rect.left() > chart_rect_after.left()
            && (new_orders_rect.top() - chart_rect_after.top()).abs() < 4.0,
        "new module must be to the RIGHT of wide Chart: chart={chart_rect_after:?} new={new_orders_rect:?}"
    );
    assert!(
        (chart_rect_after.width() - new_orders_rect.width()).abs() < 20.0,
        "wide Chart must split in halves: chart_w={} new_w={}",
        chart_rect_after.width(),
        new_orders_rect.width()
    );
    assert_eq!(
        tree_to_arrangement(harness.state().tree()),
        harness.state().state().workspace.layout.windows[0].arrangement
    );

    // 2. Watchlist is tall (height > width) -> focus Watchlist, Add Account splits vertically (below).
    let watchlist_id = harness
        .state()
        .state()
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "watchlist")
        .unwrap()
        .id
        .clone();
    let wl_before = find_pane_rect(harness.state(), &watchlist_id);
    assert!(wl_before.height() > wl_before.width());

    harness.get_by_label("Watchlist").click();
    harness.run();
    harness.get_by_label("Add module").click();
    harness.run();
    harness.get_by_label("Add Account").click();
    harness.run();

    let new_account_id = harness
        .state()
        .state()
        .workspace
        .layout
        .views
        .last()
        .unwrap()
        .id
        .clone();
    let wl_after = find_pane_rect(harness.state(), &watchlist_id);
    let new_acc_rect = find_pane_rect(harness.state(), &new_account_id);
    assert!(
        new_acc_rect.top() > wl_after.top() && (new_acc_rect.left() - wl_after.left()).abs() < 4.0,
        "new module must be BELOW tall Watchlist: wl={wl_after:?} new={new_acc_rect:?}"
    );
    assert!(
        (wl_after.height() - new_acc_rect.height()).abs() < 25.0,
        "tall Watchlist must split in halves: wl_h={} new_h={}",
        wl_after.height(),
        new_acc_rect.height()
    );

    // 3. Saved and restored identically after restart.
    let saved_arr = harness.state().state().workspace.layout.windows[0]
        .arrangement
        .clone();
    harness.state_mut().state_mut().save_on_exit();
    let reopened = AppState::from_workspace_file(
        ws_path,
        CliConfig {
            server: DEFAULT_SERVER.to_owned(),
            token: Some("tok".to_owned()),
            workspace_path: None,
            help: false,
        },
    );
    assert_eq!(reopened.workspace.layout.windows[0].arrangement, saved_arr);

    // 4. Without a screen size (pure state test) and with active_view_id = None -> splits largest side by side.
    let mut pure = AppState::new(CliConfig::default());
    pure.active_view_id = None;
    pure.dispatch(
        Action::AddModule {
            kind: "orders".to_owned(),
        },
        Instant::now(),
    );
    let added = pure.workspace.layout.views.last().unwrap().id.clone();
    assert_eq!(pure.active_view_id.as_deref(), Some(added.as_str()));
    let ArrangementNode::Split { children: top, .. } =
        &pure.workspace.layout.windows[0].arrangement
    else {
        panic!("expected root split");
    };
    let ArrangementNode::Split {
        split: SplitAxis::Horizontal,
        children: row,
        ..
    } = &top[0]
    else {
        panic!("expected horizontal top row");
    };
    assert_eq!(row.len(), 3, "largest pane (Chart) must split side by side");
    assert!(
        matches!(&row[1], ArrangementNode::Tabs { tabs, .. } if tabs == std::slice::from_ref(&added)),
        "new module must be second (right of Chart) in its own pane; row={row:?}"
    );

    // 5. Empty window -> new module takes all of it.
    let ids: Vec<String> = pure
        .workspace
        .layout
        .views
        .iter()
        .map(|v| v.id.clone())
        .collect();
    for id in ids {
        pure.dispatch(Action::CloseModule { view_id: id }, Instant::now());
    }
    pure.dispatch(
        Action::AddModule {
            kind: "chart".to_owned(),
        },
        Instant::now(),
    );
    let only_id = pure.workspace.layout.views[0].id.clone();
    assert!(matches!(
        &pure.workspace.layout.windows[0].arrangement,
        ArrangementNode::Tabs { tabs, .. } if tabs == &[only_id]
    ));
}

// ---------------------------------------------------------------------------
// Item 5 tests
// ---------------------------------------------------------------------------

#[test]
fn accessible_action_closes_account_list_and_add_module_menu() {
    let state = state_with_link("current", true);
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    // Account selector: open via accessible action, choose SIM-002 via accessible action.
    accesskit_click(&mut harness, "Account selector");
    harness.run();
    assert!(
        harness.query_by_label("SIM-002 (TickBrew · sim)").is_some(),
        "account list should be open"
    );

    accesskit_click(&mut harness, "SIM-002 (TickBrew · sim)");
    harness.run();
    assert_eq!(
        harness.state().state().selected_account.as_deref(),
        Some(SIM2)
    );
    assert!(
        harness.query_by_label("SIM-002 (TickBrew · sim)").is_none(),
        "choosing an account via accessible action must close the account list"
    );

    // Next accessible press on Account selector must OPEN it (not close it!).
    accesskit_click(&mut harness, "Account selector");
    harness.run();
    assert!(
        harness.query_by_label("SIM-002 (TickBrew · sim)").is_some(),
        "next press on Account selector must open the list"
    );

    // Close by picking SIM-001 again.
    accesskit_click(&mut harness, "SIM-001 (TickBrew · sim)");
    harness.run();
    assert!(harness.query_by_label("SIM-002 (TickBrew · sim)").is_none());

    // Add module menu: open via accessible action, choose Add Orders via accessible action.
    accesskit_click(&mut harness, "Add module");
    harness.run();
    assert!(
        harness.query_by_label("Add Orders").is_some(),
        "Add module menu should be open"
    );

    accesskit_click(&mut harness, "Add Orders");
    harness.run();
    assert!(
        harness.query_by_label("Add Orders").is_none(),
        "choosing a module via accessible action must close the Add module menu"
    );

    // Next accessible press on Add module must OPEN it (not close it!).
    accesskit_click(&mut harness, "Add module");
    harness.run();
    assert!(
        harness.query_by_label("Add Orders").is_some(),
        "next press on Add module must open the menu"
    );
}

// ---------------------------------------------------------------------------
// K8c review tests (items 1-7, 10)
// ---------------------------------------------------------------------------

fn store_with_statuses(
    orders_current: bool,
    positions_current: bool,
    balance_state: Option<&str>,
    link_state: Option<(&str, bool)>,
    link_lost_streams: bool,
) -> AccountStore {
    let mut store = AccountStore::new(SIM);
    store.apply_instruments(Ok(serde_json::from_value::<Instruments>(json!({
        "instruments": [{
            "path": sim_instrument("EURUSD"),
            "symbol": "EURUSD",
            "kind": "cfd",
            "quote_currency": "USD",
            "price_precision": 5,
            "tick_size": "0.00001",
            "size_increment": "1"
        }]
    }))
    .unwrap()));
    if orders_current {
        store.apply(
            AccountStream::Orders,
            WatchEvent::Message(json!({"type": "snapshot", "orders": []})),
        );
    }
    if positions_current {
        store.apply(
            AccountStream::Positions,
            WatchEvent::Message(json!({"type": "snapshot", "positions": []})),
        );
    }
    if let Some(bal) = balance_state {
        store.apply(
            AccountStream::Balance,
            WatchEvent::Message(json!({
                "type": "balance",
                "path": SIM,
                "currency": "USD",
                "balance": bal,
                "ts_event": T0
            })),
        );
    }
    if let Some((ls, conn)) = link_state {
        store.apply(
            AccountStream::Link,
            WatchEvent::Message(json!({
                "type": "link",
                "path": SIM,
                "state": ls,
                "connected": conn,
                "ts_event": T0
            })),
        );
    }
    if link_lost_streams {
        for s in [
            AccountStream::Orders,
            AccountStream::Positions,
            AccountStream::Balance,
        ] {
            store.apply(
                s,
                WatchEvent::Resyncing {
                    cause: ClientError::ServerClosed,
                    wait: Duration::from_secs(1),
                },
            );
        }
    }
    store
}

#[test]
fn failed_manual_attempt_clears_by_level_and_healthy_failure_stays_in_form_with_bar_priority() {
    // Part A: level-triggered clearing even when the frame transitioning out of LinkLost has
    // nothing Current yet, AND when balance has not been reported by the Gateway.
    let mut state = state_with_link("current", true);
    // Put streams in LinkLost first.
    let lost_store = store_with_statuses(true, true, None, None, true);
    state.live_data.account_view = Some(lost_store.view());
    // Simulate a manual reconnect failure while link is lost.
    state.dispatch(
        Action::SubmitConnect {
            server: DEFAULT_SERVER.to_owned(),
            token: "tok".to_owned(),
        },
        Instant::now(),
    );
    state.apply_gateway_event(GatewayEvent::ConnectFailed {
        server: DEFAULT_SERVER.to_owned(),
        cause: "connection refused".to_owned(),
    });
    assert!(matches!(
        state.reconnect_attempt,
        ReconnectAttempt::Failed { .. }
    ));
    assert!(state.show_connect_form);

    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();
    // Priority 1: Gateway link lost goes BEFORE failed manual attempt in BOTH bars!
    let strings_lost = collect_accessible_strings(&harness);
    assert!(
        strings_lost.iter().any(|s| s == "Gateway Link lost"),
        "top bar must show Gateway Link lost before Failed; strings={strings_lost:?}"
    );
    assert!(
        strings_lost
            .iter()
            .any(|s| s.contains("Gateway link lost · reconnecting to")),
        "status bar must show Gateway link lost before Gateway error; strings={strings_lost:?}"
    );
    assert!(
        !strings_lost.iter().any(|s| s == "Gateway Failed"),
        "top bar must not show Gateway Failed while Gateway link is lost; strings={strings_lost:?}"
    );
    assert!(
        !strings_lost.iter().any(|s| s.contains("Gateway error")),
        "status bar must not show Gateway error while Gateway link is lost; strings={strings_lost:?}"
    );

    // Priority 2: Engine link lost (not healthy: orders still Loading) goes BEFORE failed attempt
    // in BOTH bars!
    let engine_lost_loading =
        store_with_statuses(false, false, None, Some(("unknown", false)), false);
    harness.state_mut().state_mut().live_data.account_view = Some(engine_lost_loading.view());
    harness.run();
    let strings_eng = collect_accessible_strings(&harness);
    assert!(
        strings_eng.iter().any(|s| s == "Gateway Engine link lost"),
        "top bar must show Gateway Engine link lost before Failed; strings={strings_eng:?}"
    );
    assert!(
        strings_eng
            .iter()
            .any(|s| s.contains("Engine link lost · alice @")),
        "status bar must show Engine link lost before Gateway error; strings={strings_eng:?}"
    );

    // Intermediate frame: link is no longer LinkLost (all Loading, nothing Current yet).
    // ReconnectAttempt::Failed stays, and now with no real loss both bars show Failed / error.
    let loading_store = store_with_statuses(false, false, None, None, false);
    harness.state_mut().state_mut().live_data.account_view = Some(loading_store.view());
    harness.run();
    assert!(matches!(
        harness.state().state().reconnect_attempt,
        ReconnectAttempt::Failed { .. }
    ));
    let strings_loading = collect_accessible_strings(&harness);
    assert!(strings_loading.iter().any(|s| s == "Gateway Failed"));
    assert!(
        strings_loading
            .iter()
            .any(|s| s.contains("Gateway error ("))
    );

    // Next frame: orders & positions become Current, while balance was NEVER reported (Loading, None).
    // Level-triggered note_stream_health must STILL clear ReconnectAttempt::Failed, close the form,
    // and show Connected in both bars!
    let recovered_no_balance = store_with_statuses(true, true, None, None, false);
    harness.state_mut().state_mut().live_data.account_view = Some(recovered_no_balance.view());
    harness.run();
    assert_eq!(
        harness.state().state().reconnect_attempt,
        ReconnectAttempt::Idle,
        "level check must clear ReconnectAttempt::Failed when orders and positions are Current and balance is unreported"
    );
    assert!(
        !harness.state().state().show_connect_form,
        "connect form opened by reconnect failure must close once session is healthy"
    );
    let strings_ok = collect_accessible_strings(&harness);
    assert!(
        strings_ok.iter().any(|s| s == "Gateway Connected"),
        "top bar must show Gateway Connected after level recovery; strings={strings_ok:?}"
    );
    assert!(
        strings_ok
            .iter()
            .any(|s| s.contains("Gateway connected · alice @")),
        "status bar must show Gateway connected after level recovery; strings={strings_ok:?}"
    );

    // Part B: Failure arriving when the session is ALREADY healthy (no loss) is told once in the
    // form and does NOT turn the bars red!
    harness.state_mut().dispatch(Action::SubmitConnect {
        server: DEFAULT_SERVER.to_owned(),
        token: "tok".to_owned(),
    });
    harness
        .state_mut()
        .state_mut()
        .apply_gateway_event(GatewayEvent::ConnectFailed {
            server: DEFAULT_SERVER.to_owned(),
            cause: "temporary 503".to_owned(),
        });
    harness.run();
    assert_eq!(
        harness.state().state().reconnect_attempt,
        ReconnectAttempt::Idle,
        "failure arriving on a healthy session must not leave ReconnectAttempt::Failed"
    );
    assert!(
        harness.state().state().show_connect_form,
        "failure on a healthy session must be told once in the connect form"
    );
    let strings_healthy_fail = collect_accessible_strings(&harness);
    assert!(
        strings_healthy_fail
            .iter()
            .any(|s| s.contains("temporary 503")),
        "form must show the failure cause once; strings={strings_healthy_fail:?}"
    );
    assert!(
        strings_healthy_fail
            .iter()
            .any(|s| s == "Gateway Connected"),
        "top bar must stay Gateway Connected (not red Failed); strings={strings_healthy_fail:?}"
    );
    assert!(
        strings_healthy_fail
            .iter()
            .any(|s| s.contains("Gateway connected · alice @")),
        "status bar must stay Gateway connected (not red error); strings={strings_healthy_fail:?}"
    );

    // Closing the form clears the one-shot error.
    harness.state_mut().dispatch(Action::CloseConnectForm);
    harness.run();
    assert!(!harness.state().state().show_connect_form);
    assert!(harness.state().state().connect_form_error.is_none());

    // Part C: Attempt started while link was lost, session recovers BEFORE ConnectFailed arrives.
    // Failure still arrives over a healthy session -> told once in form, bars stay healthy.
    let lost_again = store_with_statuses(true, true, Some("1000.00"), None, true);
    harness.state_mut().state_mut().live_data.account_view = Some(lost_again.view());
    harness.run();
    harness.state_mut().dispatch(Action::SubmitConnect {
        server: DEFAULT_SERVER.to_owned(),
        token: "tok".to_owned(),
    });
    let recovered_again = store_with_statuses(true, true, Some("1000.00"), None, false);
    harness.state_mut().state_mut().live_data.account_view = Some(recovered_again.view());
    harness.run();
    harness
        .state_mut()
        .state_mut()
        .apply_gateway_event(GatewayEvent::ConnectFailed {
            server: DEFAULT_SERVER.to_owned(),
            cause: "late timeout".to_owned(),
        });
    harness.run();
    assert_eq!(
        harness.state().state().reconnect_attempt,
        ReconnectAttempt::Idle
    );
    assert!(harness.state().state().show_connect_form);
    assert!(has_accessible(&harness, "late timeout"));
    assert!(has_accessible(&harness, "Gateway Connected"));
    assert!(has_accessible(&harness, "Gateway connected · alice @"));
}

#[test]
fn healthy_session_manual_connect_failure_via_stub_gateway_does_not_turn_bars_red() {
    let gw = StubGateway::start_with_balance(None);
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");
    let config = CliConfig {
        server: gw.url.clone(),
        token: Some("tok-alice".to_owned()),
        workspace_path: Some(ws_path),
        help: false,
    };
    let mut harness = build_harness(TickBrewApp::new(config));
    wait_until(&mut harness, "initial live rows without balance", |h| {
        has_accessible(h, "Position EURUSD Long") && has_accessible(h, "EURUSD bid 1.08500")
    });

    // Fail the next HTTP /users/me while WS feeds stay healthy.
    gw.fail_next_whoami();
    harness.state_mut().dispatch(Action::SubmitConnect {
        server: gw.url.clone(),
        token: "tok-alice".to_owned(),
    });
    wait_until(&mut harness, "healthy failure told in form", |h| {
        h.state().state().show_connect_form && has_accessible(h, "temporary error")
    });
    assert_eq!(
        harness.state().state().reconnect_attempt,
        ReconnectAttempt::Idle
    );
    assert!(has_accessible(&harness, "Gateway Connected"));
    assert!(has_accessible(&harness, "Gateway connected · alice @"));
}

#[test]
fn manual_connect_on_healthy_preserved_session_keeps_bars_clx_and_takes_new_accounts() {
    let gw = StubGateway::start("10000.00");
    gw.set_warnings_confirm(true);
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");
    let config = CliConfig {
        server: gw.url.clone(),
        token: Some("tok-alice".to_owned()),
        workspace_path: Some(ws_path),
        help: false,
    };
    let mut harness = build_harness(TickBrewApp::new(config));

    // Bind Chart/link group A to EURUSD and wait for live feed + initial bar.
    wait_until(&mut harness, "connected to SIM-001", |h| {
        has_accessible(h, "Position EURUSD Long") && has_accessible(h, "EURUSD bid 1.08500")
    });
    let eur_path = sim_instrument("EURUSD");
    harness.state_mut().dispatch(Action::BindLinkGroup {
        group_id: "A".to_owned(),
        instrument: Some(eur_path.clone()),
    });
    harness.run();
    // Push two additional minutes of quotes on the live quote feed so the chart accumulates 3 bars.
    gw.push_quote("1.08510", "1.08530", T0 + MINUTE);
    gw.push_quote("1.08520", "1.08540", T0 + 2 * MINUTE);
    wait_until(&mut harness, "3 accumulated time bars", |h| {
        h.state()
            .state()
            .active_bars(&eur_path)
            .is_some_and(|b| b.bars.len() == 3)
    });
    let opens_before = gw.quote_ws_opens();

    // Open a panic close confirmation on SIM-001.
    harness.get_by_label("Panic close SIM-001").click();
    wait_until(&mut harness, "panic close confirmation open", |h| {
        h.query_by_label("Cancel").is_some() && h.query_by_label("Close everything").is_some()
    });

    // Server now lists a second account SIM-002; user submits manual connect with same server/token.
    gw.set_include_second_account(true);
    let whoami_before = gw.whoami_calls();
    harness.state_mut().dispatch(Action::SubmitConnect {
        server: gw.url.clone(),
        token: "tok-alice".to_owned(),
    });
    wait_until(&mut harness, "new account list taken", |h| {
        gw.whoami_calls() > whoami_before
            && h.state().state().accounts.iter().any(|a| a.path == SIM2)
    });
    harness.run();

    // Feeds, accumulated time bars, and the open panic close confirmation MUST all be kept!
    assert_eq!(
        gw.quote_ws_opens(),
        opens_before,
        "quote feed must not be dropped and reopened on healthy same-session reconnect"
    );
    assert_eq!(
        harness
            .state()
            .state()
            .active_bars(&eur_path)
            .map(|b| b.bars.len()),
        Some(3),
        "accumulated time bars must stay intact after healthy same-session reconnect"
    );
    assert!(
        harness.query_by_label("Cancel").is_some()
            && harness.query_by_label("Close everything").is_some(),
        "open panic close confirmation must stay open when generation is kept"
    );
}

#[test]
fn retry_connect_uses_failed_server_not_edited_server_field() {
    // 1. Initial connection failure.
    let mut state = AppState::new(CliConfig {
        server: "http://127.0.0.1:7600".to_owned(),
        token: Some("secret-token".to_owned()),
        workspace_path: None,
        help: false,
    });
    state.dispatch(
        Action::SubmitConnect {
            server: "http://127.0.0.1:7600".to_owned(),
            token: "secret-token".to_owned(),
        },
        Instant::now(),
    );
    state.apply_gateway_event(GatewayEvent::ConnectFailed {
        server: "http://127.0.0.1:7600".to_owned(),
        cause: "connection refused".to_owned(),
    });

    // User edits the server field in the form to another server without submitting the token there.
    state.connect_server_input = "http://evil.invalid:9999".to_owned();
    assert!(
        !state.can_retry_same_server(&state.connect_server_input),
        "edited server field must not allow silent retry"
    );
    let outcome = state.dispatch(Action::RetryConnect, Instant::now());
    let req = outcome
        .connect_request
        .expect("RetryConnect must retry the failed server");
    assert_eq!(
        req.server, "http://127.0.0.1:7600",
        "RetryConnect must send the token ONLY to the server that failed, never the edited input field"
    );
    assert_eq!(req.token, "secret-token");

    // 2. Preserved-session ReconnectAttempt::Failed.
    let mut connected = state_with_link("current", true);
    let lost = store_with_statuses(true, true, Some("1000"), None, true);
    connected.live_data.account_view = Some(lost.view());
    connected.dispatch(
        Action::SubmitConnect {
            server: DEFAULT_SERVER.to_owned(),
            token: "tok".to_owned(),
        },
        Instant::now(),
    );
    connected.apply_gateway_event(GatewayEvent::ConnectFailed {
        server: DEFAULT_SERVER.to_owned(),
        cause: "connection refused".to_owned(),
    });
    connected.connect_server_input = "http://other-host.invalid:8080".to_owned();
    let outcome = connected.dispatch(Action::RetryConnect, Instant::now());
    let req = outcome
        .connect_request
        .expect("RetryConnect must retry the preserved session server");
    assert_eq!(req.server, DEFAULT_SERVER);
    assert_eq!(req.token, "tok");
    assert!(req.preserve_session);
}

#[test]
fn narrow_cell_paints_ellipsis_and_pane_min_width_keeps_usual_watchlist_prices() {
    // Part A: even in an ultra-narrow Watchlist where bid/ask cells are narrower than "…",
    // paint_elided_text still paints "…" so prices never disappear without a sign.
    let mut narrow_state = state_with_link("current", true);
    let to_close: Vec<String> = narrow_state
        .workspace
        .layout
        .views
        .iter()
        .filter(|v| v.kind != "watchlist")
        .map(|v| v.id.clone())
        .collect();
    for vid in to_close {
        narrow_state.dispatch(Action::CloseModule { view_id: vid }, Instant::now());
    }
    // 48px total width -> remove_reserve=26 -> content_w=22 -> sym~5.5, bid~8.2, ask~8.2 (narrower than "…").
    let mut h_tiny = build_harness_size(TickBrewApp::with_state(narrow_state), vec2(48.0, 300.0));
    h_tiny.run();
    let tiny_texts = collect_painted_texts(&h_tiny);
    let ellipsis_count = tiny_texts.iter().filter(|t| t.text == "…").count();
    assert!(
        ellipsis_count >= 4,
        "ultra-narrow cells must still paint an ellipsis rather than vanishing; ellipsis_count={ellipsis_count}, texts={:?}",
        tiny_texts.iter().map(|t| &t.text).collect::<Vec<_>>()
    );

    // Part B: in the default arrangement, dragging the Chart/Watchlist border all the way right
    // stops Watchlist at a minimum width where usual symbols + bid + ask fit whole and unclipped.
    let state = state_with_link("current", true);
    let mut harness = build_harness_size(TickBrewApp::with_state(state), vec2(1440.0, 900.0));
    harness.run();

    let chart_id = harness
        .state()
        .state()
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "chart")
        .unwrap()
        .id
        .clone();
    let watchlist_id = harness
        .state()
        .state()
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "watchlist")
        .unwrap()
        .id
        .clone();

    let chart_rect = find_pane_rect(harness.state(), &chart_id);
    let wl_rect = find_pane_rect(harness.state(), &watchlist_id);
    let border_pos = Pos2::new(
        (chart_rect.right() + wl_rect.left()) * 0.5,
        chart_rect.center().y,
    );
    let far_right = Pos2::new(1435.0, border_pos.y);

    harness.hover_at(border_pos);
    harness.step();
    harness.drag_at(border_pos);
    harness.step();
    harness.hover_at(far_right);
    harness.step();
    harness.drop_at(far_right);
    harness.run();

    let wl_after = find_pane_rect(harness.state(), &watchlist_id);
    assert!(
        wl_after.width() >= 210.0,
        "Watchlist pane must have a minimum width that fits symbol, bid and ask; got {}",
        wl_after.width()
    );
    let texts = collect_painted_texts(&harness);
    for expected in [
        "EURUSD", "1.08530", "1.08550", "XAUUSD", "2649.80", "2650.25",
    ] {
        let item = texts
            .iter()
            .find(|t| t.text == expected)
            .unwrap_or_else(|| {
                panic!(
                    "expected {expected:?} whole at minimum pane width {}; texts={:?}",
                    wl_after.width(),
                    texts.iter().map(|t| &t.text).collect::<Vec<_>>()
                )
            });
        assert!(
            item.pos.x >= item.clip_rect.left() - 0.5
                && item.pos.x + item.size.x <= item.clip_rect.right() + 0.5,
            "{expected:?} clipped at minimum pane width: pos={} size={} clip={:?}",
            item.pos.x,
            item.size.x,
            item.clip_rect
        );
    }
}

#[test]
fn stale_unknown_link_in_account_summary_uses_engine_link_lost_words() {
    let mut store = AccountStore::new(SIM);
    store.apply(
        AccountStream::Link,
        WatchEvent::Message(json!({
            "type": "link",
            "path": SIM,
            "state": "unknown",
            "connected": false,
            "ts_event": T0
        })),
    );
    store.apply(
        AccountStream::Link,
        WatchEvent::Resyncing {
            cause: ClientError::ServerClosed,
            wait: Duration::from_secs(1),
        },
    );
    let summary = build_account_summary(None, Some(&store.view()));
    assert_eq!(summary.link_state, "Engine link lost (stale)");
    assert!(!summary.link_state.contains("unknown"));
}

#[test]
fn chart_engine_link_lost_takes_precedence_over_quote_banner() {
    // Isolate Chart so any strip string comes strictly from the Chart module.
    let mut state = state_with_link("unknown", false);
    let to_close: Vec<String> = state
        .workspace
        .layout
        .views
        .iter()
        .filter(|v| v.kind != "chart")
        .map(|v| v.id.clone())
        .collect();
    for vid in to_close {
        state.dispatch(Action::CloseModule { view_id: vid }, Instant::now());
    }

    // Give the bound instrument's quote stream a fault (quote_banner = "Not available") while
    // engine_lost is also true.
    let eur_path = sim_instrument("EURUSD");
    let mut q = QuoteStore::new(&format!("{eur_path}/quotes"));
    q.apply(WatchEvent::Message(json!({
        "type": "quote",
        "path": eur_path,
        "bid": "1.08510",
        "ask": "1.08530",
        "ts_event": T0
    })));
    q.apply(WatchEvent::NotAvailable {
        cause: ClientError::NotFound(ApiError {
            code: "not_found".to_owned(),
            message: "gone".to_owned(),
        }),
        wait: Duration::from_secs(1),
    });
    state.live_data.quotes.insert(eur_path.clone(), q.view());
    state
        .live_data
        .bars
        .insert(eur_path.clone(), q.bars(MINUTE));

    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();
    let strings = collect_accessible_strings(&harness);
    assert!(
        strings
            .iter()
            .any(|s| s == "Engine link lost - last known data"),
        "Chart must show Engine link lost before quote banner; strings={strings:?}"
    );
    assert!(
        !strings.iter().any(|s| s == "Not available"),
        "quote banner must not hide Engine link lost on Chart; strings={strings:?}"
    );
}

#[test]
fn chart_keeps_user_zoom_and_scroll_across_link_loss_and_recovery() {
    let mut state = state_with_link("current", true);
    let eur_path = sim_instrument("EURUSD");
    let mut eur_q = QuoteStore::new(&format!("{eur_path}/quotes"));
    for i in 0..60u64 {
        let px = format!("1.08{:03}", 100 + (i % 20) * 5);
        let ask = format!("1.08{:03}", 102 + (i % 20) * 5);
        eur_q.apply(WatchEvent::Message(json!({
            "type": "quote",
            "path": eur_path,
            "bid": px,
            "ask": ask,
            "ts_event": T0 + i * MINUTE
        })));
    }
    state
        .live_data
        .quotes
        .insert(eur_path.clone(), eur_q.view());
    state
        .live_data
        .bars
        .insert(eur_path.clone(), eur_q.bars(MINUTE));

    let chart_id = state
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "chart")
        .unwrap()
        .id
        .clone();

    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    let chart_rect = find_pane_rect(harness.state(), &chart_id);
    let center = chart_rect.center();

    // 1. Zoom in with mouse wheel over the chart.
    harness.hover_at(center);
    harness.event(Event::MouseWheel {
        unit: MouseWheelUnit::Line,
        delta: vec2(0.0, 5.0),
        modifiers: Modifiers::NONE,
        phase: egui::TouchPhase::Move,
        source: egui::MouseWheelSource::Wheel,
    });
    harness.run();

    // 2. Scroll back (drag plot to the right so older bars come into view).
    let start = Pos2::new(chart_rect.left() + 120.0, center.y);
    let end = Pos2::new(chart_rect.left() + 420.0, center.y);
    harness.hover_at(start);
    harness.event(Event::PointerButton {
        pos: start,
        button: PointerButton::Primary,
        pressed: true,
        modifiers: Modifiers::NONE,
    });
    harness.step();
    harness.hover_at(end);
    harness.step();
    harness.event(Event::PointerButton {
        pos: end,
        button: PointerButton::Primary,
        pressed: false,
        modifiers: Modifiers::NONE,
    });
    harness.run();

    assert!(
        harness.query_by_label("Scroll to the latest bar").is_some(),
        "chart should be scrolled away from the latest bar before link loss"
    );

    let zoom_before = harness.state().charts().visible_bars(&chart_id).unwrap();
    let bar_x_before = harness.state().charts().bar_x(&chart_id, 20).unwrap();

    // 3. Gateway link lost -> chart look changes (bars_old = true) and resends series.
    eur_q.apply(WatchEvent::Resyncing {
        cause: ClientError::ServerClosed,
        wait: Duration::from_secs(1),
    });
    harness
        .state_mut()
        .state_mut()
        .live_data
        .quotes
        .insert(eur_path.clone(), eur_q.view());
    harness.run();

    let zoom_lost = harness.state().charts().visible_bars(&chart_id).unwrap();
    let bar_x_lost = harness.state().charts().bar_x(&chart_id, 20).unwrap();
    assert!(
        (zoom_lost - zoom_before).abs() < 0.05,
        "zoom must stay on link loss: before={zoom_before} lost={zoom_lost}"
    );
    assert!(
        (bar_x_lost - bar_x_before).abs() < 1.0,
        "scroll must stay on link loss: before={bar_x_before} lost={bar_x_lost}"
    );

    // 4. Link comes back with a new bar -> look changes back (bars_old = false) and resends series.
    eur_q.apply(WatchEvent::Message(json!({
        "type": "quote",
        "path": eur_path,
        "bid": "1.08150",
        "ask": "1.08170",
        "ts_event": T0 + 60 * MINUTE
    })));
    harness
        .state_mut()
        .state_mut()
        .live_data
        .quotes
        .insert(eur_path.clone(), eur_q.view());
    harness
        .state_mut()
        .state_mut()
        .live_data
        .bars
        .insert(eur_path, eur_q.bars(MINUTE));
    harness.run();

    let zoom_recovered = harness.state().charts().visible_bars(&chart_id).unwrap();
    let bar_x_recovered = harness.state().charts().bar_x(&chart_id, 20).unwrap();
    assert!(
        (zoom_recovered - zoom_before).abs() < 0.05,
        "zoom must stay after recovery: before={zoom_before} recovered={zoom_recovered}"
    );
    assert!(
        (bar_x_recovered - bar_x_before).abs() < 1.0,
        "scroll must stay after recovery: before={bar_x_before} recovered={bar_x_recovered}"
    );
}

#[test]
fn chart_line_label_moves_clear_of_legend_when_they_meet() {
    let make_chart_state = || {
        let mut state = state_with_link("unknown", false);
        let to_close: Vec<String> = state
            .workspace
            .layout
            .views
            .iter()
            .filter(|v| v.kind != "chart")
            .map(|v| v.id.clone())
            .collect();
        for vid in to_close {
            state.dispatch(Action::CloseModule { view_id: vid }, Instant::now());
        }
        // Build bars spanning 1.08000 .. 1.09000 and put a position right near the top of the plot
        // (1.08980), where its label ("Long 2 · Unknown · Old data") would otherwise sit behind
        // the OHLC legend row.
        let eur_path = sim_instrument("EURUSD");
        let mut eur_q = QuoteStore::new(&format!("{eur_path}/quotes"));
        for (i, bid) in ["1.08000", "1.08500", "1.09000"].iter().enumerate() {
            eur_q.apply(WatchEvent::Message(json!({
                "type": "quote",
                "path": eur_path,
                "bid": bid,
                "ask": bid,
                "ts_event": T0 + (i as u64) * MINUTE
            })));
        }
        let mut store = AccountStore::new(SIM);
        store.apply_instruments(Ok(serde_json::from_value::<Instruments>(json!({
            "instruments": [{
                "path": eur_path,
                "symbol": "EURUSD",
                "kind": "cfd",
                "quote_currency": "USD",
                "price_precision": 5,
                "tick_size": "0.00001",
                "size_increment": "1"
            }]
        }))
        .unwrap()));
        store.apply(
            AccountStream::Positions,
            WatchEvent::Message(json!({
                "type": "snapshot",
                "positions": [{
                    "position_id": "P-TOP",
                    "path": SIM,
                    "symbol": "EURUSD",
                    "state": "unknown",
                    "unknown": true,
                    "side": "long",
                    "quantity": "2",
                    "avg_px_open": "1.08980",
                    "realized_pnl": "0.00",
                    "currency": "USD",
                    "owner": "tickbrew",
                    "ts_opened": T0,
                    "ts_event": T0
                }]
            })),
        );
        store.apply(
            AccountStream::Orders,
            WatchEvent::Message(json!({"type": "snapshot", "orders": []})),
        );
        store.apply(
            AccountStream::ExternalOrders,
            WatchEvent::Message(json!({"type": "snapshot", "external_orders": []})),
        );
        store.apply(
            AccountStream::Link,
            WatchEvent::Message(json!({
                "type": "link",
                "path": SIM,
                "state": "unknown",
                "connected": false,
                "ts_event": T0
            })),
        );

        let mut quotes = BTreeMap::new();
        let mut bars = BTreeMap::new();
        bars.insert(eur_path.clone(), eur_q.bars(MINUTE));
        quotes.insert(eur_path, eur_q.view());
        state.set_live_data(LiveData {
            account_path: Some(SIM.to_owned()),
            account_view: Some(store.view()),
            quotes,
            bars,
        });
        state
    };

    // Test both wide chart (label moves to the other side) and narrow chart (label moves below
    // the legend).
    for (label_case, size) in [
        ("wide chart", vec2(960.0, 500.0)),
        ("narrow chart", vec2(420.0, 500.0)),
    ] {
        let mut harness = build_harness_size(TickBrewApp::with_state(make_chart_state()), size);
        harness.run();
        let texts = collect_painted_texts(&harness);

        let legend_rects: Vec<egui::Rect> = texts
            .iter()
            .filter(|t| {
                t.text.starts_with("EURUSD · ")
                    || t.text.starts_with("O ")
                    || t.text.starts_with("Bars since ")
            })
            .map(|t| egui::Rect::from_min_size(t.pos, t.size))
            .collect();
        assert!(
            legend_rects.len() >= 2,
            "{label_case}: expected legend rows; texts={:?}",
            texts.iter().map(|t| &t.text).collect::<Vec<_>>()
        );

        let line_label = texts
            .iter()
            .find(|t| t.text.trim() == "Long 2 · Unknown · Old data")
            .unwrap_or_else(|| {
                panic!(
                    "{label_case}: expected painted line label 'Long 2 · Unknown · Old data'; texts={:?}",
                    texts.iter().map(|t| &t.text).collect::<Vec<_>>()
                )
            });
        let label_rect = egui::Rect::from_min_size(line_label.pos, line_label.size);

        for legend_rect in &legend_rects {
            assert!(
                !label_rect.intersects(*legend_rect),
                "{label_case}: chart line label {label_rect:?} must not fall under legend {legend_rect:?}"
            );
        }
    }
}
