//! Tests for Task K8a: manual reconnect preserving session, engine link loss, watchlist/table
//! widths, "Add module" splitting panes along the longer side, and accessible popup closing.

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

use egui::{Shape, accesskit, vec2};
use egui_kittest::{
    Harness,
    kittest::{NodeT, Queryable},
};
use serde_json::{Value, json};
use tempfile::TempDir;
use tickbrew_client::{
    app::TickBrewApp,
    config::{CliConfig, DEFAULT_SERVER},
    layout::tree_to_arrangement,
    state::{AccountOption, Action, AppState, ConnectionState, LiveData},
};
use tickbrew_client_core::{
    AccountStore, AccountStream, ArrangementNode, QuoteStore, SplitAxis, StreamStatus, WatchEvent,
    types::Instruments,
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
    balance: Mutex<String>,
    whoami_calls: AtomicUsize,
    whoami_gate: Mutex<Option<mpsc::Receiver<()>>>,
    clx_posts: AtomicUsize,
    clx_gate: Mutex<Option<mpsc::Receiver<()>>>,
    stop: AtomicBool,
    ws_streams: Mutex<Vec<TcpStream>>,
}

struct StubGateway {
    addr: SocketAddr,
    url: String,
    shared: Arc<StubShared>,
}

impl StubGateway {
    fn start(balance: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let shared = Arc::new(StubShared {
            balance: Mutex::new(balance.to_owned()),
            whoami_calls: AtomicUsize::new(0),
            whoami_gate: Mutex::new(None),
            clx_posts: AtomicUsize::new(0),
            clx_gate: Mutex::new(None),
            stop: AtomicBool::new(false),
            ws_streams: Mutex::new(Vec::new()),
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
    }

    fn set_balance(&self, val: &str) {
        *self.shared.balance.lock().unwrap() = val.to_owned();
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
            let bal = shared.balance.lock().unwrap().clone();
            Some(json!({
                "type": "balance",
                "path": SIM,
                "currency": "USD",
                "balance": bal,
                "ts_event": T0
            }))
        } else if req_path.ends_with("/quotes") {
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
    let (status, body) =
        if method == "POST" && req_path == "/v1/ns/adapter/sim/TickBrew/sim/SIM-001" {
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
            (200, json!({"user": "alice"}).to_string())
        } else if req_path.starts_with("/v1/ns/search") {
            (
                200,
                json!({
                    "results": [{
                        "path": SIM,
                        "kind": "account",
                        "title": "SIM-001",
                        "broker": "TickBrew",
                        "environment": "sim"
                    }],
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
            (
                200,
                json!({
                    "settings": {
                        "warnings_confirm": {"value": "off"},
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
fn k8a_1_same_server_same_token_retry_and_connect_keep_session_rows_and_autoreconnect() {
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
}

#[test]
fn k8a_1_different_token_or_server_clears_immediately_and_second_attempt_cancels_first() {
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
fn k8a_2_engine_link_lost_shows_words_strip_old_data_and_status_bar() {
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
fn k8a_2_chart_shows_degraded_venue_link_banners() {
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
fn k8a_3_watchlist_never_cuts_prices_and_degrades_in_order() {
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
fn k8a_3_positions_and_orders_numeric_columns_elide_with_tooltip_when_narrow() {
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
                "quantity": "100000000",
                "price": huge_price,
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
    state.live_data.account_view = Some(store.view());

    let mut harness = build_harness_size(TickBrewApp::with_state(state), vec2(520.0, 600.0));
    harness.run();

    // Positions: huge_price does not fit in its column -> must be ellipsized (never painted cut)
    // and hovering it must show a tooltip with the whole number.
    let pos_texts = collect_painted_texts(&harness);
    assert!(
        !pos_texts
            .iter()
            .any(|t| { t.text == huge_price && (t.pos.x + t.size.x > t.clip_rect.right() + 0.5) }),
        "Positions must never paint a number clipped past its column rect"
    );
    let elided = pos_texts
        .iter()
        .find(|t| t.text.starts_with("123") && t.text.ends_with('…'))
        .unwrap_or_else(|| {
            panic!(
                "Positions must elide overflowing number with ellipsis; texts={:?}",
                pos_texts.iter().map(|t| &t.text).collect::<Vec<_>>()
            )
        });
    assert!(
        elided.pos.x >= elided.clip_rect.left() - 0.5
            && elided.pos.x + elided.size.x <= elided.clip_rect.right() + 0.5,
        "elided Positions number itself must fit inside its clip rect"
    );
    harness.hover_at(elided.clip_rect.center());
    harness.run();
    assert!(
        has_accessible(&harness, huge_price),
        "hovering elided Positions number must show tooltip with full number {huge_price}"
    );

    // Orders: same rule.
    harness.get_by_label("Orders").click();
    harness.run();
    let ord_texts = collect_painted_texts(&harness);
    assert!(
        !ord_texts
            .iter()
            .any(|t| { t.text == huge_price && (t.pos.x + t.size.x > t.clip_rect.right() + 0.5) }),
        "Orders must never paint a number clipped past its column rect"
    );
    let ord_elided = ord_texts
        .iter()
        .find(|t| t.text.starts_with("123") && t.text.ends_with('…'))
        .unwrap_or_else(|| {
            panic!(
                "Orders must elide overflowing number with ellipsis; texts={:?}",
                ord_texts.iter().map(|t| &t.text).collect::<Vec<_>>()
            )
        });
    harness.hover_at(ord_elided.clip_rect.center());
    harness.run();
    assert!(
        has_accessible(&harness, huge_price),
        "hovering elided Orders number must show tooltip with full number {huge_price}"
    );
}

// ---------------------------------------------------------------------------
// Item 4 tests
// ---------------------------------------------------------------------------

#[test]
fn k8a_4_add_module_splits_along_longer_side_handles_none_empty_and_persists() {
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
fn k8a_5_accessible_action_closes_account_list_and_add_module_menu() {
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
