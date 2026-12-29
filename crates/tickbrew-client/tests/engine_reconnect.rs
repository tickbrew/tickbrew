//! End-to-end client tests for engine reconnection, bar gaps during engine outages,
//! `engine:/` status & manual start, and simulated engine restart loss notices.

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use egui::{Event, Modifiers, MouseWheelUnit, accesskit, vec2};
use egui_kittest::{
    Harness,
    kittest::{NodeT, Queryable},
};
use serde_json::{Value, json};
use tempfile::TempDir;
use tickbrew_client::{
    app::TickBrewApp, config::CliConfig, layout::tree_to_arrangement, state::Action,
};
use tickbrew_client_core::StreamStatus;

const CTRADER: &str = "adapter:/cTrader/Fusion%20Markets/demo/49906084";
const CTRADER_HTTP: &str = "/v1/ns/adapter/cTrader/Fusion%20Markets/demo/49906084";
const SIM: &str = "adapter:/sim/TickBrew/sim/SIM-001";
const SIM_HTTP: &str = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001";
const SIM2: &str = "adapter:/sim/TickBrew/sim/SIM-002";
const SIM2_HTTP: &str = "/v1/ns/adapter/sim/TickBrew/sim/SIM-002";

const T0: u64 = 1_766_599_200_000_000_000;
const MINUTE: u64 = 60_000_000_000;
const BOUND: Duration = Duration::from_secs(10);

fn instrument(account: &str, symbol: &str) -> String {
    format!("{account}/instruments/cfd/{symbol}")
}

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
    frame.push(0x81);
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

/// Steps the UI through queued events and immediate repaints without failing
/// when live background sockets keep requesting repaints past `max_steps`.
fn step_ui(harness: &mut Harness<'_, TickBrewApp>) {
    let _ = harness.run_ok();
}

fn wait_for_tab_active(harness: &mut Harness<'_, TickBrewApp>, label: &str) {
    wait_until(harness, &format!("{label} tab active"), |h| {
        h.get_by_label(label).accesskit_node().toggled() == Some(accesskit::Toggled::True)
    });
}

fn find_pane_rect(app: &TickBrewApp, view_id: &str) -> egui::Rect {
    let tree = app.tree();
    let tile_id = tree
        .tiles
        .find_pane(&view_id.to_owned())
        .expect("pane should exist in tree");
    tree.tiles.rect(tile_id).expect("pane should have a rect")
}

#[allow(dead_code)]
fn accesskit_click(harness: &mut Harness<'_, TickBrewApp>, label: &str) {
    let (target_node, target_tree) = harness.get_by_label(label).accesskit_node().locate();
    harness.event(Event::AccessKitActionRequest(accesskit::ActionRequest {
        action: accesskit::Action::Click,
        target_tree,
        target_node,
        data: None,
    }));
}

fn sample_order(account: &str, id: &str, state: &str, unknown_reason: Option<&str>) -> Value {
    json!({
        "command_id": id,
        "path": account,
        "symbol": "EURUSD",
        "side": "buy",
        "order_type": "limit",
        "quantity": "10000",
        "price": "1.08400",
        "trigger_price": null,
        "state": state,
        "filled_quantity": "0",
        "fills": [],
        "reason": null,
        "unknown_reason": unknown_reason,
        "late": false,
        "reduce_only": false,
        "custody": "venue",
        "commands": [],
        "history": [{"state": "submitted", "ts_event": T0}]
    })
}

fn sample_external_order(
    account: &str,
    id: &str,
    state: &str,
    unknown_reason: Option<&str>,
) -> Value {
    let mut obj = json!({
        "path": account,
        "symbol": "EURUSD",
        "order_id": id,
        "venue_order_id": "V-EXT-1",
        "owner": "external",
        "side": "sell",
        "order_type": "limit",
        "quantity": "5000",
        "filled_qty": "0",
        "price": "1.08700",
        "trigger_price": null,
        "state": state,
        "reduce_only": false,
        "cancel": null,
        "ts_event": T0
    });
    if let Some(reason) = unknown_reason {
        obj["unknown_reason"] = json!(reason);
    }
    obj
}

fn sample_position(
    account: &str,
    id: &str,
    ts_opened: u64,
    state: &str,
    unknown_reason: Option<&str>,
) -> Value {
    let mut obj = json!({
        "position_id": id,
        "path": account,
        "symbol": "EURUSD",
        "state": state,
        "side": "long",
        "quantity": "25000",
        "avg_px_open": "1.08420",
        "realized_pnl": "0.00",
        "unrealized_pnl": "120.00",
        "currency": "USD",
        "owner": "tickbrew",
        "ts_opened": ts_opened,
        "ts_event": T0
    });
    if let Some(reason) = unknown_reason {
        obj["unknown_reason"] = json!(reason);
    }
    obj
}

#[derive(Clone)]
#[allow(dead_code)]
enum StartReply {
    Ok(Value),
    Refused(u16, String, String),
    DropAfterRead,
}

struct StubState {
    account: String,
    account_http: String,
    is_ctrader: bool,
    include_second_account: AtomicBool,
    initial_orders: Mutex<Vec<Value>>,
    initial_external_orders: Mutex<Vec<Value>>,
    initial_positions: Mutex<Vec<Value>>,
    initial_link: Mutex<Option<Value>>,
    initial_quotes: Mutex<Vec<Value>>,
    engine_snapshot: Mutex<Option<Value>>,
    start_reply: Mutex<StartReply>,
    start_gate: Mutex<Option<mpsc::Receiver<()>>>,
    engine_ws_gate: Mutex<Option<mpsc::Receiver<()>>>,
    engine_start_posts: AtomicUsize,
    engine_ws_opens: AtomicUsize,
    link_ws_opens: AtomicUsize,
    position_ws_opens: AtomicUsize,
    quote_ws_opens: AtomicUsize,
    whoami_calls: AtomicUsize,
    stop: AtomicBool,
    all_ws: Mutex<Vec<TcpStream>>,
    order_ws: Mutex<Vec<TcpStream>>,
    external_order_ws: Mutex<Vec<TcpStream>>,
    position_ws: Mutex<Vec<TcpStream>>,
    link_ws: Mutex<Vec<TcpStream>>,
    quote_ws: Mutex<Vec<TcpStream>>,
    engine_ws: Mutex<Vec<TcpStream>>,
}

struct ReconnectGateway {
    addr: SocketAddr,
    url: String,
    shared: Arc<StubState>,
}

impl ReconnectGateway {
    fn start(is_ctrader: bool, engine_snapshot: Option<Value>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        let (account, account_http) = if is_ctrader {
            (CTRADER.to_owned(), CTRADER_HTTP.to_owned())
        } else {
            (SIM.to_owned(), SIM_HTTP.to_owned())
        };
        let initial_link = if is_ctrader {
            Some(json!({
                "type": "link",
                "path": account,
                "state": "current",
                "connected": true,
                "ts_event": T0
            }))
        } else {
            None
        };
        let eur = instrument(&account, "EURUSD");
        let initial_quotes = (0..10_u64)
            .map(|m| {
                json!({
                    "type": "quote",
                    "path": eur,
                    "bid": format!("1.08{:03}", 500 + m * 5),
                    "ask": format!("1.08{:03}", 520 + m * 5),
                    "ts_event": T0 + m * MINUTE
                })
            })
            .collect();

        let shared = Arc::new(StubState {
            initial_orders: Mutex::new(vec![sample_order(&account, "O-1", "accepted", None)]),
            initial_external_orders: Mutex::new(vec![sample_external_order(
                &account, "EXT-1", "accepted", None,
            )]),
            initial_positions: Mutex::new(vec![sample_position(&account, "P-1", T0, "open", None)]),
            initial_link: Mutex::new(initial_link),
            initial_quotes: Mutex::new(initial_quotes),
            engine_snapshot: Mutex::new(engine_snapshot),
            start_reply: Mutex::new(StartReply::Ok(json!({
                "path": "engine:/",
                "state": "starting",
                "exits": [],
                "next_start_at": null,
                "can_start": true
            }))),
            start_gate: Mutex::new(None),
            engine_ws_gate: Mutex::new(None),
            engine_start_posts: AtomicUsize::new(0),
            engine_ws_opens: AtomicUsize::new(0),
            link_ws_opens: AtomicUsize::new(0),
            position_ws_opens: AtomicUsize::new(0),
            quote_ws_opens: AtomicUsize::new(0),
            whoami_calls: AtomicUsize::new(0),
            stop: AtomicBool::new(false),
            all_ws: Mutex::new(Vec::new()),
            order_ws: Mutex::new(Vec::new()),
            external_order_ws: Mutex::new(Vec::new()),
            position_ws: Mutex::new(Vec::new()),
            link_ws: Mutex::new(Vec::new()),
            quote_ws: Mutex::new(Vec::new()),
            engine_ws: Mutex::new(Vec::new()),
            account,
            account_http,
            is_ctrader,
            include_second_account: AtomicBool::new(false),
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

    #[allow(dead_code)]
    fn stop(&mut self) {
        self.shared.stop.store(true, Ordering::SeqCst);
        let deadline = Instant::now() + BOUND;
        while TcpStream::connect(self.addr).is_ok() {
            assert!(Instant::now() < deadline, "stub gateway did not stop");
            std::thread::sleep(Duration::from_millis(10));
        }
        for s in std::mem::take(&mut *self.shared.all_ws.lock().unwrap()) {
            let _ = s.shutdown(std::net::Shutdown::Both);
        }
        self.shared.order_ws.lock().unwrap().clear();
        self.shared.external_order_ws.lock().unwrap().clear();
        self.shared.position_ws.lock().unwrap().clear();
        self.shared.link_ws.lock().unwrap().clear();
        self.shared.quote_ws.lock().unwrap().clear();
        self.shared.engine_ws.lock().unwrap().clear();
    }

    fn push_to(list: &Mutex<Vec<TcpStream>>, msg: &Value) {
        let text = msg.to_string();
        let mut streams = list.lock().unwrap();
        streams.retain_mut(|s| write_ws_text_frame(s, &text).is_ok());
    }

    fn push_link(&self, msg: Value) {
        Self::push_to(&self.shared.link_ws, &msg);
    }

    fn push_order(&self, msg: Value) {
        Self::push_to(&self.shared.order_ws, &msg);
    }

    fn push_external_order(&self, msg: Value) {
        Self::push_to(&self.shared.external_order_ws, &msg);
    }

    fn push_position(&self, msg: Value) {
        Self::push_to(&self.shared.position_ws, &msg);
    }

    fn push_quote(&self, bid: &str, ask: &str, ts_event: u64) {
        let eur = instrument(&self.shared.account, "EURUSD");
        let msg = json!({
            "type": "quote",
            "path": eur,
            "bid": bid,
            "ask": ask,
            "ts_event": ts_event
        });
        Self::push_to(&self.shared.quote_ws, &msg);
    }

    #[allow(dead_code)]
    fn push_engine(&self, msg: Value) {
        *self.shared.engine_snapshot.lock().unwrap() = Some(msg.clone());
        Self::push_to(&self.shared.engine_ws, &msg);
    }

    fn set_include_second_account(&self, include: bool) {
        self.shared
            .include_second_account
            .store(include, Ordering::SeqCst);
    }

    fn set_start_reply(&self, reply: StartReply) {
        *self.shared.start_reply.lock().unwrap() = reply;
    }

    fn hold_next_start(&self) -> mpsc::Sender<()> {
        let (tx, rx) = mpsc::channel();
        *self.shared.start_gate.lock().unwrap() = Some(rx);
        tx
    }

    fn hold_next_engine_ws(&self) -> mpsc::Sender<()> {
        let (tx, rx) = mpsc::channel();
        *self.shared.engine_ws_gate.lock().unwrap() = Some(rx);
        tx
    }

    fn drop_engine_ws(&self) {
        for s in std::mem::take(&mut *self.shared.engine_ws.lock().unwrap()) {
            let _ = s.shutdown(std::net::Shutdown::Both);
        }
    }

    fn clear_engine_snapshot(&self) {
        *self.shared.engine_snapshot.lock().unwrap() = None;
    }

    fn link_ws_opens(&self) -> usize {
        self.shared.link_ws_opens.load(Ordering::SeqCst)
    }

    fn position_ws_opens(&self) -> usize {
        self.shared.position_ws_opens.load(Ordering::SeqCst)
    }

    fn set_initial_orders(&self, orders: Vec<Value>) {
        *self.shared.initial_orders.lock().unwrap() = orders;
    }

    fn set_initial_positions(&self, positions: Vec<Value>) {
        *self.shared.initial_positions.lock().unwrap() = positions;
    }

    fn engine_ws_opens(&self) -> usize {
        self.shared.engine_ws_opens.load(Ordering::SeqCst)
    }

    fn engine_start_posts(&self) -> usize {
        self.shared.engine_start_posts.load(Ordering::SeqCst)
    }

    fn quote_ws_opens(&self) -> usize {
        self.shared.quote_ws_opens.load(Ordering::SeqCst)
    }

    fn whoami_calls(&self) -> usize {
        self.shared.whoami_calls.load(Ordering::SeqCst)
    }

    fn has_link_ws(&self) -> bool {
        !self.shared.link_ws.lock().unwrap().is_empty()
    }

    fn has_quote_ws(&self) -> bool {
        !self.shared.quote_ws.lock().unwrap().is_empty()
    }
}

impl Drop for ReconnectGateway {
    fn drop(&mut self) {
        self.shared.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        for s in std::mem::take(&mut *self.shared.all_ws.lock().unwrap()) {
            let _ = s.shutdown(std::net::Shutdown::Both);
        }
    }
}

fn handle_conn(stream: TcpStream, shared: &StubState) {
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
        } else if let Some((k, v)) = line.split_once(':')
            && k.eq_ignore_ascii_case("sec-websocket-key")
        {
            ws_key = v.trim().to_owned();
        }
    }
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or("GET");
    let req_path = parts.next().unwrap_or("/");

    if upgrade {
        if req_path == "/v1/ns/engine" {
            let gate = shared.engine_ws_gate.lock().unwrap().take();
            if let Some(rx) = gate {
                let _ = rx.recv_timeout(BOUND);
            }
            let snap = shared.engine_snapshot.lock().unwrap().clone();
            if snap.is_none() {
                let mut stream = reader.into_inner();
                let body = json!({"error": {"code": "not_found", "message": "unknown scheme"}})
                    .to_string();
                let resp = format!(
                    "HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes());
                return;
            }
        }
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

        let mut initials: Vec<Value> = Vec::new();
        if req_path == "/v1/ns/engine" {
            shared.engine_ws_opens.fetch_add(1, Ordering::SeqCst);
            if let Some(snap) = shared.engine_snapshot.lock().unwrap().clone() {
                initials.push(snap);
            }
            if let Ok(c) = stream.try_clone() {
                shared.engine_ws.lock().unwrap().push(c);
            }
        } else if req_path.ends_with("/orders") {
            let orders = shared.initial_orders.lock().unwrap().clone();
            initials.push(json!({"type": "snapshot", "orders": orders}));
            if let Ok(c) = stream.try_clone() {
                shared.order_ws.lock().unwrap().push(c);
            }
        } else if req_path.ends_with("/external_orders") {
            let ext = shared.initial_external_orders.lock().unwrap().clone();
            initials.push(json!({"type": "snapshot", "external_orders": ext}));
            if let Ok(c) = stream.try_clone() {
                shared.external_order_ws.lock().unwrap().push(c);
            }
        } else if req_path.ends_with("/positions") {
            shared.position_ws_opens.fetch_add(1, Ordering::SeqCst);
            let pos = shared.initial_positions.lock().unwrap().clone();
            initials.push(json!({"type": "snapshot", "positions": pos}));
            if let Ok(c) = stream.try_clone() {
                shared.position_ws.lock().unwrap().push(c);
            }
        } else if req_path.ends_with("/balance") {
            initials.push(json!({
                "type": "balance",
                "path": shared.account,
                "currency": "USD",
                "balance": "100000.00",
                "ts_event": T0
            }));
        } else if req_path.ends_with("/link") {
            shared.link_ws_opens.fetch_add(1, Ordering::SeqCst);
            if let Some(link) = shared.initial_link.lock().unwrap().clone() {
                initials.push(link);
            }
            if let Ok(c) = stream.try_clone() {
                shared.link_ws.lock().unwrap().push(c);
            }
        } else if req_path.ends_with("/quotes") && req_path.contains("EURUSD") {
            shared.quote_ws_opens.fetch_add(1, Ordering::SeqCst);
            initials.extend(shared.initial_quotes.lock().unwrap().clone());
            if let Ok(c) = stream.try_clone() {
                shared.quote_ws.lock().unwrap().push(c);
            }
        }

        for msg in initials {
            if write_ws_text_frame(&mut stream, &msg.to_string()).is_err() {
                return;
            }
        }
        if let Ok(c) = stream.try_clone() {
            shared.all_ws.lock().unwrap().push(c);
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

    if method == "POST" && req_path == "/v1/ns/engine" {
        shared.engine_start_posts.fetch_add(1, Ordering::SeqCst);
        let gate = shared.start_gate.lock().unwrap().take();
        if let Some(rx) = gate {
            let _ = rx.recv_timeout(BOUND);
        }
        let reply = shared.start_reply.lock().unwrap().clone();
        match reply {
            StartReply::Ok(val) => {
                let body = val.to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes());
            }
            StartReply::Refused(status, code, msg) => {
                let body = json!({"error": {"code": code, "message": msg}}).to_string();
                let resp = format!(
                    "HTTP/1.1 {status} Error\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes());
            }
            StartReply::DropAfterRead => {
                // Close immediately without writing a reply.
            }
        }
        return;
    }

    let (status, body) = if req_path == "/v1/ns/users/me" {
        shared.whoami_calls.fetch_add(1, Ordering::SeqCst);
        (200, json!({"user": "alice"}).to_string())
    } else if req_path.starts_with("/v1/ns/search") {
        let mut results = vec![json!({
            "path": shared.account,
            "kind": "account",
            "title": if shared.is_ctrader { "49906084" } else { "SIM-001" },
            "adapter": if shared.is_ctrader { "cTrader" } else { "sim" },
            "broker": if shared.is_ctrader { "Fusion Markets" } else { "TickBrew" },
            "environment": if shared.is_ctrader { "demo" } else { "sim" }
        })];
        if shared.include_second_account.load(Ordering::SeqCst) {
            results.push(json!({
                "path": SIM2,
                "kind": "account",
                "title": "SIM-002",
                "adapter": "sim",
                "broker": "TickBrew",
                "environment": "sim"
            }));
        }
        (
            200,
            json!({"results": results, "truncated": false}).to_string(),
        )
    } else if req_path == shared.account_http {
        let mut obj = json!({
            "path": shared.account,
            "adapter": if shared.is_ctrader { "cTrader" } else { "sim" },
            "broker": if shared.is_ctrader { "Fusion Markets" } else { "TickBrew" },
            "environment": if shared.is_ctrader { "demo" } else { "sim" },
            "account": if shared.is_ctrader { "49906084" } else { "SIM-001" },
            "owner": "alice",
            "oms": "hedging",
            "currency": "USD"
        });
        if let Some(link) = shared.initial_link.lock().unwrap().clone() {
            obj["link"] = link;
        }
        (200, obj.to_string())
    } else if req_path == SIM2_HTTP {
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
    } else if req_path == format!("{}/instruments", shared.account_http) {
        (
            200,
            json!({
                "instruments": [
                    {
                        "path": instrument(&shared.account, "EURUSD"),
                        "symbol": "EURUSD",
                        "kind": "cfd",
                        "description": "Euro vs US Dollar",
                        "quote_currency": "USD",
                        "price_precision": 5,
                        "tick_size": "0.00001",
                        "size_increment": "1"
                    },
                    {
                        "path": instrument(&shared.account, "GBPUSD"),
                        "symbol": "GBPUSD",
                        "kind": "cfd",
                        "description": "British Pound vs US Dollar",
                        "quote_currency": "USD",
                        "price_precision": 5,
                        "tick_size": "0.00001",
                        "size_increment": "1"
                    }
                ]
            })
            .to_string(),
        )
    } else if req_path == format!("{SIM2_HTTP}/instruments") {
        (
            200,
            json!({
                "instruments": [{
                    "path": instrument(SIM2, "EURUSD"),
                    "symbol": "EURUSD",
                    "kind": "cfd",
                    "description": "Euro vs US Dollar",
                    "quote_currency": "USD",
                    "price_precision": 5,
                    "tick_size": "0.00001",
                    "size_increment": "1"
                }]
            })
            .to_string(),
        )
    } else {
        (
            404,
            json!({"error": {"code": "not_found", "message": "not found"}}).to_string(),
        )
    };
    let resp = format!(
        "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(resp.as_bytes());
}

fn start_live_harness(gw: &ReconnectGateway) -> (TempDir, Harness<'static, TickBrewApp>) {
    let dir = TempDir::new().unwrap();
    let app = TickBrewApp::new(CliConfig {
        server: gw.url.clone(),
        token: Some("tok-alice".to_owned()),
        workspace_path: Some(dir.path().join("ws.json")),
        help: false,
    });
    let mut harness = Harness::builder()
        .with_size(vec2(1440.0, 900.0))
        .build_ui_state(
            |ui, app| {
                app.render_ui(ui);
            },
            app,
        );
    let eur = instrument(&gw.shared.account, "EURUSD");
    wait_until(&mut harness, "connected and instruments loaded", |h| {
        h.state()
            .state()
            .active_account_view()
            .is_some_and(|v| v.instruments.status.is_current() && !v.positions.items.is_empty())
    });
    // Bind link group A to EURUSD so Chart + Watchlist show live quotes & bars.
    harness.state_mut().dispatch(Action::BindLinkGroup {
        group_id: "A".to_owned(),
        instrument: Some(eur.clone()),
    });
    wait_until(&mut harness, "bars and link/quote watches ready", |h| {
        gw.has_link_ws()
            && gw.has_quote_ws()
            && h.state()
                .state()
                .active_bars(&eur)
                .is_some_and(|b| b.bars.len() >= 10)
    });
    step_ui(&mut harness);
    (dir, harness)
}

fn verify_full_engine_link_recovery(is_ctrader: bool) {
    let gw = ReconnectGateway::start(is_ctrader, None);
    let (_dir, mut harness) = start_live_harness(&gw);
    let account = gw.shared.account.clone();
    let eur = instrument(&account, "EURUSD");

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

    // Zoom in so we prove zoom is preserved across engine link loss and automatic recovery.
    let zoom_initial = harness.state().charts().visible_bars(&chart_id).unwrap();
    let chart_rect = find_pane_rect(harness.state(), &chart_id);
    harness.hover_at(chart_rect.center());
    harness.event(Event::MouseWheel {
        unit: MouseWheelUnit::Line,
        delta: vec2(0.0, 4.0),
        modifiers: Modifiers::NONE,
        phase: egui::TouchPhase::Move,
        source: egui::MouseWheelSource::Wheel,
    });
    wait_until(&mut harness, "chart zoomed in", |h| {
        h.state()
            .charts()
            .visible_bars(&chart_id)
            .is_some_and(|v| v < zoom_initial)
    });

    let arrangement_before = tree_to_arrangement(harness.state().tree());
    let bindings_before = harness.state().state().workspace.live.bindings.clone();
    let zoom_before = harness.state().charts().visible_bars(&chart_id).unwrap();
    let bars_before = harness
        .state()
        .state()
        .active_bars(&eur)
        .unwrap()
        .bars
        .len();
    let whoami_before = gw.whoami_calls();

    // 1. Gateway reports engine link lost and marks order, position, and external order unknown.
    gw.push_link(json!({
        "type": "link",
        "path": account,
        "state": "unknown",
        "connected": false,
        "ts_event": T0 + 10 * MINUTE
    }));
    gw.push_order(json!({
        "type": "order_update",
        "order": sample_order(&account, "O-1", "unknown", Some("engine_link_lost"))
    }));
    gw.push_position(json!({
        "type": "position_update",
        "position": sample_position(&account, "P-1", T0, "unknown", Some("engine_link_lost"))
    }));
    gw.push_external_order(json!({
        "type": "external_order_update",
        "external_order": sample_external_order(&account, "EXT-1", "unknown", Some("engine_link_lost"))
    }));

    wait_until(&mut harness, "engine link lost marks visible", |h| {
        let s = collect_accessible_strings(h);
        s.iter().any(|t| t == "Gateway Engine link lost")
            && s.iter().any(|t| t == "Account link: Engine link lost")
            && s.iter().any(|t| t.contains("Engine link lost · alice @"))
            && s.iter()
                .filter(|t| t.as_str() == "Engine link lost - last known data")
                .count()
                >= 3
    });

    // 2. Gateway reconnects to engine and sends restored records + link back (state or nulls).
    gw.push_order(json!({
        "type": "order_update",
        "order": sample_order(&account, "O-1", "accepted", None)
    }));
    gw.push_position(json!({
        "type": "position_update",
        "position": sample_position(&account, "P-1", T0, "open", None)
    }));
    gw.push_external_order(json!({
        "type": "external_order_update",
        "external_order": sample_external_order(&account, "EXT-1", "accepted", None)
    }));
    if is_ctrader {
        gw.push_link(json!({
            "type": "link",
            "path": account,
            "state": "current",
            "connected": true,
            "ts_event": T0 + 11 * MINUTE
        }));
    } else {
        gw.push_link(json!({
            "type": "link",
            "path": account,
            "state": null,
            "connected": null,
            "ts_event": null
        }));
    }

    // Without ANY manual retry, marks disappear by themselves!
    wait_until(&mut harness, "all marks cleared automatically", |h| {
        let s = collect_accessible_strings(h);
        s.iter().any(|t| t == "Gateway Connected")
            && s.iter().any(|t| t.contains("Gateway connected · alice @"))
            && !s.iter().any(|t| t.contains("Engine link lost"))
    });

    let strings = collect_accessible_strings(&harness);
    if is_ctrader {
        assert!(
            strings.iter().any(|s| s == "Account link: current"),
            "cTrader badge must return to current; strings={strings:?}"
        );
    } else {
        assert!(
            !strings.iter().any(|s| s.starts_with("Account link:")),
            "simulated badge must disappear when link clears; strings={strings:?}"
        );
    }
    assert!(
        !strings.iter().any(|s| s.contains("stale")),
        "watchlist must not stay stale; strings={strings:?}"
    );
    assert!(
        !strings.iter().any(|s| s.contains("Old data")),
        "chart lines must not stay Old data; strings={strings:?}"
    );

    // Check Orders tab: both TickBrew order and external order are back to normal (no Unknown).
    harness.get_by_label("Orders").click();
    wait_for_tab_active(&mut harness, "Orders");
    let ord_strings = collect_accessible_strings(&harness);
    assert!(
        !ord_strings.iter().any(|s| s.contains("Engine link lost")),
        "Orders strip must clear; strings={ord_strings:?}"
    );
    assert!(
        !ord_strings.iter().any(|s| s.contains("Unknown")),
        "Orders and external orders must recover from Unknown; strings={ord_strings:?}"
    );

    // Check Account tab: strip gone and link state restored.
    harness.get_by_label("Account").click();
    wait_for_tab_active(&mut harness, "Account");
    let acc_strings = collect_accessible_strings(&harness);
    assert!(
        !acc_strings.iter().any(|s| s.contains("Engine link lost")),
        "Account strip must clear; strings={acc_strings:?}"
    );
    if is_ctrader {
        assert!(
            acc_strings.iter().any(|s| s == "Link state: current"),
            "Account must show Link state: current; strings={acc_strings:?}"
        );
    } else {
        assert!(
            acc_strings
                .iter()
                .any(|s| s == "Link state: No link reported"),
            "Simulated Account must show No link reported; strings={acc_strings:?}"
        );
    }

    // Arrangement, symbols, bars, zoom, and no manual reconnect.
    assert_eq!(
        tree_to_arrangement(harness.state().tree()),
        arrangement_before
    );
    assert_eq!(
        harness.state().state().workspace.live.bindings,
        bindings_before
    );
    assert_eq!(
        harness
            .state()
            .state()
            .active_bars(&eur)
            .unwrap()
            .bars
            .len(),
        bars_before
    );
    let zoom_after = harness.state().charts().visible_bars(&chart_id).unwrap();
    assert!(
        (zoom_after - zoom_before).abs() < 0.05,
        "zoom must stay identical: before={zoom_before} after={zoom_after}"
    );
    assert_eq!(
        gw.whoami_calls(),
        whoami_before,
        "must recover without any manual reconnect"
    );
}

#[test]
fn ctrader_engine_link_recovery_clears_all_marks_and_keeps_workspace_bars_and_zoom() {
    verify_full_engine_link_recovery(true);
}

#[test]
fn simulated_engine_link_recovery_with_null_link_clears_all_marks_and_keeps_workspace_bars_and_zoom()
 {
    verify_full_engine_link_recovery(false);
}

#[test]
fn engine_link_loss_marks_bar_gap_while_quote_watch_stays_open() {
    let gw = ReconnectGateway::start(false, None);
    let (_dir, mut harness) = start_live_harness(&gw);
    let eur = instrument(SIM, "EURUSD");

    assert_eq!(gw.quote_ws_opens(), 1);
    assert!(
        harness
            .state()
            .state()
            .active_quotes()
            .unwrap()
            .get(&eur)
            .is_some_and(|q| q.status == StreamStatus::Current)
    );

    // Engine link drops while the Gateway (and quote WS) stays open!
    gw.push_link(json!({
        "type": "link",
        "path": SIM,
        "state": "unknown",
        "connected": false,
        "ts_event": T0 + 10 * MINUTE
    }));
    wait_until(&mut harness, "engine link lost shown", |h| {
        h.state().state().is_engine_link_lost()
    });

    // Engine recovers (null link on simulated account), and quotes resume 10 minutes later.
    gw.push_link(json!({
        "type": "link",
        "path": SIM,
        "state": null,
        "connected": null,
        "ts_event": null
    }));
    wait_until(&mut harness, "engine link restored", |h| {
        !h.state().state().is_engine_link_lost()
    });

    gw.push_quote("1.08600", "1.08620", T0 + 20 * MINUTE);
    gw.push_quote("1.08610", "1.08630", T0 + 21 * MINUTE);
    wait_until(&mut harness, "post-recovery bars built", |h| {
        h.state()
            .state()
            .active_bars(&eur)
            .is_some_and(|b| b.bars.len() == 12)
    });

    // Quote watch never closed or reopened!
    assert_eq!(gw.quote_ws_opens(), 1);
    let bars = harness.state().state().active_bars(&eur).unwrap();
    let minutes_and_partial: Vec<(u64, bool)> = bars
        .bars
        .iter()
        .map(|b| ((b.start_ns - T0) / MINUTE, b.partial))
        .collect();
    // Initial 10 bars (0..=9), gap over 10..=19 (no candles invented, none joins 9 and 20),
    // bar 9 (before outage) and bar 20 (first after outage) are both partial, bar 21 is solid.
    assert_eq!(
        minutes_and_partial,
        vec![
            (0, true),
            (1, false),
            (2, false),
            (3, false),
            (4, false),
            (5, false),
            (6, false),
            (7, false),
            (8, false),
            (9, true),
            (20, true),
            (21, false),
        ]
    );
}

fn engine_json(
    state: &str,
    cause: Option<&str>,
    next_start_at: Option<u64>,
    can_start: bool,
) -> Value {
    let mut obj = json!({
        "path": "engine:/",
        "state": state,
        "exits": [],
        "next_start_at": next_start_at,
        "can_start": can_start
    });
    if let Some(c) = cause {
        obj["cause"] = json!(c);
    }
    obj
}

#[test]
fn engine_stopped_and_starting_replace_engine_link_lost_and_gateway_loss_wins() {
    let mut gw = ReconnectGateway::start(false, Some(engine_json("running", None, None, true)));
    gw.set_include_second_account(true);
    let (_dir, mut harness) = start_live_harness(&gw);

    // One `engine:/` watch per session: switching accounts does NOT open another watch.
    wait_until(&mut harness, "engine watch opened", |_| {
        gw.engine_ws_opens() == 1
    });
    harness
        .state_mut()
        .dispatch(Action::SelectAccount(SIM2.to_owned()));
    wait_until(&mut harness, "switched to SIM2", |h| {
        h.state()
            .state()
            .active_account_view()
            .is_some_and(|v| v.account == SIM2 && v.instruments.status.is_current())
    });
    harness
        .state_mut()
        .dispatch(Action::SelectAccount(SIM.to_owned()));
    wait_until(&mut harness, "switched back to SIM", |h| {
        h.state()
            .state()
            .active_account_view()
            .is_some_and(|v| v.account == SIM && v.instruments.status.is_current())
    });
    assert_eq!(
        gw.engine_ws_opens(),
        1,
        "engine:/ watch must stay one per connection, not per account"
    );

    // 1. Engine stopped + link unknown -> "Engine stopped" replaces "Engine link lost" everywhere.
    gw.push_link(json!({
        "type": "link",
        "path": SIM,
        "state": "unknown",
        "connected": false,
        "ts_event": T0 + 10 * MINUTE
    }));
    gw.push_engine(engine_json(
        "stopped",
        Some("engine exited 4 times within 10 minutes"),
        None,
        true,
    ));

    wait_until(&mut harness, "Engine stopped shown everywhere", |h| {
        let s = collect_accessible_strings(h);
        s.iter().any(|t| t == "Gateway Engine stopped")
            && s.iter().any(|t| t == "Account link: Engine stopped")
            && s.iter().any(|t| t.contains("Engine stopped · alice @"))
            && s.iter()
                .filter(|t| t.as_str() == "Engine stopped - last known data")
                .count()
                >= 3
    });
    let strings = collect_accessible_strings(&harness);
    assert!(
        !strings.iter().any(|s| s.contains("Engine link lost")),
        "Engine stopped must replace Engine link lost; strings={strings:?}"
    );
    // Switch bottom pane to Orders and Account.
    harness.get_by_label("Orders").click();
    wait_for_tab_active(&mut harness, "Orders");
    assert!(
        collect_accessible_strings(&harness)
            .iter()
            .any(|s| s == "Engine stopped - last known data")
    );
    harness.get_by_label("Account").click();
    wait_for_tab_active(&mut harness, "Account");
    let acc_strings = collect_accessible_strings(&harness);
    assert!(
        acc_strings
            .iter()
            .any(|s| s == "Link state: Engine stopped"),
        "Account must show Link state: Engine stopped; strings={acc_strings:?}"
    );

    // 2. Engine starting (or waiting for next_start_at) -> "Engine starting".
    gw.push_engine(engine_json("starting", None, Some(T0 + 15 * MINUTE), true));
    wait_until(&mut harness, "Engine starting shown everywhere", |h| {
        let s = collect_accessible_strings(h);
        s.iter().any(|t| t == "Gateway Engine starting")
            && s.iter().any(|t| t == "Account link: Engine starting")
            && s.iter().any(|t| t.contains("Engine starting · alice @"))
            && s.iter()
                .filter(|t| t.as_str() == "Engine starting - last known data")
                .count()
                >= 3
    });

    // 3. `external` changes nothing: falls back to "Engine link lost".
    gw.push_engine(engine_json("external", None, None, false));
    wait_until(
        &mut harness,
        "external falls back to Engine link lost",
        |h| {
            let s = collect_accessible_strings(h);
            s.iter().any(|t| t == "Gateway Engine link lost")
                && s.iter().any(|t| t.contains("Engine link lost · alice @"))
                && !s.iter().any(|t| t.contains("Engine stopped"))
                && !s.iter().any(|t| t.contains("Engine starting"))
        },
    );

    // 4. Gateway loss goes first, even when engine was `stopped`.
    gw.push_engine(engine_json(
        "stopped",
        Some("engine exited 4 times within 10 minutes"),
        None,
        true,
    ));
    wait_until(&mut harness, "Engine stopped before gateway drop", |h| {
        collect_accessible_strings(h)
            .iter()
            .any(|t| t == "Gateway Engine stopped")
    });
    gw.stop();
    wait_until(&mut harness, "Gateway loss overrides Engine stopped", |h| {
        let s = collect_accessible_strings(h);
        s.iter().any(|t| t == "Gateway Link lost")
            && s.iter()
                .any(|t| t.contains("Gateway link lost · reconnecting to"))
            && !s.iter().any(|t| t == "Start engine")
    });
}

#[test]
fn start_engine_button_action_pending_refused_unknown_and_non_admin() {
    let gw = ReconnectGateway::start(
        false,
        Some(engine_json(
            "stopped",
            Some("engine exited 4 times within 10 minutes"),
            None,
            true,
        )),
    );
    let (_dir, mut harness) = start_live_harness(&gw);
    gw.push_link(json!({
        "type": "link",
        "path": SIM,
        "state": "unknown",
        "connected": false,
        "ts_event": T0 + 10 * MINUTE
    }));

    wait_until(&mut harness, "Start engine button visible", |h| {
        h.query_by_label("Start engine").is_some()
    });

    // 1. Hold POST -> clicking "Start engine" disables the button and prevents duplicate sends.
    let gate = gw.hold_next_start();
    accesskit_click(&mut harness, "Start engine");
    wait_until(
        &mut harness,
        "start POST received and button disabled",
        |h| {
            gw.engine_start_posts() == 1
                && h.query_by_label("Start engine")
                    .is_some_and(|n| n.accesskit_node().is_disabled())
        },
    );
    // A second Action::StartEngine while pending must NOT send a second POST.
    harness.state_mut().dispatch(Action::StartEngine);
    step_ui(&mut harness);
    assert_eq!(gw.engine_start_posts(), 1);

    // Release POST with 200 -> push starting state -> button goes away.
    let _ = gate.send(());
    gw.push_engine(engine_json("starting", None, None, true));
    wait_until(&mut harness, "Engine starting after Start engine", |h| {
        h.query_by_label("Start engine").is_none()
            && collect_accessible_strings(h)
                .iter()
                .any(|t| t == "Gateway Engine starting")
    });

    // 2. Refusal shows its message and is never repeated.
    gw.set_start_reply(StartReply::Refused(
        409,
        "conflict".to_owned(),
        "another engine listens on the socket".to_owned(),
    ));
    gw.push_engine(engine_json(
        "stopped",
        Some("foreign engine on socket"),
        None,
        true,
    ));
    wait_until(&mut harness, "Start engine button back", |h| {
        h.query_by_label("Start engine")
            .is_some_and(|n| !n.accesskit_node().is_disabled())
    });
    harness.state_mut().dispatch(Action::StartEngine);
    wait_until(&mut harness, "refusal message shown", |h| {
        collect_accessible_strings(h)
            .iter()
            .any(|t| t.contains("another engine listens on the socket"))
    });
    assert_eq!(gw.engine_start_posts(), 2);

    // 3. Unknown result (dropped reply) says so and is never repeated.
    gw.set_start_reply(StartReply::DropAfterRead);
    harness.state_mut().dispatch(Action::StartEngine);
    wait_until(&mut harness, "unknown outcome shown", |h| {
        collect_accessible_strings(h)
            .iter()
            .any(|t| t.to_ascii_lowercase().contains("unknown"))
    });
    step_ui(&mut harness);
    assert_eq!(gw.engine_start_posts(), 3);

    // 4. Without `can_start`: no button, tooltip says an administrator can start it.
    gw.push_engine(engine_json(
        "stopped",
        Some("engine exited 4 times within 10 minutes"),
        None,
        false,
    ));
    wait_until(
        &mut harness,
        "Start engine button hidden for non-admin",
        |h| {
            h.query_by_label("Start engine").is_none()
                && collect_accessible_strings(h)
                    .iter()
                    .any(|t| t == "Gateway Engine stopped")
        },
    );
    harness.get_by_label("Gateway Engine stopped").hover();
    wait_until(&mut harness, "Gateway Engine stopped tooltip drawn", |h| {
        h.query_all_by_role(egui::Role::Label).any(|n| {
            let ak = n.accesskit_node();
            ak.value()
                .or_else(|| ak.label())
                .is_some_and(|t| t.contains("engine exited 4 times within 10 minutes"))
        })
    });
    let drawn_tooltip_strings = collect_accessible_strings(&harness);
    let gateway_tooltip = harness
        .get_by_label("Gateway Engine stopped")
        .accesskit_node()
        .description()
        .unwrap_or_default();
    assert!(
        gateway_tooltip.contains("engine exited 4 times within 10 minutes")
            && drawn_tooltip_strings
                .iter()
                .any(|t| t.contains("engine exited 4 times within 10 minutes")),
        "drawn tooltip must contain cause; gateway_tooltip={gateway_tooltip:?} strings={drawn_tooltip_strings:?}"
    );
    assert!(
        gateway_tooltip
            .to_ascii_lowercase()
            .contains("administrator")
            && drawn_tooltip_strings
                .iter()
                .any(|t| t.to_ascii_lowercase().contains("administrator")),
        "drawn tooltip must say an administrator can start it; gateway_tooltip={gateway_tooltip:?} strings={drawn_tooltip_strings:?}"
    );
}

#[test]
fn simulated_engine_restart_lost_records_grouped_once_dismissible_and_not_repeated() {
    let mut gw = ReconnectGateway::start(false, Some(engine_json("running", None, None, false)));
    gw.set_initial_positions(vec![
        sample_position(SIM, "P-1", T0, "open", None),
        sample_position(SIM, "P-2", T0 + MINUTE, "open", None),
    ]);
    gw.set_initial_orders(vec![
        sample_order(SIM, "O-1", "accepted", None),
        sample_order(SIM, "O-2", "accepted", None),
    ]);
    let (_dir, mut harness) = start_live_harness(&gw);

    // Engine link lost -> records leave one by one with `engine_restarted`, plus an external order
    // and a plain `unknown` order that must NOT be counted.
    gw.push_link(json!({
        "type": "link",
        "path": SIM,
        "state": "unknown",
        "connected": false,
        "ts_event": T0 + 10 * MINUTE
    }));
    wait_until(&mut harness, "engine link lost", |h| {
        h.state().state().is_engine_link_lost()
    });

    gw.push_position(json!({
        "type": "position_update",
        "position": sample_position(SIM, "P-1", T0, "unknown", Some("engine_restarted"))
    }));
    gw.push_position(json!({
        "type": "position_update",
        "position": sample_position(SIM, "P-2", T0 + MINUTE, "unknown", Some("engine_restarted"))
    }));
    gw.push_position(json!({"type": "snapshot", "positions": []}));

    gw.push_order(json!({
        "type": "order_update",
        "order": sample_order(SIM, "O-1", "unknown", Some("engine_restarted"))
    }));
    gw.push_order(json!({
        "type": "order_update",
        "order": sample_order(SIM, "O-2", "unknown", Some("engine_link_lost"))
    }));
    gw.push_order(json!({
        "type": "snapshot",
        "orders": [sample_order(SIM, "O-2", "unknown", Some("engine_link_lost"))]
    }));

    gw.push_external_order(json!({
        "type": "external_order_update",
        "external_order": sample_external_order(SIM, "EXT-1", "unknown", Some("engine_restarted"))
    }));
    gw.push_external_order(json!({"type": "snapshot", "external_orders": []}));

    // Wait until snapshots arrived while link is STILL unknown: notice must NOT split or fire early.
    wait_until(&mut harness, "positions snapshot cleared", |h| {
        h.state()
            .state()
            .active_account_view()
            .is_some_and(|v| v.positions.items.is_empty() && v.orders.items.len() == 1)
    });
    assert!(
        !collect_accessible_strings(&harness)
            .iter()
            .any(|s| s.contains("The simulated engine restarted")),
        "notice must stay grouped until engine link loss ends"
    );

    // End of the loss on simulated account: one single grouped line appears!
    gw.push_link(json!({
        "type": "link",
        "path": SIM,
        "state": null,
        "connected": null,
        "ts_event": null
    }));
    const EXPECTED: &str = "The simulated engine restarted: 2 positions and 1 order are gone";
    wait_until(&mut harness, "grouped restart notice shown", |h| {
        collect_accessible_strings(h).iter().any(|s| s == EXPECTED)
    });
    let count = harness.query_all_by_label(EXPECTED).count();
    assert_eq!(count, 1, "must show exactly one line, not one per record");
    let unique_restart_lines: std::collections::BTreeSet<String> =
        collect_accessible_strings(&harness)
            .into_iter()
            .filter(|s| s.contains("The simulated engine restarted"))
            .collect();
    assert_eq!(
        unique_restart_lines.into_iter().collect::<Vec<_>>(),
        vec![EXPECTED.to_owned()]
    );

    // Dismiss it.
    accesskit_click(&mut harness, "Dismiss");
    wait_until(&mut harness, "restart notice dismissed", |h| {
        !collect_accessible_strings(h)
            .iter()
            .any(|s| s.contains("The simulated engine restarted"))
    });
    assert!(
        !collect_accessible_strings(&harness)
            .iter()
            .any(|s| s.contains("The simulated engine restarted")),
        "notice must disappear after Dismiss"
    );

    // Reconnecting to the Gateway must NOT tell it again.
    gw.set_initial_positions(vec![]);
    gw.set_initial_orders(vec![sample_order(
        SIM,
        "O-2",
        "unknown",
        Some("engine_link_lost"),
    )]);
    gw.stop();
    wait_until(&mut harness, "gateway link lost after stop", |h| {
        h.state().state().is_gateway_link_lost()
    });
    gw.listen();
    wait_until(&mut harness, "gateway reconnected", |h| {
        !h.state().state().is_gateway_link_lost()
            && h.state()
                .state()
                .active_account_view()
                .is_some_and(|v| v.orders.status.is_current())
    });
    assert!(
        !collect_accessible_strings(&harness)
            .iter()
            .any(|s| s.contains("The simulated engine restarted")),
        "reconnecting to the Gateway must not show the restart notice again"
    );
}

#[test]
fn restart_loss_text_singular_plural_and_zero_omission() {
    use tickbrew_client::rules::engine_restart_loss_text;

    assert_eq!(engine_restart_loss_text(0, 0), None);
    assert_eq!(
        engine_restart_loss_text(1, 0).as_deref(),
        Some("The simulated engine restarted: 1 position is gone")
    );
    assert_eq!(
        engine_restart_loss_text(2, 0).as_deref(),
        Some("The simulated engine restarted: 2 positions are gone")
    );
    assert_eq!(
        engine_restart_loss_text(0, 1).as_deref(),
        Some("The simulated engine restarted: 1 order is gone")
    );
    assert_eq!(
        engine_restart_loss_text(0, 2).as_deref(),
        Some("The simulated engine restarted: 2 orders are gone")
    );
    assert_eq!(
        engine_restart_loss_text(1, 1).as_deref(),
        Some("The simulated engine restarted: 1 position and 1 order are gone")
    );
    assert_eq!(
        engine_restart_loss_text(2, 1).as_deref(),
        Some("The simulated engine restarted: 2 positions and 1 order are gone")
    );
}

#[test]
fn gateway_without_engine_resource_404_means_not_known_and_shows_nothing() {
    // engine_snapshot = None -> StubGateway answers 404 on `/v1/ns/engine`.
    let gw = ReconnectGateway::start(false, None);
    let (_dir, mut harness) = start_live_harness(&gw);

    wait_until(&mut harness, "engine:/ 404 recorded as NotAvailable", |h| {
        h.state()
            .state()
            .engine_view
            .as_ref()
            .is_some_and(|v| v.is_not_found() && v.current().is_none())
    });

    // While healthy, 404 shows nothing about engine:/ (normal Gateway connected).
    let strings = collect_accessible_strings(&harness);
    assert!(strings.iter().any(|s| s == "Gateway Connected"));
    assert!(!strings.iter().any(|s| s.contains("Engine stopped")));
    assert!(!strings.iter().any(|s| s.contains("Engine starting")));
    assert!(!strings.iter().any(|s| s == "Start engine"));

    // When engine link drops, falls back to "Engine link lost" as before.
    gw.push_link(json!({
        "type": "link",
        "path": SIM,
        "state": "unknown",
        "connected": false,
        "ts_event": T0 + 10 * MINUTE
    }));
    wait_until(
        &mut harness,
        "Engine link lost shown with 404 engine:/",
        |h| {
            let s = collect_accessible_strings(h);
            s.iter().any(|t| t == "Gateway Engine link lost")
                && s.iter().any(|t| t.contains("Engine link lost · alice @"))
        },
    );
    let strings = collect_accessible_strings(&harness);
    assert!(!strings.iter().any(|s| s.contains("Engine stopped")));
    assert!(!strings.iter().any(|s| s.contains("Engine starting")));
}

#[test]
fn dismissed_restart_loss_does_not_hide_later_restart_after_account_switch() {
    let gw = ReconnectGateway::start(false, Some(engine_json("running", None, None, false)));
    gw.set_include_second_account(true);
    gw.set_initial_positions(vec![
        sample_position(SIM, "P-1", T0, "open", None),
        sample_position(SIM, "P-2", T0 + MINUTE, "open", None),
    ]);
    gw.set_initial_orders(vec![sample_order(SIM, "O-1", "accepted", None)]);
    let (_dir, mut harness) = start_live_harness(&gw);

    // 1. First restart on SIM loses 2 positions and 1 order -> shown and dismissed.
    gw.push_link(json!({
        "type": "link",
        "path": SIM,
        "state": "unknown",
        "connected": false,
        "ts_event": T0 + 10 * MINUTE
    }));
    wait_until(&mut harness, "first engine link lost", |h| {
        h.state().state().is_engine_link_lost()
    });
    gw.push_position(json!({
        "type": "position_update",
        "position": sample_position(SIM, "P-1", T0, "unknown", Some("engine_restarted"))
    }));
    gw.push_position(json!({
        "type": "position_update",
        "position": sample_position(SIM, "P-2", T0 + MINUTE, "unknown", Some("engine_restarted"))
    }));
    gw.push_order(json!({
        "type": "order_update",
        "order": sample_order(SIM, "O-1", "unknown", Some("engine_restarted"))
    }));
    gw.push_link(json!({
        "type": "link",
        "path": SIM,
        "state": null,
        "connected": null,
        "ts_event": null
    }));
    const FIRST: &str = "The simulated engine restarted: 2 positions and 1 order are gone";
    wait_until(&mut harness, "first restart notice shown", |h| {
        collect_accessible_strings(h).iter().any(|s| s == FIRST)
    });
    accesskit_click(&mut harness, "Dismiss");
    wait_until(&mut harness, "first restart notice dismissed", |h| {
        !collect_accessible_strings(h)
            .iter()
            .any(|s| s.contains("The simulated engine restarted"))
    });
    assert!(
        !collect_accessible_strings(&harness)
            .iter()
            .any(|s| s.contains("The simulated engine restarted")),
        "first notice must disappear after Dismiss"
    );

    // 2. Switch to SIM-002 and back to SIM-001 (recreating AccountStore for SIM-001).
    let link_opens_before = gw.link_ws_opens();
    let pos_opens_before = gw.position_ws_opens();
    harness
        .state_mut()
        .dispatch(Action::SelectAccount(SIM2.to_owned()));
    wait_until(&mut harness, "switched to SIM2", |h| {
        h.state()
            .state()
            .active_account_view()
            .is_some_and(|v| v.account == SIM2 && v.instruments.status.is_current())
            && gw.link_ws_opens() > link_opens_before
    });
    let link_opens_sim2 = gw.link_ws_opens();
    let pos_opens_sim2 = gw.position_ws_opens();
    harness
        .state_mut()
        .dispatch(Action::SelectAccount(SIM.to_owned()));
    wait_until(&mut harness, "switched back to SIM", |h| {
        h.state()
            .state()
            .active_account_view()
            .is_some_and(|v| v.account == SIM && v.instruments.status.is_current())
            && gw.link_ws_opens() > link_opens_sim2
            && gw.position_ws_opens() > pos_opens_sim2
            && gw.position_ws_opens() > pos_opens_before
    });

    // 3. A later restart on SIM loses fewer records (1 position, 0 orders): MUST be shown!
    gw.push_link(json!({
        "type": "link",
        "path": SIM,
        "state": "unknown",
        "connected": false,
        "ts_event": T0 + 20 * MINUTE
    }));
    wait_until(&mut harness, "second engine link lost", |h| {
        h.state().state().is_engine_link_lost()
    });
    gw.push_position(json!({
        "type": "position_update",
        "position": sample_position(SIM, "P-3", T0 + 20 * MINUTE, "unknown", Some("engine_restarted"))
    }));
    gw.push_link(json!({
        "type": "link",
        "path": SIM,
        "state": null,
        "connected": null,
        "ts_event": null
    }));
    const SECOND: &str = "The simulated engine restarted: 1 position is gone";
    wait_until(&mut harness, "second restart notice shown", |h| {
        collect_accessible_strings(h).iter().any(|s| s == SECOND)
    });
}

#[test]
fn start_engine_refused_and_unknown_survive_engine_watch_reconnect_and_clear_on_state_change_or_404()
 {
    let gw = ReconnectGateway::start(
        false,
        Some(engine_json(
            "stopped",
            Some("engine exited 4 times within 10 minutes"),
            None,
            true,
        )),
    );
    let (_dir, mut harness) = start_live_harness(&gw);

    wait_until(&mut harness, "Start engine button visible", |h| {
        h.query_by_label("Start engine").is_some()
    });

    // 1. Refused survives an `engine:/` watch reconnect while engine stays `stopped`.
    gw.set_start_reply(StartReply::Refused(
        409,
        "conflict".to_owned(),
        "another engine listens on the socket".to_owned(),
    ));
    harness.state_mut().dispatch(Action::StartEngine);
    wait_until(&mut harness, "refusal shown", |h| {
        collect_accessible_strings(h)
            .iter()
            .any(|t| t.contains("another engine listens on the socket"))
    });

    let opens_before = gw.engine_ws_opens();
    let gate = gw.hold_next_engine_ws();
    gw.drop_engine_ws();
    wait_until(&mut harness, "engine:/ watch enters LinkLost", |h| {
        h.state()
            .state()
            .engine_view
            .as_ref()
            .is_some_and(|v| matches!(v.status, StreamStatus::LinkLost { .. }))
    });
    let _ = gate.send(());
    wait_until(&mut harness, "engine:/ reconnected as stopped", |h| {
        gw.engine_ws_opens() > opens_before
            && h.state()
                .state()
                .engine_view
                .as_ref()
                .and_then(|v| v.current())
                .is_some_and(|e| e.state == tickbrew_client_core::EngineState::Stopped)
    });
    step_ui(&mut harness);
    let strings = collect_accessible_strings(&harness);
    assert!(
        strings
            .iter()
            .any(|t| t.contains("another engine listens on the socket")),
        "refusal message must survive engine:/ watch reconnect; strings={strings:?}"
    );

    // 2. Unknown outcome also survives an `engine:/` watch reconnect while engine stays `stopped`.
    gw.set_start_reply(StartReply::DropAfterRead);
    harness.state_mut().dispatch(Action::StartEngine);
    wait_until(&mut harness, "unknown outcome shown", |h| {
        collect_accessible_strings(h)
            .iter()
            .any(|t| t.contains("Start outcome unknown"))
    });

    let opens_before = gw.engine_ws_opens();
    let gate = gw.hold_next_engine_ws();
    gw.drop_engine_ws();
    wait_until(
        &mut harness,
        "engine:/ watch enters LinkLost (unknown)",
        |h| {
            h.state()
                .state()
                .engine_view
                .as_ref()
                .is_some_and(|v| matches!(v.status, StreamStatus::LinkLost { .. }))
        },
    );
    let _ = gate.send(());
    wait_until(
        &mut harness,
        "engine:/ reconnected as stopped (unknown)",
        |h| {
            gw.engine_ws_opens() > opens_before
                && h.state()
                    .state()
                    .engine_view
                    .as_ref()
                    .and_then(|v| v.current())
                    .is_some_and(|e| e.state == tickbrew_client_core::EngineState::Stopped)
        },
    );
    step_ui(&mut harness);
    let strings = collect_accessible_strings(&harness);
    assert!(
        strings.iter().any(|t| t.contains("Start outcome unknown")),
        "unknown outcome must survive engine:/ watch reconnect; strings={strings:?}"
    );

    // 3. Clears once `engine:/` is known to be in another state (e.g. `starting`).
    gw.push_engine(engine_json("starting", None, None, true));
    wait_until(&mut harness, "engine starting clears unknown", |h| {
        h.state().state().engine_start == tickbrew_client::state::EngineStartState::Idle
    });

    // 4. Clears once `engine:/` is known not to exist (404).
    gw.push_engine(engine_json("stopped", Some("stopped again"), None, true));
    wait_until(&mut harness, "engine stopped again", |h| {
        h.query_by_label("Start engine").is_some()
    });
    gw.set_start_reply(StartReply::Refused(
        403,
        "forbidden".to_owned(),
        "not an administrator".to_owned(),
    ));
    harness.state_mut().dispatch(Action::StartEngine);
    wait_until(&mut harness, "403 refusal shown", |h| {
        collect_accessible_strings(h)
            .iter()
            .any(|t| t.contains("not an administrator"))
    });
    gw.clear_engine_snapshot();
    gw.drop_engine_ws();
    wait_until(&mut harness, "404 engine:/ clears refusal", |h| {
        h.state()
            .state()
            .engine_view
            .as_ref()
            .is_some_and(|v| v.is_not_found())
            && h.state().state().engine_start == tickbrew_client::state::EngineStartState::Idle
    });
}

#[test]
fn sync_engine_view_clears_start_error_only_on_non_stopped_or_absent_resource() {
    use tickbrew_client::state::{AppState, EngineStartState};
    use tickbrew_client_core::{
        ApiError, ClientError, ENGINE_PATH, EngineState, EngineStatus, EngineView,
        StartEngineOutcome,
    };

    let make_view = |status: StreamStatus, state: Option<EngineState>| EngineView {
        path: ENGINE_PATH.to_owned(),
        status,
        engine: state.map(|s| {
            Arc::new(EngineStatus {
                path: ENGINE_PATH.to_owned(),
                state: s,
                cause: None,
                exits: Vec::new(),
                next_start_at: None,
                can_start: true,
            })
        }),
    };

    let mut state = AppState::new(CliConfig::default());
    state.apply_engine_start_outcome(StartEngineOutcome::Refused {
        code: "conflict".to_owned(),
        message: "foreign engine".to_owned(),
    });

    // Reconnecting, loading, none, or still stopped: keep Refused.
    state.sync_engine_view(Some(make_view(
        StreamStatus::LinkLost {
            cause: ClientError::ServerClosed,
        },
        Some(EngineState::Stopped),
    )));
    assert!(matches!(
        state.engine_start,
        EngineStartState::Refused { .. }
    ));
    state.sync_engine_view(Some(make_view(StreamStatus::Loading, None)));
    assert!(matches!(
        state.engine_start,
        EngineStartState::Refused { .. }
    ));
    state.sync_engine_view(None);
    assert!(matches!(
        state.engine_start,
        EngineStartState::Refused { .. }
    ));
    state.sync_engine_view(Some(make_view(
        StreamStatus::Current,
        Some(EngineState::Stopped),
    )));
    assert!(matches!(
        state.engine_start,
        EngineStartState::Refused { .. }
    ));

    // Known non-stopped states clear it (`Running`, `Starting`, `External`).
    for non_stopped in [
        EngineState::Running,
        EngineState::Starting,
        EngineState::External,
    ] {
        state.apply_engine_start_outcome(StartEngineOutcome::Unknown {
            cause: "connection dropped".to_owned(),
        });
        state.sync_engine_view(Some(make_view(StreamStatus::Current, Some(non_stopped))));
        assert_eq!(state.engine_start, EngineStartState::Idle);
    }

    // Known absent resource (`404` NotFound and `4404` Removed) clears it.
    for absent in [
        StreamStatus::NotAvailable {
            cause: ClientError::NotFound(ApiError {
                code: "not_found".to_owned(),
                message: "unknown scheme".to_owned(),
            }),
        },
        StreamStatus::Removed,
    ] {
        state.apply_engine_start_outcome(StartEngineOutcome::Refused {
            code: "forbidden".to_owned(),
            message: "not admin".to_owned(),
        });
        state.sync_engine_view(Some(make_view(absent, None)));
        assert_eq!(state.engine_start, EngineStartState::Idle);
    }
}

#[test]
fn engine_stopped_alone_marks_bar_gap_when_account_link_says_nothing() {
    let gw = ReconnectGateway::start(false, Some(engine_json("running", None, None, true)));
    let (_dir, mut harness) = start_live_harness(&gw);
    let eur = instrument(SIM, "EURUSD");

    assert_eq!(gw.quote_ws_opens(), 1);
    assert!(!harness.state().state().is_engine_link_lost());

    // Only `engine:/` reports `stopped`; `<account>/link` says nothing at all.
    gw.push_engine(engine_json(
        "stopped",
        Some("engine exited 4 times within 10 minutes"),
        None,
        true,
    ));
    wait_until(
        &mut harness,
        "engine stopped shown without link frame",
        |h| h.state().state().is_engine_down() && !h.state().state().is_engine_link_lost(),
    );

    // Engine returns to `running` without any `<account>/link` message, and quotes resume later.
    gw.push_engine(engine_json("running", None, None, true));
    wait_until(&mut harness, "engine running again", |h| {
        !h.state().state().is_engine_down() && !h.state().state().is_engine_link_lost()
    });

    gw.push_quote("1.08600", "1.08620", T0 + 20 * MINUTE);
    gw.push_quote("1.08610", "1.08630", T0 + 21 * MINUTE);
    wait_until(&mut harness, "post-recovery bars built", |h| {
        h.state()
            .state()
            .active_bars(&eur)
            .is_some_and(|b| b.bars.len() == 12)
    });

    assert_eq!(gw.quote_ws_opens(), 1);
    let bars = harness.state().state().active_bars(&eur).unwrap();
    let minutes_and_partial: Vec<(u64, bool)> = bars
        .bars
        .iter()
        .map(|b| ((b.start_ns - T0) / MINUTE, b.partial))
        .collect();
    assert_eq!(
        minutes_and_partial,
        vec![
            (0, true),
            (1, false),
            (2, false),
            (3, false),
            (4, false),
            (5, false),
            (6, false),
            (7, false),
            (8, false),
            (9, true),
            (20, true),
            (21, false),
        ]
    );
}
