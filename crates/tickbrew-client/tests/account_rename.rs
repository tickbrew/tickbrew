//! End-to-end tests of an account rename (`4410`) against a loopback fake Gateway serving HTTP and
//! RFC 6455 WebSockets. Nothing here leaves 127.0.0.1.

use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use egui::{Vec2, vec2};
use egui_kittest::{
    Harness,
    kittest::{NodeT, Queryable},
};
use serde_json::{Value, json};
use tempfile::TempDir;
use tickbrew_client::{app::TickBrewApp, config::CliConfig};
use tickbrew_client_core::{View, Workspace, WorkspaceFile, WorkspaceLoad, WorkspaceOp};

const OLD: &str = "adapter:/sim/TickBrew/sim/SIM-001";
const NEW: &str = "adapter:/sim/TickBrew/sim/SIM-009";
const OTHER: &str = "adapter:/sim/TickBrew/sim/SIM-002";
const OLD_SYN: &str = "adapter:/sim/TickBrew/sim/SIM-001/instruments/cfd/SYN";
const NEW_SYN: &str = "adapter:/sim/TickBrew/sim/SIM-009/instruments/cfd/SYN";
const OLD_BTC: &str = "adapter:/sim/TickBrew/sim/SIM-001/instruments/cfd/BTC";
const NEW_BTC: &str = "adapter:/sim/TickBrew/sim/SIM-009/instruments/cfd/BTC";
const BOUND: Duration = Duration::from_secs(10);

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
                0..=19 => ((b & c) | ((!b) & d), 0x5A827999),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDC),
                _ => (b ^ c ^ d, 0xCA62C1D6),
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
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = chunk.get(1).copied().unwrap_or(0) as u32;
        let b2 = chunk.get(2).copied().unwrap_or(0) as u32;
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn write_ws_frame(stream: &mut TcpStream, opcode: u8, payload: &[u8]) -> std::io::Result<()> {
    let mut header = Vec::with_capacity(10);
    header.push(0x80 | opcode);
    if payload.len() < 126 {
        header.push(payload.len() as u8);
    } else if payload.len() <= u16::MAX as usize {
        header.push(126);
        header.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    } else {
        header.push(127);
        header.extend_from_slice(&(payload.len() as u64).to_be_bytes());
    }
    stream.write_all(&header)?;
    stream.write_all(payload)?;
    stream.flush()
}

fn write_ws_text(stream: &mut TcpStream, text: &str) -> std::io::Result<()> {
    write_ws_frame(stream, 0x1, text.as_bytes())
}

fn write_ws_close(stream: &mut TcpStream, code: u16, reason: &str) -> std::io::Result<()> {
    let mut payload = Vec::with_capacity(2 + reason.len());
    payload.extend_from_slice(&code.to_be_bytes());
    payload.extend_from_slice(reason.as_bytes());
    write_ws_frame(stream, 0x8, &payload)
}

#[derive(Default)]
struct Signal {
    state: Mutex<bool>,
    cv: Condvar,
}

impl Signal {
    fn set(&self) {
        let mut guard = self.state.lock().unwrap();
        *guard = true;
        self.cv.notify_all();
    }

    fn is_set(&self) -> bool {
        *self.state.lock().unwrap()
    }

    fn wait_timeout(&self, dur: Duration) -> bool {
        let guard = self.state.lock().unwrap();
        if *guard {
            return true;
        }
        let (guard, _) = self.cv.wait_timeout(guard, dur).unwrap();
        *guard
    }
}

struct RenameGatewayState {
    stopped: AtomicBool,
    renamed: Signal,
    /// When set, `NEW` snapshots wait until this signal fires (used to verify rows stay on screen
    /// even before the new snapshots arrive).
    hold_new_snapshots: AtomicBool,
    release_new_snapshots: Signal,
    /// If true, `OLD/.../SYN/quotes` gets a 4410 rename (follows); `OLD/.../BTC/quotes` stays open
    /// without 4410 (so the client must end it).
    rename_syn_quote: AtomicBool,
    ws_opens: Mutex<Vec<String>>,
    active_ws: Mutex<BTreeMap<String, usize>>,
    posts: Mutex<Vec<(String, Value)>>,
    held_post: Mutex<Option<mpsc::Receiver<()>>>,
    settings_confirm: Mutex<String>,
}

struct RenameGateway {
    addr: SocketAddr,
    url: String,
    state: Arc<RenameGatewayState>,
}

impl RenameGateway {
    fn start(confirm: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let url = format!("http://{addr}");
        let state = Arc::new(RenameGatewayState {
            stopped: AtomicBool::new(false),
            renamed: Signal::default(),
            hold_new_snapshots: AtomicBool::new(false),
            release_new_snapshots: Signal::default(),
            rename_syn_quote: AtomicBool::new(true),
            ws_opens: Mutex::default(),
            active_ws: Mutex::default(),
            posts: Mutex::default(),
            held_post: Mutex::default(),
            settings_confirm: Mutex::new(confirm.to_owned()),
        });
        let shared = Arc::clone(&state);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                if shared.stopped.load(Ordering::SeqCst) {
                    break;
                }
                let Ok(stream) = stream else { break };
                let st = Arc::clone(&shared);
                std::thread::spawn(move || serve_conn(stream, &st));
            }
        });
        Self { addr, url, state }
    }

    fn trigger_rename(&self) {
        self.state.renamed.set();
    }

    fn hold_new_snapshots(&self) {
        self.state.hold_new_snapshots.store(true, Ordering::SeqCst);
    }

    fn release_new_snapshots(&self) {
        self.state.release_new_snapshots.set();
    }

    fn hold_next_post(&self) -> mpsc::Sender<()> {
        let (tx, rx) = mpsc::channel();
        *self.state.held_post.lock().unwrap() = Some(rx);
        tx
    }

    fn ws_open_count(&self, path: &str) -> usize {
        self.state
            .ws_opens
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p.as_str() == path)
            .count()
    }

    fn active_ws_count(&self, prefix: &str) -> usize {
        self.state
            .active_ws
            .lock()
            .unwrap()
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(_, &v)| v)
            .sum()
    }

    fn active_ws_exact(&self, path: &str) -> usize {
        self.state
            .active_ws
            .lock()
            .unwrap()
            .get(path)
            .copied()
            .unwrap_or(0)
    }

    fn posts(&self) -> Vec<(String, Value)> {
        self.state.posts.lock().unwrap().clone()
    }
}

impl Drop for RenameGateway {
    fn drop(&mut self) {
        self.state.stopped.store(true, Ordering::SeqCst);
        self.state.renamed.set();
        self.state.release_new_snapshots.set();
        let _ = TcpStream::connect(self.addr);
    }
}

struct ActiveWsGuard {
    state: Arc<RenameGatewayState>,
    path: String,
}

impl Drop for ActiveWsGuard {
    fn drop(&mut self) {
        let mut map = self.state.active_ws.lock().unwrap();
        if let Some(count) = map.get_mut(&self.path) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                map.remove(&self.path);
            }
        }
    }
}

fn serve_conn(stream: TcpStream, state: &Arc<RenameGatewayState>) {
    let mut reader = BufReader::new(stream);
    let mut first = String::new();
    if reader.read_line(&mut first).unwrap_or(0) == 0 {
        return;
    }
    let mut content_length = 0usize;
    let mut ws_key: Option<String> = None;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
            break;
        }
        if let Some((name, val)) = line.split_once(':') {
            let lower = name.trim().to_ascii_lowercase();
            let val = val.trim();
            if lower == "content-length" {
                content_length = val.parse().unwrap_or(0);
            } else if lower == "sec-websocket-key" {
                ws_key = Some(val.to_owned());
            }
        }
    }
    let mut body = vec![0u8; content_length];
    if content_length > 0 && reader.read_exact(&mut body).is_err() {
        return;
    }

    let mut parts = first.split(' ');
    let method = parts.next().unwrap_or("");
    let raw_target = parts.next().unwrap_or("");
    let path = raw_target.strip_prefix("/v1/ns/").unwrap_or(raw_target);

    if let Some(key) = ws_key {
        let mut stream = reader.into_inner();
        let accept = base64_encode(&sha1(
            format!("{key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11").as_bytes(),
        ));
        let handshake = format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Protocol: tickbrew.v1\r\n\r\n"
        );
        if stream.write_all(handshake.as_bytes()).is_err() {
            return;
        }
        serve_ws(stream, path.to_owned(), state);
        return;
    }

    let not_found = json!({"error": {"code": "not_found", "message": "not found"}}).to_string();
    let (status, reply) = if method == "POST" {
        let req: Value = serde_json::from_slice(&body).unwrap();
        let id = req["command_id"].as_str().unwrap_or("").to_owned();
        let account = path.replacen("adapter/", "adapter:/", 1);
        state.posts.lock().unwrap().push((account.clone(), req));
        let held = state.held_post.lock().unwrap().take();
        if let Some(rx) = held
            && rx.recv_timeout(BOUND * 2).is_err()
        {
            return;
        }
        (
            200,
            json!({
                "command_id": id,
                "accounts": [account],
                "complete": true,
                "results": []
            })
            .to_string(),
        )
    } else if path == "users/me" {
        (200, json!({"user": "alice"}).to_string())
    } else if path.starts_with("search?") {
        let account = |p: &str, title: &str| {
            json!({"path": p, "kind": "account", "title": title, "adapter": "sim",
                   "broker": "TickBrew", "environment": "sim"})
        };
        (
            200,
            json!({"results": [account(OLD, "SIM-001"), account(OTHER, "SIM-002")]}).to_string(),
        )
    } else if path == "adapter/sim/TickBrew/sim/SIM-001/instruments" {
        (
            200,
            json!({"instruments": [
                {"path": OLD_SYN, "symbol": "SYN", "kind": "cfd", "description": "Synthetic",
                 "quote_currency": "USD", "price_precision": 2, "tick_size": "0.25",
                 "size_increment": "1", "lot_size": "1", "attributes": {}},
                {"path": OLD_BTC, "symbol": "BTC", "kind": "cfd", "description": "Bitcoin",
                 "quote_currency": "USD", "price_precision": 2, "tick_size": "0.50",
                 "size_increment": "1", "lot_size": "1", "attributes": {}}
            ]})
            .to_string(),
        )
    } else if path == "adapter/sim/TickBrew/sim/SIM-009/instruments" {
        (
            200,
            json!({"instruments": [
                {"path": NEW_SYN, "symbol": "SYN", "kind": "cfd", "description": "Synthetic",
                 "quote_currency": "USD", "price_precision": 2, "tick_size": "0.25",
                 "size_increment": "1", "lot_size": "1", "attributes": {}},
                {"path": NEW_BTC, "symbol": "BTC", "kind": "cfd", "description": "Bitcoin",
                 "quote_currency": "USD", "price_precision": 2, "tick_size": "0.50",
                 "size_increment": "1", "lot_size": "1", "attributes": {}}
            ]})
            .to_string(),
        )
    } else if path.ends_with("/settings") {
        let confirm = state.settings_confirm.lock().unwrap().clone();
        (
            200,
            json!({"settings": {"warnings_confirm": {"value": confirm}, "authority": {"value": "full"}}})
                .to_string(),
        )
    } else {
        (404, not_found)
    };

    let _ = write!(
        reader.get_mut(),
        "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
        reply.len()
    );
}

fn initial_ws_message(path: &str) -> Option<Value> {
    if path == "adapter/sim/TickBrew/sim/SIM-001/orders"
        || path == "adapter/sim/TickBrew/sim/SIM-009/orders"
    {
        let acc = if path.contains("SIM-009") { NEW } else { OLD };
        return Some(json!({"type": "snapshot", "orders": [{
            "command_id": "ord-rename-1",
            "path": acc,
            "symbol": "SYN",
            "side": "buy",
            "order_type": "limit",
            "quantity": "10",
            "price": "99.75",
            "state": "accepted",
            "filled_quantity": "0",
            "fills": [],
            "commands": [],
            "history": [{"state": "accepted", "ts_event": 1765000000000000000u64}]
        }]}));
    }
    if path.ends_with("/external_orders") {
        return Some(json!({"type": "snapshot", "external_orders": []}));
    }
    if path == "adapter/sim/TickBrew/sim/SIM-001/positions"
        || path == "adapter/sim/TickBrew/sim/SIM-009/positions"
    {
        let acc = if path.contains("SIM-009") { NEW } else { OLD };
        return Some(json!({"type": "snapshot", "positions": [{
            "position_id": "pos-rename-1",
            "path": acc,
            "symbol": "SYN",
            "state": "open",
            "side": "long",
            "quantity": "3",
            "avg_px_open": "100.00",
            "realized_pnl": "0.00",
            "unrealized_pnl": "12.50",
            "currency": "USD",
            "ts_opened": 1765000000000000000u64,
            "ts_event": 1765000000000000000u64
        }]}));
    }
    if path.ends_with("/balance") {
        let acc = if path.contains("SIM-009") { NEW } else { OLD };
        return Some(json!({
            "type": "balance",
            "path": acc,
            "currency": "USD",
            "balance": "1234.50",
            "ts_event": 1765000000000000000u64
        }));
    }
    if path == "adapter/sim/TickBrew/sim/SIM-001/instruments/cfd/SYN/quotes" {
        return Some(json!({
            "type": "quote",
            "path": OLD_SYN,
            "bid": "100.00",
            "ask": "100.25",
            "ts_event": 1765000000000000000u64
        }));
    }
    if path == "adapter/sim/TickBrew/sim/SIM-009/instruments/cfd/SYN/quotes" {
        return Some(json!({
            "type": "quote",
            "path": NEW_SYN,
            "bid": "101.00",
            "ask": "101.25",
            "ts_event": 1765000060000000000u64
        }));
    }
    if path == "adapter/sim/TickBrew/sim/SIM-001/instruments/cfd/BTC/quotes" {
        return Some(json!({
            "type": "quote",
            "path": OLD_BTC,
            "bid": "50000.00",
            "ask": "50001.00",
            "ts_event": 1765000000000000000u64
        }));
    }
    if path == "adapter/sim/TickBrew/sim/SIM-009/instruments/cfd/BTC/quotes" {
        return Some(json!({
            "type": "quote",
            "path": NEW_BTC,
            "bid": "50100.00",
            "ask": "50101.00",
            "ts_event": 1765000060000000000u64
        }));
    }
    None
}

fn serve_ws(mut stream: TcpStream, path: String, state: &Arc<RenameGatewayState>) {
    state.ws_opens.lock().unwrap().push(path.clone());
    *state
        .active_ws
        .lock()
        .unwrap()
        .entry(path.clone())
        .or_insert(0) += 1;
    let _guard = ActiveWsGuard {
        state: Arc::clone(state),
        path: path.clone(),
    };

    if path.starts_with("adapter/sim/TickBrew/sim/SIM-009/")
        && state.hold_new_snapshots.load(Ordering::SeqCst)
    {
        while !state.release_new_snapshots.is_set() && !state.stopped.load(Ordering::SeqCst) {
            state
                .release_new_snapshots
                .wait_timeout(Duration::from_millis(20));
        }
    }

    if let Some(msg) = initial_ws_message(&path)
        && write_ws_text(&mut stream, &msg.to_string()).is_err()
    {
        return;
    }

    let is_old_account_stream =
        path.starts_with("adapter/sim/TickBrew/sim/SIM-001/") && !path.contains("/instruments/");
    let is_old_syn_quote = path == "adapter/sim/TickBrew/sim/SIM-001/instruments/cfd/SYN/quotes"
        && state.rename_syn_quote.load(Ordering::SeqCst);

    let _ = stream.set_read_timeout(Some(Duration::from_millis(20)));
    let mut buf = [0u8; 256];
    loop {
        if state.stopped.load(Ordering::SeqCst) {
            return;
        }
        if (is_old_account_stream || is_old_syn_quote) && state.renamed.is_set() {
            let _ = write_ws_text(
                &mut stream,
                &json!({"type": "closed", "reason": "renamed", "path": NEW}).to_string(),
            );
            let _ = write_ws_close(&mut stream, 4410, "renamed");
            return;
        }
        match stream.read(&mut buf) {
            Ok(0) => return,
            Ok(_) => {}
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(_) => return,
        }
    }
}

type Window = Harness<'static, TickBrewApp>;

fn build_window(gateway: &RenameGateway, ws_path: std::path::PathBuf, size: Vec2) -> Window {
    let app = TickBrewApp::new(CliConfig {
        server: gateway.url.clone(),
        token: Some("dev-alice".to_owned()),
        workspace_path: Some(ws_path),
        help: false,
    });
    Harness::builder()
        .with_size(size)
        .with_step_dt(0.1)
        .build_ui_state(|ui, app| app.render_ui(ui), app)
}

fn strings(window: &Window) -> Vec<String> {
    fn visit(node: egui_kittest::Node<'_>, out: &mut Vec<String>) {
        let n = node.accesskit_node();
        out.extend(n.label());
        out.extend(n.value());
        out.extend(n.description());
        for child in node.children() {
            visit(child, out);
        }
    }
    let mut out = Vec::new();
    visit(window.root(), &mut out);
    out
}

fn shows(window: &Window, text: &str) -> bool {
    strings(window).iter().any(|s| s.contains(text))
}

fn enabled(window: &Window, label: &str) -> bool {
    window
        .query_by_label(label)
        .is_some_and(|node| !node.accesskit_node().is_disabled())
}

fn wait(window: &mut Window, what: &str, mut until: impl FnMut(&Window) -> bool) {
    let deadline = Instant::now() + BOUND;
    loop {
        window.step();
        if until(window) {
            window.step();
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {what}: {:?}",
            strings(window)
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn settle(window: &mut Window) {
    for _ in 0..20 {
        window.step();
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn renamed_account_keeps_rows_follows_bindings_saves_does_not_restart_feed_and_dedups_quote_feeds()
{
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");

    // Workspace with group A bound to OLD_SYN, an unlinked chart bound to OLD_BTC, and a watchlist
    // showing both SYN and BTC.
    let mut ws = Workspace::first("alice", "main");
    let unlinked_chart_id = ws.new_view_id();
    let watchlist_id = ws
        .layout
        .views
        .iter()
        .find(|v| v.kind == "watchlist")
        .unwrap()
        .id
        .clone();
    ws.apply(&[
        WorkspaceOp::Bind {
            group: Some("A".to_owned()),
            view: None,
            instrument: Some(OLD_SYN.to_owned()),
        },
        WorkspaceOp::AddView {
            view: View {
                id: unlinked_chart_id.clone(),
                kind: "chart".to_owned(),
                link_group: None,
                settings: None,
                extra: BTreeMap::new(),
            },
            window: "w-main".to_owned(),
            path: vec![0, 0],
        },
        WorkspaceOp::Bind {
            group: None,
            view: Some(unlinked_chart_id.clone()),
            instrument: Some(OLD_BTC.to_owned()),
        },
        WorkspaceOp::SetView {
            id: watchlist_id,
            settings: Some(json!({"symbols": ["cfd/SYN", "cfd/BTC"]})),
            link_group: None,
        },
    ])
    .unwrap();
    let mut wf = WorkspaceFile::load(&ws_path).unwrap().0;
    wf.save(&ws).unwrap();

    let gateway = RenameGateway::start("on");
    gateway.hold_new_snapshots();
    let mut window = build_window(&gateway, ws_path.clone(), vec2(1440.0, 900.0));

    // Wait for initial data and both quote feeds on OLD.
    wait(&mut window, "initial SIM-001 position and quotes", |w| {
        shows(w, "Position SYN Long qty 3")
            && shows(w, "SYN bid 100.00")
            && shows(w, "BTC bid 50000.00")
            && enabled(w, "Panic close SIM-001")
    });
    assert_eq!(
        gateway.ws_open_count("adapter/sim/TickBrew/sim/SIM-001/orders"),
        1
    );

    // Trigger 4410 rename while NEW snapshots are still held: client must follow immediately and
    // keep the old rows on screen (never going blank).
    gateway.trigger_rename();
    wait(&mut window, "client to follow rename to SIM-009", |w| {
        w.state().state().selected_account.as_deref() == Some(NEW)
    });

    // Rows must stay visible during the rename transition!
    assert!(
        shows(&window, "Position SYN Long qty 3"),
        "positions row went blank on rename: {:?}",
        strings(&window)
    );
    assert_eq!(
        window.state().state().live_data.account_path.as_deref(),
        Some(NEW)
    );
    assert!(
        window
            .state()
            .state()
            .accounts
            .iter()
            .any(|a| a.path == NEW && a.title == "SIM-009")
    );
    assert!(
        !window
            .state()
            .state()
            .accounts
            .iter()
            .any(|a| a.path == OLD)
    );
    assert!(
        window
            .state()
            .state()
            .accounts
            .iter()
            .any(|a| a.path == OTHER)
    );
    assert_eq!(
        window
            .state()
            .state()
            .workspace
            .live
            .bindings
            .get("A")
            .map(String::as_str),
        Some(NEW_SYN)
    );
    assert_eq!(
        window
            .state()
            .state()
            .workspace
            .live
            .views
            .get(&unlinked_chart_id)
            .and_then(|v| v.instrument.as_deref()),
        Some(NEW_BTC)
    );

    // Save works as any other binding change and persists the new bindings to disk.
    window.state_mut().state_mut().save_on_exit();
    let (_, loaded) = WorkspaceFile::load(&ws_path).unwrap();
    let WorkspaceLoad::Loaded(saved_ws) = loaded else {
        panic!("expected saved workspace on disk");
    };
    assert_eq!(
        saved_ws.live.bindings.get("A").map(String::as_str),
        Some(NEW_SYN)
    );
    assert_eq!(
        saved_ws
            .live
            .views
            .get(&unlinked_chart_id)
            .and_then(|v| v.instrument.as_deref()),
        Some(NEW_BTC)
    );

    // Now let NEW snapshots and NEW quotes flow.
    gateway.release_new_snapshots();
    wait(&mut window, "new quotes on SIM-009 for SYN and BTC", |w| {
        shows(w, "SYN bid 101.00") && shows(w, "BTC bid 50100.00")
    });
    settle(&mut window);

    // Account feed was NOT restarted: orders opened once on OLD and once on NEW (via follow).
    assert_eq!(
        gateway.ws_open_count("adapter/sim/TickBrew/sim/SIM-001/orders"),
        1,
        "account feed must not reconnect to OLD"
    );
    assert_eq!(
        gateway.ws_open_count("adapter/sim/TickBrew/sim/SIM-009/orders"),
        1,
        "running account feed must not be restarted on NEW"
    );

    // Quote feeds of the old name ended or followed, never both: zero active OLD quote sockets,
    // and exactly one active socket per instrument on NEW.
    assert_eq!(
        gateway.active_ws_count("adapter/sim/TickBrew/sim/SIM-001/instruments/"),
        0,
        "no OLD quote feed may remain active after rename"
    );
    assert_eq!(
        gateway.active_ws_exact("adapter/sim/TickBrew/sim/SIM-009/instruments/cfd/SYN/quotes"),
        1,
        "SYN quote feed must have exactly one active socket on NEW"
    );
    assert_eq!(
        gateway.active_ws_exact("adapter/sim/TickBrew/sim/SIM-009/instruments/cfd/BTC/quotes"),
        1,
        "BTC quote feed must have exactly one active socket on NEW"
    );
}

#[test]
fn panic_close_after_rename_goes_to_new_name() {
    let dir = TempDir::new().unwrap();
    let gateway = RenameGateway::start("on");
    let mut window = build_window(&gateway, dir.path().join("main.json"), vec2(1440.0, 900.0));

    wait(&mut window, "SIM-001 button", |w| {
        enabled(w, "Panic close SIM-001")
    });
    gateway.trigger_rename();
    wait(&mut window, "SIM-009 button", |w| {
        enabled(w, "Panic close SIM-009")
    });

    window.get_by_label("Panic close SIM-009").click();
    wait(&mut window, "confirmation for SIM-009", |w| {
        w.query_by_label("Close everything").is_some() && shows(w, "Panic close SIM-009?")
    });
    window.get_by_label("Close everything").click();
    wait(&mut window, "Done for SIM-009", |w| {
        w.query_by_label("Panic close of SIM-009: Done").is_some()
    });

    let posts = gateway.posts();
    assert_eq!(posts.len(), 1);
    assert_eq!(posts[0].0, NEW);
}

#[test]
fn panic_close_running_during_rename_finishes_without_abort_or_resend() {
    let dir = TempDir::new().unwrap();
    let gateway = RenameGateway::start("on");
    let release = gateway.hold_next_post();
    let mut window = build_window(&gateway, dir.path().join("main.json"), vec2(1440.0, 900.0));

    wait(&mut window, "SIM-001 button", |w| {
        enabled(w, "Panic close SIM-001")
    });
    window.get_by_label("Panic close SIM-001").click();
    wait(&mut window, "confirmation", |w| {
        w.query_by_label("Close everything").is_some()
    });
    window.get_by_label("Close everything").click();
    wait(&mut window, "running POST to SIM-001", |w| {
        !gateway.posts().is_empty() && shows(w, "Closing... ")
    });

    // Rename arrives while panic close is in flight.
    gateway.trigger_rename();
    wait(&mut window, "selected account follows to SIM-009", |w| {
        w.state().state().selected_account.as_deref() == Some(NEW)
    });
    settle(&mut window);

    // Running request is neither aborted nor sent again.
    assert!(shows(&window, "Closing... "));
    assert_eq!(gateway.posts().len(), 1);
    assert_eq!(gateway.posts()[0].0, OLD);

    // Release the held reply: its result is still shown, and the button then targets SIM-009.
    release.send(()).unwrap();
    wait(&mut window, "result of running panic close", |w| {
        w.query_by_label("Panic close of SIM-001: Done").is_some()
    });
    assert_eq!(gateway.posts().len(), 1);
    assert!(enabled(&window, "Panic close SIM-009"));
}

#[test]
fn open_confirmation_closes_on_rename_and_sends_nothing() {
    let dir = TempDir::new().unwrap();
    let gateway = RenameGateway::start("on");
    let mut window = build_window(&gateway, dir.path().join("main.json"), vec2(1440.0, 900.0));

    wait(&mut window, "SIM-001 button", |w| {
        enabled(w, "Panic close SIM-001")
    });
    window.get_by_label("Panic close SIM-001").click();
    wait(&mut window, "confirmation for SIM-001", |w| {
        w.query_by_label("Close everything").is_some() && shows(w, "Panic close SIM-001?")
    });

    gateway.trigger_rename();
    wait(&mut window, "confirmation closed after rename", |w| {
        w.state().state().selected_account.as_deref() == Some(NEW)
            && w.query_by_label("Close everything").is_none()
            && w.query_by_label("Cancel").is_none()
    });
    settle(&mut window);

    assert!(gateway.posts().is_empty());
    assert!(enabled(&window, "Panic close SIM-009"));
}
