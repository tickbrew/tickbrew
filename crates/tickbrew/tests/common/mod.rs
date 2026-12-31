//! Shared black-box helpers: a real `tickbrew serve` (real engine or stub socket), a minimal HTTP client and a WebSocket client.
#![allow(dead_code)]
use std::{
    collections::HashMap,
    ffi::OsString,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::{Mutex, mpsc},
    time::{Duration, Instant},
};
#[cfg(unix)]
use std::{
    net::Shutdown,
    os::unix::net::{UnixListener, UnixStream},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use serde_json::{Value, json};
use tungstenite::{Message, client::IntoClientRequest};

/// Real engines are heavy (a full NautilusTrader node): tests that start one run one at a time.
pub static SERIAL: Mutex<()> = Mutex::new(());

pub const ID_A: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0a";
pub const ID_B: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0b";
pub const ID_C: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0c";
pub const ID_D: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0d";

pub const SIM_1: &str = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001";
pub const ALICE: &str = "dev-alice";
/// Longest wait for anything the Gateway or the engine is to do.
pub const LIMIT: Duration = Duration::from_secs(20);

pub struct Server {
    pub child: Child,
    pub addr: SocketAddr,
    pub dir: tempfile::TempDir,
}

impl Server {
    /// Starts `tickbrew serve` on an ephemeral port and waits for its `listening on` line.
    pub fn start(extra: &[String]) -> Self {
        Self::start_in(tempfile::tempdir().unwrap(), extra)
    }

    pub fn start_in(dir: tempfile::TempDir, extra: &[String]) -> Self {
        let state_args: Vec<OsString> = if extra.iter().any(|arg| arg == "--no-spawn-engine") {
            vec![]
        } else {
            vec![
                "--state-dir".into(),
                dir.path().join("state").into_os_string(),
            ]
        };
        let mut child = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
            .arg("serve")
            .args(["--listen", "127.0.0.1:0"])
            .arg("--runtime-dir")
            .arg(dir.path().join("rt"))
            .arg("--engine-log")
            .arg(dir.path().join("engine.log"))
            .args(state_args)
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
    pub fn real(fault: Option<&str>) -> Self {
        Self::scripted(&"100.00\n".repeat(2000), fault)
    }

    /// A real engine replaying `script` (`<bid>` or `<bid> <size>` lines for `SYN`, then held) every 100 ms.
    pub fn scripted(script_text: &str, fault: Option<&str>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("script.txt");
        std::fs::write(&script, script_text).unwrap();
        let log = dir.path().join("commands.ndjson");
        let mut args: Vec<String> = [
            "--script",
            &format!("SYN={}", script.to_str().unwrap()),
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

    /// `tickbrew serve --config` with `config_text` and a real engine replaying `script_text` for `SYN` every
    /// 100 ms (the config must configure `SYN`), with a command log.
    pub fn configured(config_text: &str, script_text: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("script.txt");
        std::fs::write(&script, script_text).unwrap();
        let config = dir.path().join("gateway.json");
        std::fs::write(&config, config_text).unwrap();
        let mut args: Vec<String> =
            ["--config".to_owned(), config.to_str().unwrap().to_owned()].into();
        for a in [
            "--script",
            &format!("SYN={}", script.to_str().unwrap()),
            "--interval-ms",
            "100",
            "--command-log",
            dir.path().join("commands.ndjson").to_str().unwrap(),
        ] {
            args.extend(["--engine-arg".to_owned(), a.to_owned()]);
        }
        Self::start_in(dir, &args)
    }

    pub fn command_log(&self) -> PathBuf {
        self.dir.path().join("commands.ndjson")
    }

    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    pub fn get(&self, path: &str, token: Option<&str>) -> (u16, Value) {
        http(self.addr, "GET", path, token, None)
    }

    pub fn post(&self, path: &str, token: &str, body: &Value) -> (u16, Value) {
        http(
            self.addr,
            "POST",
            path,
            Some(token),
            Some(&body.to_string()),
        )
    }

    pub fn ws(&self, path: &str, token: &str) -> Ws {
        Ws::open(self.addr, path, token).expect("websocket handshake")
    }

    pub fn submit(
        &self,
        token: &str,
        account: &str,
        command_id: &str,
        price: &str,
    ) -> (u16, Value) {
        self.post(
            &format!("/v1/ns/adapter/sim/TickBrew/sim/{account}/orders"),
            token,
            &json!({"op":"submit","command_id":command_id,"instrument":"cfd/SYN","side":"buy",
                    "order_type":"limit","quantity":"1","price":price}),
        )
    }

    /// Submits `fields` (the body after `"op":"submit"`) for `symbol` SYN.
    pub fn submit_with(
        &self,
        token: &str,
        account: &str,
        command_id: &str,
        fields: Value,
    ) -> (u16, Value) {
        let mut body =
            json!({"op":"submit","command_id":command_id,"instrument":"cfd/SYN","side":"buy"});
        body.as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        self.post(
            &format!("/v1/ns/adapter/sim/TickBrew/sim/{account}/orders"),
            token,
            &body,
        )
    }

    /// Polls the order list until `pred` holds for the order with `command_id`.
    pub fn wait_order(
        &self,
        token: &str,
        account: &str,
        command_id: &str,
        pred: impl Fn(&Value) -> bool,
    ) -> Value {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let (_, body) = self.get(
                &format!("/v1/ns/adapter/sim/TickBrew/sim/{account}/orders"),
                Some(token),
            );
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

    pub fn terminate(&mut self) {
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
        // An engine outlives a server that was killed: none may outlive its test.
        kill_engines(self.dir.path());
    }
}

/// Kills a running `tickbrew serve` and then its engine, which would outlive it. By its children, so that
/// relative paths are covered too.
pub fn kill_server(child: &mut Child) {
    if child.try_wait().ok().flatten().is_some() {
        return;
    }
    let engines = children_of(child.id());
    let _ = child.kill();
    let _ = child.wait();
    for engine in engines.into_iter().filter(|&p| pid_alive(p)) {
        let _ = Command::new("kill")
            .args(["-KILL", &engine.to_string()])
            .stderr(Stdio::null())
            .status();
    }
}

/// The engines (`tickbrew engine ...`) whose command line names `dir`: its runtime or state directory.
pub fn engines_of(dir: &Path) -> Vec<u32> {
    use std::os::unix::ffi::OsStrExt;
    let needle = dir.as_os_str().as_bytes();
    let mut found = Vec::new();
    for entry in std::fs::read_dir("/proc").into_iter().flatten().flatten() {
        let Ok(pid) = entry.file_name().to_string_lossy().parse::<u32>() else {
            continue;
        };
        let Ok(line) = std::fs::read(entry.path().join("cmdline")) else {
            continue;
        };
        if line.split(|&b| b == 0).nth(1) == Some(b"engine".as_slice())
            && line.windows(needle.len()).any(|w| w == needle)
        {
            found.push(pid);
        }
    }
    found.sort_unstable();
    found
}

/// Kills every engine that names `dir` and waits for it to end. Never panics: it runs while a failed test
/// unwinds.
pub fn kill_engines(dir: &Path) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let left: Vec<u32> = engines_of(dir)
            .into_iter()
            .filter(|&p| pid_alive(p))
            .collect();
        if left.is_empty() || Instant::now() >= deadline {
            return;
        }
        for pid in left {
            let _ = Command::new("kill")
                .args(["-KILL", &pid.to_string()])
                .stderr(Stdio::null())
                .status();
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Minimal HTTP/1.1 client: one request, `Connection: close`.
pub fn http(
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
pub fn http_with(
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
pub enum Frame {
    Json(Value),
    Close(Option<u16>),
    Timeout,
    End,
}

pub struct Ws {
    pub socket: tungstenite::WebSocket<tungstenite::stream::MaybeTlsStream<TcpStream>>,
}

impl Ws {
    pub fn open(addr: SocketAddr, path: &str, token: &str) -> Result<Self, tungstenite::Error> {
        Self::open_with(addr, path, Some(&format!("tickbrew.v1, bearer.{token}")))
    }

    pub fn open_with(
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
            "tickbrew.v1",
            "the server selects tickbrew.v1"
        );
        Ok(Self { socket })
    }

    pub fn next(&mut self, timeout: Duration) -> Frame {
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
    pub fn next_of_type(&mut self, ty: &str, timeout: Duration) -> Value {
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
    pub fn order_states(&mut self, command_id: &str, last: &str, timeout: Duration) -> Vec<String> {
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

#[cfg(target_os = "linux")]
pub fn pss_kib(pid: u32) -> u64 {
    let text = std::fs::read_to_string(format!("/proc/{pid}/smaps_rollup")).unwrap();
    text.lines()
        .find_map(|l| l.strip_prefix("Pss:"))
        .and_then(|v| v.trim().trim_end_matches("kB").trim().parse().ok())
        .expect("Pss line")
}

pub fn lines_in(path: &Path) -> usize {
    std::fs::read_to_string(path).map_or(0, |t| t.lines().filter(|l| !l.trim().is_empty()).count())
}

pub fn states_of(order: &Value) -> Vec<String> {
    order["history"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["state"].as_str().unwrap().to_owned())
        .collect()
}

#[cfg(target_os = "linux")]
pub fn children_of(pid: u32) -> Vec<u32> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(format!("/proc/{pid}/task")) else {
        return out;
    };
    for entry in entries.flatten() {
        if let Ok(text) = std::fs::read_to_string(entry.path().join("children")) {
            for token in text.split_whitespace() {
                if let Ok(child_pid) = token.parse::<u32>() {
                    out.push(child_pid);
                }
            }
        }
    }
    out.sort_unstable();
    out.dedup();
    out
}

/// Sends `signal` (`-KILL`, `-STOP`, ...) to `pid` with `kill`.
pub fn send_signal(pid: u32, signal: &str) {
    let status = Command::new("kill")
        .args([signal, &pid.to_string()])
        .status()
        .expect("run kill");
    assert!(status.success(), "kill {signal} {pid} failed: {status}");
}

/// A process stopped with `SIGSTOP`; it goes on when this is dropped, also when the test fails.
pub struct Frozen(u32);

impl Frozen {
    pub fn new(pid: u32) -> Self {
        send_signal(pid, "-STOP");
        Self(pid)
    }
}

impl Drop for Frozen {
    fn drop(&mut self) {
        // No panic here: during a failed test it would abort the run and skip every other cleanup.
        let _ = Command::new("kill")
            .args(["-CONT", &self.0.to_string()])
            .status();
    }
}

#[cfg(target_os = "linux")]
pub fn pid_alive(pid: u32) -> bool {
    match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        Err(_) => false,
        Ok(stat) => !stat
            .rsplit(')')
            .next()
            .is_some_and(|r| r.trim_start().starts_with('Z')),
    }
}

#[cfg(target_os = "linux")]
pub async fn socket_peer_pid_async(socket: &Path) -> Option<u32> {
    let stream = tokio::net::UnixStream::connect(socket).await.ok()?;
    let pid = stream.peer_cred().ok()?.pid()?;
    u32::try_from(pid).ok()
}

/// The process that listens on the Unix socket.
#[cfg(target_os = "linux")]
pub fn socket_peer_pid(socket: &Path) -> Option<u32> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .unwrap();
    rt.block_on(socket_peer_pid_async(socket))
}

/// Waits for a live child of `parent`, other than `exclude`, that listens on `socket`. On timeout the error
/// holds the children seen last.
#[cfg(target_os = "linux")]
pub fn engine_child(
    parent: u32,
    socket: &Path,
    exclude: Option<u32>,
    timeout: Duration,
) -> Result<u32, Vec<u32>> {
    let deadline = Instant::now() + timeout;
    loop {
        let kids: Vec<u32> = children_of(parent)
            .into_iter()
            .filter(|&p| Some(p) != exclude && pid_alive(p))
            .collect();
        if let Some(&pid) = kids.first()
            && socket_peer_pid(socket) == Some(pid)
        {
            return Ok(pid);
        }
        if Instant::now() >= deadline {
            return Err(kids);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

pub fn wait_until(what: &str, mut pred: impl FnMut() -> bool) {
    let deadline = Instant::now() + LIMIT;
    while !pred() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// A watch kept open across a failure, with every frame it received.
pub struct Watch {
    pub ws: Ws,
    pub seen: Vec<Value>,
}

impl Watch {
    /// Opens a watch and, when it starts with a `snapshot`, waits for it.
    pub fn open(addr: SocketAddr, path: &str, token: &str) -> Self {
        let mut watch = Self {
            ws: Ws::open(addr, path, token).expect("websocket handshake"),
            seen: Vec::new(),
        };
        if path.ends_with("orders") || path.ends_with("positions") {
            watch.until(|v| v["type"] == "snapshot");
        }
        watch
    }

    /// Reads frames until one satisfies `pred`.
    pub fn until(&mut self, pred: impl Fn(&Value) -> bool) -> Value {
        let deadline = Instant::now() + LIMIT;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match self.ws.next(left.max(Duration::from_millis(1))) {
                Frame::Json(v) => {
                    self.seen.push(v.clone());
                    if pred(&v) {
                        return v;
                    }
                }
                other => panic!("watch got {other:?}; seen: {:?}", self.seen),
            }
        }
    }

    /// The order of `command_id` in `state`, from an update already received or from a later one. For
    /// updates of several orders, which come in no order that a test may assume.
    pub fn has_order(&mut self, command_id: &str, state: &str) -> Value {
        let is = |v: &Value| {
            v["type"] == "order_update"
                && v["order"]["command_id"] == command_id
                && v["order"]["state"] == state
        };
        match self.seen.iter().find(|v| is(v)) {
            Some(v) => v["order"].clone(),
            None => self.order(command_id, state),
        }
    }

    /// The next update of the order with `command_id` in `state`.
    pub fn order(&mut self, command_id: &str, state: &str) -> Value {
        self.until(|v| {
            v["type"] == "order_update"
                && v["order"]["command_id"] == command_id
                && v["order"]["state"] == state
        })["order"]
            .clone()
    }

    /// The next position update that satisfies `pred`.
    pub fn position(&mut self, pred: impl Fn(&Value) -> bool) -> Value {
        self.until(|v| v["type"] == "position_update" && pred(&v["position"]))["position"].clone()
    }

    /// The account's link was lost and then taken back (a simulated account has no link: nulls).
    pub fn lost_and_back(&mut self) {
        self.until(|v| v["type"] == "link" && v["state"] == "unknown");
        self.until(|v| v["type"] == "link" && v["state"].is_null());
    }
}

pub fn list(server: &Server, account: &str, token: &str, what: &str) -> Vec<Value> {
    let (status, body) = server.get(&format!("{account}/{what}"), Some(token));
    assert_eq!(status, 200, "{body}");
    body[what].as_array().unwrap().clone()
}

pub fn record(server: &Server, account: &str, token: &str, command_id: &str) -> Value {
    let (status, body) = server.get(&format!("{account}/orders/{command_id}"), Some(token));
    assert_eq!(status, 200, "{body}");
    body["order"].clone()
}

/// Submits a `side` order of one SYN with `fields` once the engine link takes commands.
pub fn submit(server: &Server, account: &str, token: &str, id: &str, side: &str, fields: Value) {
    let mut body =
        json!({"op":"submit","command_id":id,"instrument":"cfd/SYN","side":side,"quantity":"1"});
    body.as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    let mut last = (0, Value::Null);
    wait_until(&format!("{id} to be taken"), || {
        last = server.post(&format!("{account}/orders"), token, &body);
        last.0 != 503
    });
    assert_eq!(last.0, 202, "{}", last.1);
}

pub fn wait_state(server: &Server, account: &str, token: &str, id: &str, state: &str) -> Value {
    let mut order = Value::Null;
    wait_until(&format!("order {id} {state}"), || {
        order = server.get(&format!("{account}/orders/{id}"), Some(token)).1["order"].clone();
        order["state"] == state
    });
    order
}

/// The commands the engine read, one JSON object per line.
pub fn engine_lines(log: &Path) -> Vec<Value> {
    std::fs::read_to_string(log)
        .unwrap()
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// No `command_id` of a command that acts (submit, modify, close, keep side, cancel, settings change, panic
/// close) was read twice by the engine; each of `expected` was read once.
pub fn assert_no_command_twice(log: &Path, expected: &[&str]) {
    let mut count: HashMap<String, usize> = HashMap::new();
    for line in engine_lines(log) {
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
            *count
                .entry(line["command_id"].as_str().unwrap().to_ascii_lowercase())
                .or_default() += 1;
        }
    }
    assert!(
        count.values().all(|n| *n == 1),
        "a command twice: {count:?}"
    );
    for id in expected {
        assert_eq!(count.get(*id), Some(&1), "{id}: {count:?}");
    }
}

/// Runs a client command of `tickbrew` against `addr`.
pub fn tickbrew_cli(addr: SocketAddr, token: Option<&str>, args: &[&str]) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_tickbrew"));
    cmd.args(args)
        .env("TICKBREW_SERVER", format!("http://{addr}"))
        .env_remove("TICKBREW_TOKEN")
        .stdin(Stdio::null());
    if let Some(t) = token {
        cmd.env("TICKBREW_TOKEN", t);
    }
    cmd.output().expect("run tickbrew cli")
}

/// `tickbrew engine` started by the test, not by `serve`; killed when dropped.
#[cfg(unix)]
pub struct Engine {
    child: Child,
    dir: tempfile::TempDir,
}

#[cfg(unix)]
impl Engine {
    pub fn start(script_text: &str) -> Self {
        Self::start_with(script_text, None)
    }

    pub fn start_with(script_text: &str, config: Option<&Path>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("script.txt");
        std::fs::write(&script, script_text).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_tickbrew"));
        command
            .arg("engine")
            .arg("--socket")
            .arg(dir.path().join("engine.sock"))
            .arg("--script")
            .arg(format!("SYN={}", script.display()))
            .args(["--interval-ms", "100"])
            .arg("--command-log")
            .arg(dir.path().join("commands.ndjson"))
            .arg("--exit-on-stdin-eof");
        if let Some(config) = config {
            command
                .arg("--config")
                .arg(config)
                .arg("--settings-file")
                .arg(dir.path().join("settings.json"));
        }
        // To a file, not a pipe: nothing reads it while the engine runs.
        let stderr = dir.path().join("engine.stderr");
        let child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&stderr).unwrap())
            .spawn()
            .expect("spawn tickbrew engine");
        let mut engine = Self { child, dir };
        let deadline = Instant::now() + Duration::from_secs(60);
        while !engine.socket().exists() {
            let exited = engine.child.try_wait().expect("engine status");
            let said = || std::fs::read_to_string(&stderr).unwrap_or_default();
            assert!(
                exited.is_none(),
                "the engine exited ({}) without a socket: {}",
                exited.unwrap(),
                said()
            );
            assert!(Instant::now() < deadline, "no engine socket: {}", said());
            std::thread::sleep(Duration::from_millis(50));
        }
        engine
    }

    pub fn socket(&self) -> PathBuf {
        self.dir.path().join("engine.sock")
    }

    pub fn command_log(&self) -> PathBuf {
        self.dir.path().join("commands.ndjson")
    }
}

#[cfg(unix)]
impl Drop for Engine {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A `serve` that uses the engine socket given instead of starting an engine.
pub fn gateway_for(socket: &Path) -> Server {
    Server::start_in(
        tempfile::tempdir().unwrap(),
        &[
            "--no-spawn-engine".into(),
            "--engine-socket".into(),
            socket.to_str().unwrap().into(),
        ],
    )
}

/// A Unix-socket byte proxy between the Gateway and the engine that can be cut and restored.
#[cfg(unix)]
pub struct Proxy {
    allow: Arc<AtomicBool>,
    active: Arc<Mutex<Connections>>,
    /// Bytes from the engine after which each new connection is severed (0: never).
    pub budget: Arc<AtomicUsize>,
    /// Connections severed because they spent the budget.
    pub severed: Arc<AtomicUsize>,
    /// While set, what the engine says is thrown away: commands arrive and no event of them does.
    pub mute: Arc<AtomicBool>,
    /// Connections refused while cut.
    refused: Arc<AtomicUsize>,
    truncate: Truncate,
}

/// The connections the proxy has open.
#[cfg(unix)]
#[derive(Default)]
struct Connections {
    streams: Vec<UnixStream>,
    /// Whether the engine's `hello` reached the Gateway on the connection taken last, which still carries it.
    greeted: Arc<AtomicBool>,
}

#[cfg(unix)]
type Enough = Box<dyn Fn(&[String]) -> bool + Send>;

#[cfg(unix)]
type Truncate = Arc<Mutex<Option<(Enough, mpsc::Sender<Vec<String>>)>>>;

#[cfg(unix)]
impl Proxy {
    pub fn start(listen: &Path, target: PathBuf) -> Self {
        let listener = UnixListener::bind(listen).unwrap();
        let proxy = Self {
            allow: Arc::new(AtomicBool::new(true)),
            active: Arc::default(),
            budget: Arc::default(),
            severed: Arc::default(),
            mute: Arc::default(),
            refused: Arc::default(),
            truncate: Arc::default(),
        };
        let (allow, active) = (proxy.allow.clone(), proxy.active.clone());
        let (budget, severed) = (proxy.budget.clone(), proxy.severed.clone());
        let (mute, refused) = (proxy.mute.clone(), proxy.refused.clone());
        let truncate = proxy.truncate.clone();
        std::thread::spawn(move || {
            for client in listener.incoming().map_while(Result::ok) {
                let server = allow
                    .load(Ordering::SeqCst)
                    .then(|| UnixStream::connect(&target).ok())
                    .flatten();
                let Some(server) = server else {
                    refused.fetch_add(1, Ordering::SeqCst);
                    let _ = client.shutdown(Shutdown::Both);
                    continue;
                };
                let greeted = Arc::<AtomicBool>::default();
                {
                    let mut active = active.lock().unwrap();
                    active
                        .streams
                        .extend([client.try_clone().unwrap(), server.try_clone().unwrap()]);
                    active.greeted = greeted.clone();
                }
                pipe(
                    client.try_clone().unwrap(),
                    server.try_clone().unwrap(),
                    0,
                    severed.clone(),
                    Arc::default(),
                    Arc::default(),
                );
                match truncate.lock().unwrap().take() {
                    Some((enough, done)) => {
                        allow.store(false, Ordering::SeqCst);
                        pipe_lines(server, client, enough, done);
                    }
                    None => pipe(
                        server,
                        client,
                        budget.load(Ordering::SeqCst),
                        severed.clone(),
                        mute.clone(),
                        greeted,
                    ),
                }
            }
        });
        proxy
    }

    /// Severs the open connections; new ones are still taken.
    pub fn drop_all(&self) {
        let mut active = self.active.lock().unwrap();
        active.greeted = Arc::default();
        for stream in active.streams.drain(..) {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }

    /// Whether the engine's `hello` crossed the connection taken last and that connection is still open. The
    /// engine takes one client at a time, so from then on it has read all it will read of the earlier ones.
    pub fn greeted(&self) -> bool {
        self.active.lock().unwrap().greeted.load(Ordering::SeqCst)
    }

    pub fn cut(&self) {
        self.allow.store(false, Ordering::SeqCst);
        self.drop_all();
    }

    pub fn restore(&self) {
        self.allow.store(true, Ordering::SeqCst);
    }

    /// Lets one connection through, severs it after `lines` lines of the engine and returns them. The proxy
    /// stays cut, and this returns once the Gateway has tried again, so it is done with that connection.
    pub fn restore_for_lines(&self, lines: usize) -> Vec<String> {
        self.restore_until(move |passed| passed.len() >= lines)
    }

    /// Like `restore_for_lines`, severing once `enough` holds for the lines let through.
    pub fn restore_until(
        &self,
        enough: impl Fn(&[String]) -> bool + Send + 'static,
    ) -> Vec<String> {
        let (tx, rx) = mpsc::channel();
        *self.truncate.lock().unwrap() = Some((Box::new(enough), tx));
        self.restore();
        let passed = rx.recv_timeout(LIMIT).expect("no connection to truncate");
        let refused = self.refused.load(Ordering::SeqCst);
        wait_until("the Gateway to try again", || {
            self.refused.load(Ordering::SeqCst) > refused
        });
        passed
    }
}

#[cfg(unix)]
fn pipe(
    mut from: UnixStream,
    mut to: UnixStream,
    budget: usize,
    severed: Arc<AtomicUsize>,
    mute: Arc<AtomicBool>,
    greeted: Arc<AtomicBool>,
) {
    std::thread::spawn(move || {
        let mut buf = [0u8; 4096];
        let mut passed = 0;
        while let Ok(n) = from.read(&mut buf) {
            if n == 0 {
                break;
            }
            let take = if budget == 0 {
                n
            } else {
                n.min(budget - passed)
            };
            if !mute.load(Ordering::SeqCst) {
                if to.write_all(&buf[..take]).is_err() {
                    break;
                }
                const HELLO: &[u8] = br#""type":"hello""#;
                if buf[..take].windows(HELLO.len()).any(|w| w == HELLO) {
                    greeted.store(true, Ordering::SeqCst);
                }
            }
            passed += take;
            if budget != 0 && passed >= budget {
                severed.fetch_add(1, Ordering::SeqCst);
                let _ = from.shutdown(Shutdown::Both);
                break;
            }
        }
        greeted.store(false, Ordering::SeqCst);
        let _ = to.shutdown(Shutdown::Both);
    });
}

#[cfg(unix)]
fn pipe_lines(
    from: UnixStream,
    mut to: UnixStream,
    enough: Enough,
    done: mpsc::Sender<Vec<String>>,
) {
    std::thread::spawn(move || {
        let mut reader = BufReader::new(from);
        let mut passed = Vec::new();
        while !enough(&passed) {
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap_or(0) == 0
                || to.write_all(line.as_bytes()).is_err()
            {
                break;
            }
            passed.push(line);
        }
        let _ = reader.get_ref().shutdown(Shutdown::Both);
        let _ = to.shutdown(Shutdown::Both);
        let _ = done.send(passed);
    });
}
