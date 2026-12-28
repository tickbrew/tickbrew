//! Shared black-box helpers: a real `tickbrew serve` (real engine or stub socket), a minimal HTTP client and a WebSocket client.
#![allow(dead_code)]
use std::{
    ffi::OsString,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{Mutex, mpsc},
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use tungstenite::{Message, client::IntoClientRequest};

/// Real engines are heavy (a full NautilusTrader node): tests that start one run one at a time.
pub static SERIAL: Mutex<()> = Mutex::new(());

pub const ID_A: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0a";
pub const ID_B: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0b";
pub const ID_C: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0c";
pub const ID_D: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0d";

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
    /// 100 ms (the config must configure `SYN`).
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
        send_signal(self.0, "-CONT");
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
