//! End-to-end proofs with the real `tickbrew serve` and real engine of an engine that outlives its Gateway
//! (`docs/engine-outlives-gateway.md` § How it is proven, § Rules and § An order of the previous server; S7).

#![cfg(target_os = "linux")]

mod common;

use std::{
    collections::{BTreeMap, BTreeSet},
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex, mpsc},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use common::{
    ALICE, Frozen, ID_A, ID_B, ID_C, ID_D, LIMIT, SERIAL, SIM_1, Watch, assert_no_command_twice,
    engine_lines, engines_of, http, kill_engines, pid_alive, send_signal, wait_until,
};
use serde_json::{Value, json};

const BIN: &str = env!("CARGO_BIN_EXE_tickbrew");
const STARTUP: Duration = Duration::from_secs(90);

const ID_E: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0e";
const ID_F: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0f";
const ID_G: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b10";

/// The directory of one test. Declare before any `Serve` or `Frozen` so servers stop first and no engine
/// outlives the test, also when it fails.
struct Scratch {
    dir: tempfile::TempDir,
    scripts: Vec<(String, PathBuf)>,
    config: Option<PathBuf>,
}

impl Drop for Scratch {
    fn drop(&mut self) {
        kill_engines(self.dir.path());
    }
}

impl Scratch {
    fn flat() -> Self {
        Self::with_scripts(&[("SYN", "100.00\n".repeat(3000))], None)
    }

    fn with_scripts(scripts: &[(&str, String)], config: Option<&str>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut written = Vec::new();
        for (symbol, content) in scripts {
            let path = dir.path().join(format!("script-{symbol}.txt"));
            std::fs::write(&path, content).unwrap();
            written.push(((*symbol).to_owned(), path));
        }
        let config_path = config.map(|text| {
            let path = dir.path().join("gateway.json");
            std::fs::write(&path, text).unwrap();
            path
        });
        Self {
            dir,
            scripts: written,
            config: config_path,
        }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn rt(&self) -> PathBuf {
        self.path("rt")
    }

    fn command_log(&self) -> PathBuf {
        self.path("commands.ndjson")
    }

    fn engine_log(&self) -> String {
        std::fs::read_to_string(self.path("engine.log")).unwrap_or_default()
    }

    fn engines(&self) -> Vec<u32> {
        engines_of(self.dir.path())
            .into_iter()
            .filter(|&p| pid_alive(p))
            .collect()
    }

    fn engine(&self) -> u32 {
        let engines = self.engines();
        assert_eq!(engines.len(), 1, "exactly one engine: {engines:?}");
        engines[0]
    }

    fn serve(&self) -> Serve {
        let mut command = Command::new(BIN);
        command
            .arg("serve")
            .arg("--runtime-dir")
            .arg(self.rt())
            .arg("--state-dir")
            .arg(self.path("state"))
            .arg("--engine-log")
            .arg(self.path("engine.log"))
            .args(["--listen", "127.0.0.1:0"]);
        if let Some(config) = &self.config {
            command.arg("--config").arg(config);
        }
        for (symbol, path) in &self.scripts {
            command
                .arg("--engine-arg")
                .arg("--script")
                .arg("--engine-arg")
                .arg(format!("{symbol}={}", path.display()));
        }
        command
            .args(["--engine-arg", "--interval-ms", "--engine-arg", "100"])
            .arg("--engine-arg")
            .arg("--command-log")
            .arg("--engine-arg")
            .arg(self.command_log());
        Serve::spawn(command)
    }

    fn ready(&self) -> Serve {
        let mut serve = self.serve();
        serve.addr();
        serve
    }
}

struct Serve {
    child: Child,
    lines: Arc<Mutex<Vec<String>>>,
    listening: mpsc::Receiver<SocketAddr>,
    addr: Option<SocketAddr>,
    reader: Option<std::thread::JoinHandle<()>>,
}

impl Drop for Serve {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

impl Serve {
    fn spawn(mut command: Command) -> Self {
        let mut child = command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn tickbrew serve");
        let lines = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&lines);
        let stderr = child.stderr.take().unwrap();
        let reader = std::thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                sink.lock().unwrap().push(line);
            }
        });
        let (tx, listening) = mpsc::channel();
        let stdout = child.stdout.take().unwrap();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if let Some(addr) = line.strip_prefix("tickbrew: listening on http://") {
                    let _ = tx.send(addr.parse().unwrap());
                }
            }
        });
        Self {
            child,
            lines,
            listening,
            addr: None,
            reader: Some(reader),
        }
    }

    fn addr(&mut self) -> SocketAddr {
        if let Some(addr) = self.addr {
            return addr;
        }
        let addr = self
            .listening
            .recv_timeout(STARTUP)
            .unwrap_or_else(|_| panic!("serve is not listening; stderr:\n{}", self.said()));
        self.addr = Some(addr);
        addr
    }

    fn said(&self) -> String {
        self.lines.lock().unwrap().join("\n")
    }

    fn wait_said(&self, needle: &str) -> String {
        let deadline = Instant::now() + LIMIT;
        loop {
            let found = self
                .lines
                .lock()
                .unwrap()
                .iter()
                .find(|l| l.contains(needle))
                .cloned();
            if let Some(line) = found {
                return line;
            }
            assert!(
                Instant::now() < deadline,
                "serve never said {needle:?}; stderr:\n{}",
                self.said()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn run_id(&self) -> String {
        let line = self.wait_said("connected to the engine, run_id ");
        line.rsplit(' ').next().unwrap().to_owned()
    }

    fn kill(&mut self) {
        send_signal(self.child.id(), "-KILL");
        self.child.wait().unwrap();
    }

    fn stop(&mut self) -> Option<i32> {
        send_signal(self.child.id(), "-TERM");
        let deadline = Instant::now() + LIMIT;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                if let Some(reader) = self.reader.take() {
                    reader.join().unwrap();
                }
                return status.code();
            }
            assert!(
                Instant::now() < deadline,
                "serve did not end; stderr:\n{}",
                self.said()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

fn unix_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64
}

fn get(addr: SocketAddr, path: &str) -> Value {
    let (status, body) = http(addr, "GET", path, Some(ALICE), None);
    assert_eq!(status, 200, "{path}: {body}");
    body
}

fn submit(addr: SocketAddr, id: &str, fields: Value) {
    let mut body =
        json!({"op":"submit","command_id":id,"instrument":"cfd/SYN","side":"buy","quantity":"1"});
    body.as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    let body = body.to_string();
    let mut last = (0, Value::Null);
    wait_until(&format!("{id} to be taken"), || {
        last = http(
            addr,
            "POST",
            &format!("{SIM_1}/orders"),
            Some(ALICE),
            Some(&body),
        );
        last.0 != 503
    });
    assert_eq!(last.0, 202, "{}", last.1);
}

fn wait_order(addr: SocketAddr, id: &str, state: &str) -> Value {
    let mut order = Value::Null;
    wait_until(&format!("order {id} {state}"), || {
        order = http(
            addr,
            "GET",
            &format!("{SIM_1}/orders/{id}"),
            Some(ALICE),
            None,
        )
        .1["order"]
            .clone();
        order["state"] == state
    });
    order
}

/// Minimal HTTP POST that returns `Err` when the server is killed before answering.
fn post_try(addr: SocketAddr, path: &str, body: &str) -> std::io::Result<(u16, Value)> {
    let mut stream = TcpStream::connect(addr)?;
    stream.set_read_timeout(Some(Duration::from_secs(30)))?;
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nAuthorization: Bearer {ALICE}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes())?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw)?;
    let text = String::from_utf8_lossy(&raw);
    let Some((head, body)) = text.split_once("\r\n\r\n") else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "server closed before sending an HTTP response",
        ));
    };
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid status"))?;
    Ok((
        status,
        serde_json::from_str(body.trim()).unwrap_or(Value::Null),
    ))
}

/// Extracts the value of a `key=value` token from a NautilusTrader log line.
fn field<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    let needle = format!("{key}=");
    let rest = line.split_once(&needle)?.1;
    let end = rest.find([',', ')', ' ', ']']).unwrap_or(rest.len());
    Some(&rest[..end])
}

/// Parses the leading UTC ISO-8601 timestamp (`YYYY-MM-DDTHH:MM:SS.nnnnnnnnnZ`, optionally ANSI-bolded)
/// of a NautilusTrader `engine.log` line into nanoseconds since the Unix epoch.
fn log_timestamp_ns(line: &str) -> Option<u64> {
    let token = line.split_whitespace().next()?;
    let token = token.strip_prefix("\x1b[1m").unwrap_or(token);
    let token = token.strip_suffix("\x1b[0m").unwrap_or(token);
    let ts = token.strip_suffix('Z')?;
    let (date, time) = ts.split_once('T')?;
    let mut d = date.split('-');
    let year: i64 = d.next()?.parse().ok()?;
    let month: u32 = d.next()?.parse().ok()?;
    let day: u32 = d.next()?.parse().ok()?;
    if d.next().is_some() || !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let (hms, frac) = match time.split_once('.') {
        Some((hms, frac)) => (hms, frac),
        None => (time, ""),
    };
    let mut t = hms.split(':');
    let hour: u64 = t.next()?.parse().ok()?;
    let minute: u64 = t.next()?.parse().ok()?;
    let second: u64 = t.next()?.parse().ok()?;
    if t.next().is_some() || hour >= 24 || minute >= 60 || second >= 60 || frac.len() > 9 {
        return None;
    }
    let nanos: u64 = if frac.is_empty() {
        0
    } else {
        let raw: u64 = frac.parse().ok()?;
        raw * 10u64.pow((9 - frac.len()) as u32)
    };
    // Civil date to days since 1970-01-01 (Howard Hinnant's algorithm).
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = (y - era * 400) as u64;
    let m = u64::from(month);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + u64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe as i64 - 719_468;
    let secs = u64::try_from(days).ok()? * 86_400 + hour * 3_600 + minute * 60 + second;
    secs.checked_mul(1_000_000_000)?.checked_add(nanos)
}

/// Every acting command in `expected` was read once by the engine, no acting command was read twice, and
/// the set of acting command ids (`query_command` and `ping` excluded) in the log is exactly `expected`.
fn assert_exact_commands(log: &std::path::Path, expected: &[&str]) {
    assert_no_command_twice(log, expected);
    let mut actual = BTreeSet::new();
    for line in engine_lines(log) {
        let ty = line["type"].as_str();
        if matches!(ty, Some("query_command" | "ping")) {
            continue;
        }
        assert!(
            matches!(
                ty,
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
            ),
            "unexpected command log entry type: {line}"
        );
        actual.insert(line["command_id"].as_str().unwrap().to_ascii_lowercase());
    }
    let expected_set: BTreeSet<String> =
        expected.iter().map(|id| id.to_ascii_lowercase()).collect();
    assert_eq!(
        actual, expected_set,
        "acting command ids in log must match exactly what the test sent"
    );
}

/// `client_order_id`s submitted to `nautilus_execution::engine` in `engine.log`, in order.
fn submitted_orders(log: &str) -> Vec<(String, String)> {
    log.lines()
        .filter(|l| l.contains("nautilus_execution::engine: Submit "))
        .filter_map(|l| Some((field(l, "client_order_id")?.to_owned(), l.to_owned())))
        .collect()
}

/// Distinct `trade_id`s per `client_order_id` observed on `OrderFilled` lines in `engine.log`.
fn fills_by_order(log: &str) -> BTreeMap<String, BTreeSet<String>> {
    let mut out: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for line in log.lines().filter(|l| l.contains("OrderFilled(")) {
        if let (Some(coid), Some(trade_id)) =
            (field(line, "client_order_id"), field(line, "trade_id"))
        {
            out.entry(coid.to_owned())
                .or_default()
                .insert(trade_id.to_owned());
        }
    }
    out
}

fn command_log_has(path: &std::path::Path, id: &str) -> bool {
    path.exists()
        && engine_lines(path)
            .iter()
            .any(|l| l["command_id"].as_str() == Some(id))
}

/// Proof 1: a stop held in the engine (`custody: "local"`) is crossed while no server is running.
#[test]
fn a_held_stop_crossed_while_no_server_runs_fills_and_closes_once() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // 15 s at 100.00 for setup + SIGKILL, then 98.00 crosses the 99.00 sell stop while nobody listens.
    let script = "100.00\n".repeat(150) + &"98.00\n".repeat(2000);
    let scratch = Scratch::with_scripts(&[("SYN", script)], None);
    let mut first = scratch.ready();
    let addr1 = first.addr();
    let engine = scratch.engine();
    let run_id = first.run_id();

    submit(addr1, ID_A, json!({"order_type":"market"}));
    let opened = wait_order(addr1, ID_A, "filled");
    let open_coid = opened["client_order_id"].as_str().unwrap().to_owned();
    let positions = get(addr1, &format!("{SIM_1}/positions"))["positions"].clone();
    assert_eq!(positions.as_array().unwrap().len(), 1, "{positions}");
    assert_eq!(positions[0]["state"], "open", "{positions}");
    let pos_id = positions[0]["position_id"].as_str().unwrap().to_owned();

    submit(
        addr1,
        ID_B,
        json!({
            "side": "sell",
            "order_type": "stop",
            "trigger_price": "99.00",
            "custody": "local",
        }),
    );
    let held = wait_order(addr1, ID_B, "emulated");
    assert_eq!(held["custody"], "local", "{held}");
    let stop_coid = held["client_order_id"].as_str().unwrap().to_owned();

    // The stop is still held and uncrossed when the server is killed.
    assert!(
        !scratch.engine_log().contains("OrderReleased("),
        "setup was too slow: price crossed before kill"
    );
    first.kill();
    let killed_at = unix_ns();
    assert!(pid_alive(engine), "engine must outlive SIGKILL of serve");

    // Wait by observing the engine log (no fixed sleep): outliving notice, release, fill and flat position.
    wait_until("engine notices server death", || {
        scratch
            .engine_log()
            .contains("standard input closed; outliving parent")
    });
    let deadline = Instant::now() + LIMIT + Duration::from_secs(15);
    let release_line = loop {
        let log = scratch.engine_log();
        if let Some(release) = log
            .lines()
            .find(|l| l.contains("OrderReleased(") && l.contains(&stop_coid))
            && fills_by_order(&log).contains_key(&stop_coid)
            && log.contains("SYN.SIM1 net_position=0")
        {
            break release.to_owned();
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for held stop release/fill/close (stop_coid={stop_coid}); engine.log:\n{log}"
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    let crossed_at = unix_ns();
    let released_at = log_timestamp_ns(&release_line)
        .unwrap_or_else(|| panic!("missing ISO-8601 timestamp on release line: {release_line}"));
    assert!(
        killed_at < released_at && released_at < crossed_at,
        "stop crossing must occur after server death and before reconnect: killed_at={killed_at}, released_at={released_at}, crossed_at={crossed_at}, line={release_line}"
    );
    assert!(pid_alive(engine));

    let mut second = scratch.ready();
    let addr2 = second.addr();
    assert_eq!(scratch.engine(), engine);
    assert_eq!(second.run_id(), run_id);
    assert!(!scratch.path("engine.log.1").exists());

    // Position is closed once, strictly while no server was running.
    let positions = get(addr2, &format!("{SIM_1}/positions"))["positions"].clone();
    assert_eq!(positions.as_array().unwrap().len(), 1, "{positions}");
    assert_eq!(positions[0]["position_id"], pos_id, "{positions}");
    assert_eq!(positions[0]["state"], "closed", "{positions}");
    assert_eq!(positions[0]["quantity"], "0", "{positions}");
    let closed_at = positions[0]["ts_closed"].as_u64().unwrap();
    assert!(
        killed_at < closed_at && closed_at < crossed_at,
        "close timestamp {closed_at} must fall between kill {killed_at} and reconnect {crossed_at}"
    );

    // No open orders remain in startup replay; reading the stop returns its single fill.
    let before = get(addr2, &format!("{SIM_1}/orders"))["orders"].clone();
    assert!(before.as_array().unwrap().is_empty(), "{before}");

    let (status, body) = http(
        addr2,
        "GET",
        &format!("{SIM_1}/orders/{ID_B}"),
        Some(ALICE),
        None,
    );
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["order"]["command_id"], ID_B, "{body}");
    assert_eq!(body["order"]["state"], "filled", "{body}");
    assert_eq!(body["order"]["side"], "sell", "{body}");
    assert_eq!(body["order"]["filled_quantity"], "1", "{body}");
    assert_eq!(body["order"]["client_order_id"], stop_coid, "{body}");

    // Exactly one closing order exists in the server and in the engine's execution log.
    let after = get(addr2, &format!("{SIM_1}/orders"))["orders"].clone();
    assert_eq!(after.as_array().unwrap().len(), 1, "{after}");
    assert_eq!(after[0]["command_id"], ID_B, "{after}");

    let log = scratch.engine_log();
    let submitted: Vec<String> = submitted_orders(&log)
        .into_iter()
        .map(|(coid, _)| coid)
        .collect();
    assert_eq!(
        submitted,
        vec![open_coid.clone(), stop_coid.clone()],
        "expected exactly one opening submit and one released stop submit: {submitted:?}"
    );
    let fills = fills_by_order(&log);
    assert_eq!(
        fills.len(),
        1,
        "expected only the released stop fill: {fills:?}"
    );
    assert_eq!(fills.get(&stop_coid).map(BTreeSet::len), Some(1));

    assert_exact_commands(&scratch.command_log(), &[ID_A, ID_B]);
    assert_eq!(second.stop(), Some(0), "{}", second.said());
    wait_until("no engine left", || scratch.engines().is_empty());
}

/// Proof 2: orders sent while the engine is frozen and the server is killed before any answer.
#[test]
fn orders_on_their_way_when_server_is_killed_are_settled_by_the_engine() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let scratch = Scratch::flat();
    let mut first = scratch.ready();
    let addr1 = first.addr();
    let engine = scratch.engine();
    let run_id = first.run_id();

    // Open a position so a close can fill and a second close on the same position is refused by the engine.
    submit(addr1, ID_A, json!({"order_type":"market"}));
    let opened = wait_order(addr1, ID_A, "filled");
    let open_coid = opened["client_order_id"].as_str().unwrap().to_owned();
    let positions = get(addr1, &format!("{SIM_1}/positions"))["positions"].clone();
    assert_eq!(positions.as_array().unwrap().len(), 1, "{positions}");
    let pos_id = positions[0]["position_id"].as_str().unwrap().to_owned();

    // Freeze the engine, send three commands (filled, refused by engine, working), kill server before any reply.
    {
        let _frozen = Frozen::new(engine);
        // 1. Market sell 1 SYN closes `pos_id` and fills.
        let sell_to_close = json!({
            "op": "submit",
            "command_id": ID_B,
            "instrument": "cfd/SYN",
            "side": "sell",
            "order_type": "market",
            "quantity": "1",
        })
        .to_string();
        let (status, body) = http(
            addr1,
            "POST",
            &format!("{SIM_1}/orders"),
            Some(ALICE),
            Some(&sell_to_close),
        );
        assert_eq!(status, 202, "{body}");

        // 2. Quantity that passes the Gateway's decimal grid check (`u128`) but exceeds NautilusTrader's
        //    `Quantity` range, so the engine itself refuses it with `invalid_value` and creates no order.
        let unrepresentable = json!({
            "op": "submit",
            "command_id": ID_C,
            "instrument": "cfd/SYN",
            "side": "buy",
            "order_type": "limit",
            "quantity": "999999999999999999999",
            "price": "90.00",
        })
        .to_string();
        let (status, body) = http(
            addr1,
            "POST",
            &format!("{SIM_1}/orders"),
            Some(ALICE),
            Some(&unrepresentable),
        );
        assert_eq!(status, 202, "{body}");

        let working = json!({
            "op": "submit",
            "command_id": ID_D,
            "instrument": "cfd/SYN",
            "side": "buy",
            "order_type": "limit",
            "quantity": "1",
            "price": "90.00",
        })
        .to_string();
        let (status, body) = http(
            addr1,
            "POST",
            &format!("{SIM_1}/orders"),
            Some(ALICE),
            Some(&working),
        );
        assert_eq!(status, 202, "{body}");

        // Let the Gateway link task flush all three lines into the Unix socket buffer before SIGKILL.
        std::thread::sleep(Duration::from_millis(200));
        first.kill();
    }

    wait_until("engine reads all three queued commands", || {
        command_log_has(&scratch.command_log(), ID_B)
            && command_log_has(&scratch.command_log(), ID_C)
            && command_log_has(&scratch.command_log(), ID_D)
    });

    let mut second = scratch.ready();
    let addr2 = second.addr();
    assert_eq!(scratch.engine(), engine);
    assert_eq!(second.run_id(), run_id);

    // 1. Filled order read by its command, and then listed once.
    let filled = wait_order(addr2, ID_B, "filled");
    let filled_coid = filled["client_order_id"].as_str().unwrap().to_owned();
    assert_eq!(filled["filled_quantity"], "1", "{filled}");
    assert_eq!(filled["side"], "sell", "{filled}");
    let listed_after_filled = get(addr2, &format!("{SIM_1}/orders"))["orders"].clone();
    assert_eq!(
        listed_after_filled
            .as_array()
            .unwrap()
            .iter()
            .filter(|o| o["command_id"] == ID_B)
            .count(),
        1,
        "{listed_after_filled}"
    );

    // 2. Working order read by its command and canceled from the second server.
    let working = wait_order(addr2, ID_D, "accepted");
    let working_coid = working["client_order_id"].as_str().unwrap().to_owned();
    assert_eq!(working["price"], "90.00", "{working}");
    let cancel_body = json!({"op":"cancel","command_id":ID_E}).to_string();
    let (status, body) = http(
        addr2,
        "POST",
        &format!("{SIM_1}/orders/{ID_D}"),
        Some(ALICE),
        Some(&cancel_body),
    );
    assert_eq!(status, 202, "{body}");
    wait_order(addr2, ID_D, "canceled");

    // 3. Refused by the engine: `{"command":{"state":"refused",...}}` and never listed.
    let (status, refused) = http(
        addr2,
        "GET",
        &format!("{SIM_1}/orders/{ID_C}"),
        Some(ALICE),
        None,
    );
    assert_eq!(status, 200, "{refused}");
    assert!(refused.get("order").is_none(), "{refused}");
    assert_eq!(refused["command"]["command_id"], ID_C, "{refused}");
    assert_eq!(refused["command"]["state"], "refused", "{refused}");
    assert_eq!(refused["command"]["code"], "invalid_value", "{refused}");
    assert!(
        refused["command"]["message"]
            .as_str()
            .is_some_and(|m| !m.is_empty()),
        "{refused}"
    );

    // 4. Never received by the engine: 404 not_received with started_at.
    let (status, missing) = http(
        addr2,
        "GET",
        &format!("{SIM_1}/orders/{ID_F}"),
        Some(ALICE),
        None,
    );
    assert_eq!(status, 404, "{missing}");
    assert_eq!(missing["error"]["code"], "not_received", "{missing}");
    assert!(
        missing["error"]["started_at"].as_u64().is_some(),
        "{missing}"
    );

    let listed = get(addr2, &format!("{SIM_1}/orders"))["orders"].clone();
    assert!(
        listed
            .as_array()
            .unwrap()
            .iter()
            .all(|o| o["command_id"] != ID_C && o["command_id"] != ID_F),
        "refused and unreceived commands must not be listed: {listed}"
    );

    // 5. An order that waited past `expires_at` (3 s order_deadline per docs/engine-reconnect.md).
    {
        let _frozen = Frozen::new(engine);
        let late = json!({
            "op": "submit",
            "command_id": ID_G,
            "instrument": "cfd/SYN",
            "side": "buy",
            "order_type": "market",
            "quantity": "1",
        })
        .to_string();
        let (status, body) = http(
            addr2,
            "POST",
            &format!("{SIM_1}/orders"),
            Some(ALICE),
            Some(&late),
        );
        assert_eq!(status, 202, "{body}");
        let replied_at = Instant::now();
        std::thread::sleep(Duration::from_millis(200));
        second.kill();
        let expired_by = replied_at + Duration::from_millis(3_500);
        std::thread::sleep(expired_by.saturating_duration_since(Instant::now()));
    }

    wait_until("engine reads the expired submit", || {
        command_log_has(&scratch.command_log(), ID_G)
    });

    let mut third = scratch.ready();
    let addr3 = third.addr();
    assert_eq!(scratch.engine(), engine);
    assert_eq!(third.run_id(), run_id);

    let (status, expired) = http(
        addr3,
        "GET",
        &format!("{SIM_1}/orders/{ID_G}"),
        Some(ALICE),
        None,
    );
    assert_eq!(status, 200, "{expired}");
    assert!(expired.get("order").is_none(), "{expired}");
    assert_eq!(expired["command"]["command_id"], ID_G, "{expired}");
    assert_eq!(expired["command"]["state"], "refused", "{expired}");
    assert_eq!(expired["command"]["code"], "expired", "{expired}");
    assert_eq!(
        expired["command"]["message"], "the command expired before the engine started it",
        "{expired}"
    );
    let listed = get(addr3, &format!("{SIM_1}/orders"))["orders"].clone();
    assert!(
        listed
            .as_array()
            .unwrap()
            .iter()
            .all(|o| o["command_id"] != ID_G),
        "expired command must not be listed: {listed}"
    );
    let positions = get(addr3, &format!("{SIM_1}/positions"))["positions"].clone();
    assert_eq!(positions.as_array().unwrap().len(), 1, "{positions}");
    assert_eq!(positions[0]["position_id"], pos_id, "{positions}");
    assert_eq!(
        positions[0]["state"], "closed",
        "expired market order must not have opened a position: {positions}"
    );

    // Only the three accepted/filled orders (ID_A, ID_B, ID_D) were submitted to the execution engine;
    // the refused (ID_C), unreceived (ID_F) and expired (ID_G) commands submitted none.
    let submitted = submitted_orders(&scratch.engine_log());
    assert_eq!(
        submitted.len(),
        3,
        "expected exactly 3 submitted orders (ID_A, ID_B, ID_D): {submitted:?}"
    );
    let submitted_coids: BTreeSet<&str> = submitted.iter().map(|(id, _)| id.as_str()).collect();
    assert_eq!(
        submitted_coids.len(),
        3,
        "duplicate client_order_id: {submitted:?}"
    );
    assert!(submitted_coids.contains(open_coid.as_str()));
    assert!(submitted_coids.contains(filled_coid.as_str()));
    assert!(submitted_coids.contains(working_coid.as_str()));

    let log_lines = engine_lines(&scratch.command_log());
    let late_line = log_lines
        .iter()
        .find(|l| l["command_id"] == ID_G && l["type"] == "submit_order")
        .expect("ID_G submit_order in command log");
    assert!(late_line["expires_at"].is_u64(), "{late_line}");
    assert!(
        log_lines
            .iter()
            .filter(|l| l["type"] != "query_command")
            .all(|l| l["command_id"] != ID_F),
        "unsent command must never appear as an acting command in command log"
    );
    assert_exact_commands(
        &scratch.command_log(),
        &[ID_A, ID_B, ID_C, ID_D, ID_E, ID_G],
    );
    assert_eq!(third.stop(), Some(0), "{}", third.said());
    wait_until("no engine left", || scratch.engines().is_empty());
}

/// Proof 3: a panic close sent with several positions and working orders, interrupted by SIGKILL before reply.
/// The engine is frozen from before `panic_close` is sent until after the kill, so this exercises a panic
/// close that had been queued to the engine socket but had not begun when the server died.
#[test]
fn an_interrupted_panic_close_is_finished_by_the_engine() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let config = json!({
        "users": [{"name": "alice", "token": ALICE}],
        "accounts": [
            {"id": "SIM-001", "owner": "alice", "oms": "netting", "currency": "USD", "starting_balance": "1000000"}
        ],
        "instruments": [
            {"symbol": "SYN", "tick_size": "0.25", "size_increment": "1", "quote_currency": "USD", "start_price": "100.00", "top_size": "10"},
            {"symbol": "ALT", "tick_size": "0.25", "size_increment": "1", "quote_currency": "USD", "start_price": "100.00", "top_size": "10"}
        ]
    })
    .to_string();
    let scratch = Scratch::with_scripts(
        &[
            ("SYN", "100.00\n".repeat(3000)),
            ("ALT", "100.00\n".repeat(3000)),
        ],
        Some(&config),
    );
    let mut first = scratch.ready();
    let addr1 = first.addr();
    let engine = scratch.engine();
    let run_id = first.run_id();

    // Two open positions (SYN long 2, ALT short 3) and two working orders.
    submit(
        addr1,
        ID_A,
        json!({"instrument":"cfd/SYN","side":"buy","quantity":"2","order_type":"market"}),
    );
    let open_syn = wait_order(addr1, ID_A, "filled");
    let open_syn_coid = open_syn["client_order_id"].as_str().unwrap().to_owned();

    submit(
        addr1,
        ID_B,
        json!({"instrument":"cfd/ALT","side":"sell","quantity":"3","order_type":"market"}),
    );
    let open_alt = wait_order(addr1, ID_B, "filled");
    let open_alt_coid = open_alt["client_order_id"].as_str().unwrap().to_owned();

    let positions = get(addr1, &format!("{SIM_1}/positions"))["positions"].clone();
    assert_eq!(positions.as_array().unwrap().len(), 2, "{positions}");
    let pos_ids: Vec<String> = positions
        .as_array()
        .unwrap()
        .iter()
        .map(|p| {
            assert_eq!(p["state"], "open", "{p}");
            p["position_id"].as_str().unwrap().to_owned()
        })
        .collect();

    submit(
        addr1,
        ID_C,
        json!({"instrument":"cfd/SYN","side":"buy","quantity":"1","order_type":"limit","price":"90.00"}),
    );
    let work_syn = wait_order(addr1, ID_C, "accepted");
    let work_syn_coid = work_syn["client_order_id"].as_str().unwrap().to_owned();

    submit(
        addr1,
        ID_D,
        json!({"instrument":"cfd/ALT","side":"sell","quantity":"1","order_type":"limit","price":"110.00"}),
    );
    let work_alt = wait_order(addr1, ID_D, "accepted");
    let work_alt_coid = work_alt["client_order_id"].as_str().unwrap().to_owned();

    // Freeze the engine from before sending `panic_close` until after SIGKILL, so the panic close has not
    // begun when the server dies. Send it twice in parallel (the second gets 409 once the first is in flight
    // and written to the engine), then SIGKILL the server before the first gets any reply.
    let panic_body = json!({"op":"panic_close","command_id":ID_E}).to_string();
    let reply = {
        let _frozen = Frozen::new(engine);
        let (tx, rx) = mpsc::channel();
        let h1 = {
            let tx = tx.clone();
            let body = panic_body.clone();
            std::thread::spawn(move || {
                let _ = tx.send(post_try(addr1, SIM_1, &body));
            })
        };
        let h2 = {
            let body = panic_body.clone();
            std::thread::spawn(move || {
                let _ = tx.send(post_try(addr1, SIM_1, &body));
            })
        };
        let conflict = rx
            .recv_timeout(LIMIT)
            .expect("second panic_close did not return 409")
            .expect("second panic_close failed before 409");
        assert_eq!(conflict.0, 409, "{conflict:?}");
        // Let the link task flush `panic_close` to the Unix socket buffer.
        std::thread::sleep(Duration::from_millis(200));
        first.kill();
        let first_reply = rx
            .recv_timeout(LIMIT)
            .expect("first panic_close thread did not finish after SIGKILL");
        h1.join().unwrap();
        h2.join().unwrap();
        first_reply
    };
    assert!(
        reply.is_err(),
        "server should be killed before answering panic_close: {reply:?}"
    );

    // Wait for the engine alone to read panic_close, cancel both working orders, and close both positions.
    let deadline = Instant::now() + LIMIT;
    loop {
        let log = scratch.engine_log();
        if command_log_has(&scratch.command_log(), ID_E)
            && log.contains("standard input closed; outliving parent")
            && log.contains(&format!(
                "nautilus_execution::engine: Cancel {work_syn_coid}"
            ))
            && log.contains(&format!(
                "nautilus_execution::engine: Cancel {work_alt_coid}"
            ))
            && log.contains("SYN.SIM1 net_position=0")
            && log.contains("ALT.SIM1 net_position=0")
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for panic_close in engine.log (pos={pos_ids:?}, work={work_syn_coid},{work_alt_coid}); engine.log:\n{log}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }

    let mut second = scratch.ready();
    let addr2 = second.addr();
    assert_eq!(scratch.engine(), engine);
    assert_eq!(second.run_id(), run_id);

    // No open positions and no working orders on the second server.
    let positions = get(addr2, &format!("{SIM_1}/positions"))["positions"].clone();
    assert_eq!(positions.as_array().unwrap().len(), 2, "{positions}");
    for p in positions.as_array().unwrap() {
        assert_eq!(p["state"], "closed", "{p}");
        assert_eq!(p["quantity"], "0", "{p}");
    }
    let orders = get(addr2, &format!("{SIM_1}/orders"))["orders"].clone();
    assert!(
        orders.as_array().unwrap().is_empty(),
        "no working orders should remain: {orders}"
    );
    assert_eq!(wait_order(addr2, ID_C, "canceled")["state"], "canceled");
    assert_eq!(wait_order(addr2, ID_D, "canceled")["state"], "canceled");

    // Reading the panic close id as an order is 404 not_found.
    let (status, panic_as_order) = http(
        addr2,
        "GET",
        &format!("{SIM_1}/orders/{ID_E}"),
        Some(ALICE),
        None,
    );
    assert_eq!(status, 404, "{panic_as_order}");
    assert_eq!(
        panic_as_order["error"]["code"], "not_found",
        "{panic_as_order}"
    );

    // Each position got exactly one closing order (2 opening + 2 working limits + 2 closing orders = 6 submits).
    let submitted = submitted_orders(&scratch.engine_log());
    assert_eq!(
        submitted.len(),
        6,
        "expected 2 opening + 2 working + 2 closing orders: {submitted:?}"
    );
    let submitted_coids: BTreeSet<&str> = submitted.iter().map(|(id, _)| id.as_str()).collect();
    assert_eq!(
        submitted_coids.len(),
        6,
        "duplicate client_order_id: {submitted:?}"
    );
    assert!(submitted_coids.contains(open_syn_coid.as_str()));
    assert!(submitted_coids.contains(open_alt_coid.as_str()));
    for pid in &pos_ids {
        let closing_count = submitted
            .iter()
            .filter(|(_, line)| line.contains(&format!("tickbrew.closes={pid}")))
            .count();
        assert_eq!(
            closing_count, 1,
            "position {pid} must have exactly one closing order: {submitted:?}"
        );
    }

    assert_exact_commands(&scratch.command_log(), &[ID_A, ID_B, ID_C, ID_D, ID_E]);
    assert_eq!(second.stop(), Some(0), "{}", second.said());
    wait_until("no engine left", || scratch.engines().is_empty());
}

/// Proof 4: an engine taken back is killed; it is restarted with nothing doubled and lost state reported per
/// `docs/engine-reconnect.md`.
#[test]
fn a_taken_back_engine_killed_reports_lost_state_and_doubles_nothing() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let scratch = Scratch::flat();
    let mut first = scratch.ready();
    let addr1 = first.addr();
    let engine_1 = scratch.engine();
    let run_id_1 = first.run_id();

    submit(addr1, ID_A, json!({"order_type":"market"}));
    wait_order(addr1, ID_A, "filled");
    let positions = get(addr1, &format!("{SIM_1}/positions"))["positions"].clone();
    assert_eq!(positions.as_array().unwrap().len(), 1, "{positions}");
    let pos_id = positions[0]["position_id"].as_str().unwrap().to_owned();

    submit(addr1, ID_B, json!({"order_type":"limit","price":"90.00"}));
    wait_order(addr1, ID_B, "accepted");

    first.kill();
    assert!(pid_alive(engine_1));

    let mut second = scratch.ready();
    let addr2 = second.addr();
    second.wait_said("taking back");
    assert_eq!(scratch.engine(), engine_1);
    assert_eq!(second.run_id(), run_id_1);

    wait_order(addr2, ID_B, "accepted");
    let positions = get(addr2, &format!("{SIM_1}/positions"))["positions"].clone();
    assert_eq!(positions.as_array().unwrap().len(), 1, "{positions}");
    assert_eq!(positions[0]["position_id"], pos_id, "{positions}");
    assert_eq!(positions[0]["state"], "open", "{positions}");

    let mut orders_watch = Watch::open(addr2, &format!("{SIM_1}/orders"), ALICE);
    let mut positions_watch = Watch::open(addr2, &format!("{SIM_1}/positions"), ALICE);
    let mut link_watch = Watch::open(addr2, &format!("{SIM_1}/link"), ALICE);

    // Kill the taken-back engine.
    send_signal(engine_1, "-KILL");
    link_watch.lost_and_back();

    let engine_2 = scratch.engine();
    assert_ne!(engine_2, engine_1);
    let reconnected = second.wait_said("engine reconnected with a new run_id ");
    assert!(
        reconnected.contains(&format!("(previous {run_id_1})")),
        "{reconnected}"
    );
    let run_id_2 = reconnected
        .split("engine reconnected with a new run_id ")
        .nth(1)
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap();
    assert_ne!(run_id_2, run_id_1);

    let status = get(addr2, "/v1/ns/engine");
    assert_eq!(status["state"], "running", "{status}");
    assert_eq!(status["exits"][0]["status"], "unknown", "{status}");

    // Lost simulated order and position are reported with `engine_restarted` and leave the lists.
    let gone = |v: &Value| v["unknown_reason"] == "engine_restarted";
    let lost_order =
        orders_watch.until(|v| v["type"] == "order_update" && gone(&v["order"]))["order"].clone();
    assert_eq!(lost_order["command_id"], ID_B, "{lost_order}");
    assert_eq!(lost_order["state"], "unknown", "{lost_order}");

    let lost_pos = positions_watch.position(gone);
    assert_eq!(lost_pos["position_id"], pos_id, "{lost_pos}");
    assert_eq!(lost_pos["state"], "unknown", "{lost_pos}");

    assert!(
        get(addr2, &format!("{SIM_1}/orders"))["orders"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert!(
        get(addr2, &format!("{SIM_1}/positions"))["positions"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    // The lost order stays readable by its id as `unknown` with `engine_restarted`.
    let (code, kept) = http(
        addr2,
        "GET",
        &format!("{SIM_1}/orders/{ID_B}"),
        Some(ALICE),
        None,
    );
    assert_eq!(code, 200, "{kept}");
    assert_eq!(kept["order"]["state"], "unknown", "{kept}");
    assert_eq!(
        kept["order"]["unknown_reason"], "engine_restarted",
        "{kept}"
    );

    // New orders work cleanly on the restarted engine, with nothing doubled.
    submit(addr2, ID_C, json!({"order_type":"limit","price":"90.00"}));
    wait_order(addr2, ID_C, "accepted");
    orders_watch.order(ID_C, "accepted");
    let listed = get(addr2, &format!("{SIM_1}/orders"))["orders"].clone();
    assert_eq!(listed.as_array().unwrap().len(), 1, "{listed}");
    assert_eq!(listed[0]["command_id"], ID_C, "{listed}");

    assert_exact_commands(&scratch.command_log(), &[ID_A, ID_B, ID_C]);
    assert_eq!(second.stop(), Some(0), "{}", second.said());
    wait_until("no engine left", || scratch.engines().is_empty());
}
