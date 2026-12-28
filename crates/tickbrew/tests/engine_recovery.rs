//! S8: the whole of the reconnection, with the real engine and the simulator. Each case reads the lists, the
//! record by id, a watch open since before the failure and, at the end, the engine's command log.

#![cfg(target_os = "linux")]

mod common;

use std::{
    collections::HashMap,
    io::{BufRead, BufReader, Read, Write},
    net::{Shutdown, SocketAddr},
    os::unix::net::{UnixListener, UnixStream},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::{Duration, Instant, UNIX_EPOCH},
};

use common::{
    Frame, Frozen, ID_A, ID_B, ID_C, ID_D, SERIAL, Server, Ws, engine_child, send_signal,
};
use serde_json::{Value, json};

const ID_E: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0e";
const ID_F: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0f";
/// A second resting order, the submit and the cancel of it that are left in a frozen engine.
const RESTING_2: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b10";
const LATE_SUBMIT: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b11";
const LATE_CANCEL: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b12";
const SIM_1: &str = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001";
const SIM_2: &str = "/v1/ns/adapter/sim/TickBrew/sim/SIM-002";
const ALICE: &str = "dev-alice";
const BOB: &str = "dev-bob";
/// Longest wait for anything the Gateway or the engine is to do.
const LIMIT: Duration = Duration::from_secs(20);

fn wait_until(what: &str, mut pred: impl FnMut() -> bool) {
    let deadline = Instant::now() + LIMIT;
    while !pred() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// A watch kept open across the failure, with every frame it received.
struct Watch {
    ws: Ws,
    seen: Vec<Value>,
}

impl Watch {
    /// Opens a watch and, when it starts with a `snapshot`, waits for it.
    fn open(server: &Server, path: &str, token: &str) -> Self {
        let mut watch = Self {
            ws: server.ws(path, token),
            seen: Vec::new(),
        };
        if path.ends_with("orders") || path.ends_with("positions") {
            watch.until(|v| v["type"] == "snapshot");
        }
        watch
    }

    /// Reads frames until one satisfies `pred`.
    fn until(&mut self, pred: impl Fn(&Value) -> bool) -> Value {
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
    fn has_order(&mut self, command_id: &str, state: &str) -> Value {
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
    fn order(&mut self, command_id: &str, state: &str) -> Value {
        self.until(|v| {
            v["type"] == "order_update"
                && v["order"]["command_id"] == command_id
                && v["order"]["state"] == state
        })["order"]
            .clone()
    }

    /// The next position update that satisfies `pred`.
    fn position(&mut self, pred: impl Fn(&Value) -> bool) -> Value {
        self.until(|v| v["type"] == "position_update" && pred(&v["position"]))["position"].clone()
    }

    /// The account's link was lost and then taken back (a simulated account has no link: nulls).
    fn lost_and_back(&mut self) {
        self.until(|v| v["type"] == "link" && v["state"] == "unknown");
        self.until(|v| v["type"] == "link" && v["state"].is_null());
    }
}

fn list(server: &Server, account: &str, token: &str, what: &str) -> Vec<Value> {
    let (status, body) = server.get(&format!("{account}/{what}"), Some(token));
    assert_eq!(status, 200, "{body}");
    body[what].as_array().unwrap().clone()
}

fn record(server: &Server, account: &str, token: &str, command_id: &str) -> Value {
    let (status, body) = server.get(&format!("{account}/orders/{command_id}"), Some(token));
    assert_eq!(status, 200, "{body}");
    body["order"].clone()
}

/// Submits a `side` order of one SYN with `fields` once the engine link takes commands.
fn submit(server: &Server, account: &str, token: &str, id: &str, side: &str, fields: Value) {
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

fn wait_state(server: &Server, account: &str, token: &str, id: &str, state: &str) -> Value {
    let mut order = Value::Null;
    wait_until(&format!("order {id} {state}"), || {
        order = server.get(&format!("{account}/orders/{id}"), Some(token)).1["order"].clone();
        order["state"] == state
    });
    order
}

/// A market buy and a resting limit buy on `SIM-001`; returns them once filled and accepted, with the position.
fn position_and_resting_order(server: &Server) -> (Value, Value, Value) {
    submit(
        server,
        SIM_1,
        ALICE,
        ID_A,
        "buy",
        json!({"order_type":"market"}),
    );
    let filled = wait_state(server, SIM_1, ALICE, ID_A, "filled");
    submit(
        server,
        SIM_1,
        ALICE,
        ID_B,
        "buy",
        json!({"order_type":"limit","price":"99.00"}),
    );
    let resting = wait_state(server, SIM_1, ALICE, ID_B, "accepted");
    let mut positions = Vec::new();
    wait_until("the open position", || {
        positions = list(server, SIM_1, ALICE, "positions");
        positions.len() == 1 && positions[0]["state"] == "open"
    });
    (filled, resting, positions.remove(0))
}

/// The commands the engine read, one JSON object per line.
fn engine_lines(log: &Path) -> Vec<Value> {
    std::fs::read_to_string(log)
        .unwrap()
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// No `command_id` of a command that acts (submit, modify, close, keep side, cancel, settings change, panic
/// close) was read twice by the engine; each of `expected` was read once.
fn assert_no_command_twice(log: &Path, expected: &[&str]) {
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

/// `tickbrew engine` started by the test, not by `serve`; killed when dropped.
struct Engine {
    child: Child,
    dir: tempfile::TempDir,
}

impl Engine {
    fn start(script_text: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("script.txt");
        std::fs::write(&script, script_text).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
            .arg("engine")
            .arg("--socket")
            .arg(dir.path().join("engine.sock"))
            .arg("--script")
            .arg(format!("SYN={}", script.display()))
            .args(["--interval-ms", "100"])
            .arg("--command-log")
            .arg(dir.path().join("commands.ndjson"))
            .arg("--exit-on-stdin-eof")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn tickbrew engine");
        let engine = Self { child, dir };
        wait_until("the engine socket", || engine.socket().exists());
        engine
    }

    fn socket(&self) -> PathBuf {
        self.dir.path().join("engine.sock")
    }

    fn command_log(&self) -> PathBuf {
        self.dir.path().join("commands.ndjson")
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn gateway_for(socket: &Path) -> Server {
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
struct Proxy {
    allow: Arc<AtomicBool>,
    active: Arc<Mutex<Vec<UnixStream>>>,
}

impl Proxy {
    fn start(listen: &Path, target: PathBuf) -> Self {
        let listener = UnixListener::bind(listen).unwrap();
        let allow = Arc::new(AtomicBool::new(true));
        let active: Arc<Mutex<Vec<UnixStream>>> = Arc::default();
        let (allowed, streams) = (Arc::clone(&allow), Arc::clone(&active));
        std::thread::spawn(move || {
            for client in listener.incoming().map_while(Result::ok) {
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
                pipe(client.try_clone().unwrap(), server.try_clone().unwrap());
                pipe(server, client);
            }
        });
        Self { allow, active }
    }

    fn cut(&self) {
        self.allow.store(false, Ordering::SeqCst);
        for stream in self.active.lock().unwrap().drain(..) {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }

    fn restore(&self) {
        self.allow.store(true, Ordering::SeqCst);
    }
}

fn pipe(mut from: UnixStream, mut to: UnixStream) {
    std::thread::spawn(move || {
        let mut buf = [0u8; 4096];
        while let Ok(n) = from.read(&mut buf) {
            if n == 0 || to.write_all(&buf[..n]).is_err() {
                break;
            }
        }
        let _ = to.shutdown(Shutdown::Both);
    });
}

fn unix_ns() -> u64 {
    u64::try_from(UNIX_EPOCH.elapsed().unwrap().as_nanos()).unwrap()
}

#[test]
fn commands_left_in_a_frozen_engine_expire_and_only_the_cancel_acts() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let (_, resting, position) = position_and_resting_order(&server);
    submit(
        &server,
        SIM_1,
        ALICE,
        RESTING_2,
        "buy",
        json!({"order_type":"limit","price":"99.00"}),
    );
    wait_state(&server, SIM_1, ALICE, RESTING_2, "accepted");
    let settings_path = format!("{SIM_1}/settings");
    let (status, settings) = server.get(&settings_path, Some(ALICE));
    assert_eq!(status, 200, "{settings}");
    let confirm = &settings["settings"]["warnings_confirm"];
    let other = if confirm == "off" { "on" } else { "off" };

    let mut orders = Watch::open(&server, &format!("{SIM_1}/orders"), ALICE);
    let mut positions = Watch::open(&server, &format!("{SIM_1}/positions"), ALICE);
    let mut watched_settings = Watch::open(&server, &settings_path, ALICE);
    watched_settings.until(|v| v["type"] == "settings");
    let mut link = Watch::open(&server, &format!("{SIM_1}/link"), ALICE);

    let engine = engine_child(
        server.pid(),
        &server.dir.path().join("rt/engine.sock"),
        None,
        LIMIT,
    )
    .expect("the engine of serve");
    let frozen = Frozen::new(engine);
    let (status, body) = server.post(
        &format!("{SIM_1}/orders"),
        ALICE,
        &json!({"op":"submit","command_id":LATE_SUBMIT,"instrument":"cfd/SYN","side":"buy",
            "quantity":"1","order_type":"market"}),
    );
    assert_eq!(status, 202, "{body}");
    let (status, body) = server.post(
        &format!("{SIM_1}/orders/{RESTING_2}"),
        ALICE,
        &json!({"op":"cancel","command_id":LATE_CANCEL}),
    );
    assert_eq!(status, 202, "{body}");
    let panic = json!({"op":"panic_close","command_id":ID_D});
    let (set_reply, panic_reply, sent_by) = std::thread::scope(|scope| {
        let set = scope.spawn(|| {
            server.post(
                &settings_path,
                ALICE,
                &json!({"op":"set","command_id":ID_C,"settings":{"warnings_confirm":other}}),
            )
        });
        // The same panic close twice: one is taken and written to the engine, and only then can the other
        // be refused as in flight. That refusal bounds the time of the write, however late the threads run.
        let (tx, replies) = mpsc::channel();
        for tx in [tx.clone(), tx] {
            let (server, panic) = (&server, &panic);
            scope.spawn(move || tx.send(server.post(SIM_1, ALICE, panic)).unwrap());
        }
        let in_flight = replies.recv().unwrap();
        let sent_by = Instant::now();
        assert_eq!(in_flight.0, 409, "{}", in_flight.1);
        (set.join().unwrap(), replies.recv().unwrap(), sent_by)
    });
    assert_eq!(set_reply.0, 202, "{}", set_reply.1);
    assert_eq!(set_reply.1["state"], "unknown", "{}", set_reply.1);
    assert_eq!(panic_reply.0, 200, "{}", panic_reply.1);
    assert_eq!(panic_reply.1["complete"], false, "{}", panic_reply.1);
    link.until(|v| v["type"] == "link" && v["state"] == "unknown");
    // The panic close was written before `sent_by` and expires at most one idle timeout (10 s) after that;
    // the other limits are shorter (3 s and 5 s). The 500 ms cover the difference between the clock of this
    // wait and the one of the limits, not the threads.
    let expired = sent_by + Duration::from_millis(10_500);
    std::thread::sleep(expired.saturating_duration_since(Instant::now()));
    drop(frozen);

    // Live again by itself.
    link.until(|v| v["type"] == "link" && v["state"].is_null());
    positions.position(|p| p["state"] == "unknown");
    positions.position(|p| p["state"] == "open");
    orders.order(ID_B, "unknown");
    orders.order(ID_B, "accepted");
    let expired = "expired: the command expired before the engine started it";
    let refused = orders.has_order(LATE_SUBMIT, "refused");
    assert_eq!(refused["reason"], expired, "{refused}");
    assert_eq!(refused["client_order_id"], Value::Null, "{refused}");
    orders.has_order(RESTING_2, "canceled");

    // All waited in the socket, each with its limit except the cancel, which alone acted.
    let lines = engine_lines(&server.command_log());
    let line = |id: &str| {
        lines
            .iter()
            .find(|l| l["command_id"] == id)
            .unwrap_or_else(|| panic!("the engine never read {id}: {lines:?}"))
    };
    for id in [LATE_SUBMIT, ID_C, ID_D] {
        assert!(line(id)["expires_at"].is_u64(), "{id}: {lines:?}");
    }
    assert!(line(LATE_CANCEL).get("expires_at").is_none(), "{lines:?}");
    assert_eq!(
        server.get(&settings_path, Some(ALICE)),
        (200, settings.clone())
    );
    let now = list(&server, SIM_1, ALICE, "positions");
    assert_eq!(now.len(), 1, "{now:?}");
    assert_eq!(
        (
            &now[0]["position_id"],
            &now[0]["state"],
            &now[0]["quantity"]
        ),
        (&position["position_id"], &json!("open"), &json!("1"))
    );
    let listed = list(&server, SIM_1, ALICE, "orders");
    let states: Vec<_> = listed
        .iter()
        .map(|o| (o["command_id"].as_str(), o["state"].as_str()))
        .collect();
    assert_eq!(
        states,
        [
            (Some(ID_A), Some("filled")),
            (Some(ID_B), Some("accepted")),
            (Some(RESTING_2), Some("canceled")),
            (Some(LATE_SUBMIT), Some("refused")),
        ],
        "{listed:?}"
    );
    let refused = record(&server, SIM_1, ALICE, LATE_SUBMIT);
    assert_eq!(refused["state"], "refused", "{refused}");
    assert_eq!(refused["reason"], expired, "{refused}");
    assert_eq!(refused["client_order_id"], Value::Null, "{refused}");
    let canceled = record(&server, SIM_1, ALICE, RESTING_2);
    assert_eq!(canceled["state"], "canceled", "{canceled}");
    // The engine's `canceled` event went to the lost connection and a snapshot names no command, so the
    // cancel is settled by the end of its order and not reported as `applied`.
    assert_eq!(canceled["commands"][0]["state"], "superseded", "{canceled}");
    let order = record(&server, SIM_1, ALICE, ID_B);
    assert_eq!(order["state"], "accepted", "{order}");
    assert_eq!(order["client_order_id"], resting["client_order_id"]);

    // The answers already given stay.
    assert_eq!(server.post(SIM_1, ALICE, &panic), panic_reply);

    submit(
        &server,
        SIM_1,
        ALICE,
        ID_E,
        "buy",
        json!({"order_type":"market"}),
    );
    wait_state(&server, SIM_1, ALICE, ID_E, "filled");
    orders.order(ID_E, "filled");
    assert!(
        orders
            .seen
            .iter()
            .filter(|v| v["order"]["state"] == "canceled")
            .all(|v| v["order"]["command_id"] == RESTING_2),
        "{:?}",
        orders.seen
    );
    assert!(
        !positions
            .seen
            .iter()
            .any(|v| v["position"]["state"] == "closed"),
        "{:?}",
        positions.seen
    );
    assert!(
        !watched_settings
            .seen
            .iter()
            .any(|v| v["settings"]["warnings_confirm"] == other),
        "{:?}",
        watched_settings.seen
    );
    assert_no_command_twice(
        &server.command_log(),
        &[
            ID_A,
            ID_B,
            RESTING_2,
            LATE_SUBMIT,
            LATE_CANCEL,
            ID_C,
            ID_D,
            ID_E,
        ],
    );
}

#[test]
fn what_happened_while_nobody_listened_is_shown_as_it_ended() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // 100.00 for the setup, then below the stop and the limit.
    const HIGH: usize = 100;
    let started = Instant::now();
    let engine = Engine::start(&("100.00\n".repeat(HIGH) + &"98.00\n".repeat(2000)));
    let moved = Instant::now() + Duration::from_millis(100 * HIGH as u64);
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("proxy.sock");
    let proxy = Proxy::start(&socket, engine.socket());
    let server = gateway_for(&socket);

    submit(
        &server,
        SIM_1,
        ALICE,
        ID_A,
        "buy",
        json!({"order_type":"market"}),
    );
    wait_state(&server, SIM_1, ALICE, ID_A, "filled");
    submit(
        &server,
        SIM_1,
        ALICE,
        ID_B,
        "sell",
        json!({"order_type":"stop","trigger_price":"99.00"}),
    );
    wait_state(&server, SIM_1, ALICE, ID_B, "accepted");
    submit(
        &server,
        SIM_2,
        BOB,
        ID_C,
        "buy",
        json!({"order_type":"limit","price":"99.00"}),
    );
    wait_state(&server, SIM_2, BOB, ID_C, "accepted");
    let held = list(&server, SIM_1, ALICE, "positions");
    assert_eq!(held.len(), 1, "{held:?}");
    assert_eq!(held[0]["state"], "open", "{held:?}");
    assert!(list(&server, SIM_2, BOB, "positions").is_empty());

    let mut alice_orders = Watch::open(&server, &format!("{SIM_1}/orders"), ALICE);
    let mut alice_positions = Watch::open(&server, &format!("{SIM_1}/positions"), ALICE);
    let mut bob_orders = Watch::open(&server, &format!("{SIM_2}/orders"), BOB);
    let mut bob_positions = Watch::open(&server, &format!("{SIM_2}/positions"), BOB);

    proxy.cut();
    let cut_at = unix_ns();
    assert!(
        started.elapsed() < Duration::from_millis(100 * HIGH as u64),
        "the setup was too slow: the price may have moved before the cut"
    );
    alice_orders.order(ID_B, "unknown");
    alice_positions.position(|p| p["state"] == "unknown");
    bob_orders.order(ID_C, "unknown");
    // The script started no later than `moved - HIGH`; one second more for the fills.
    let done = moved + Duration::from_secs(1);
    std::thread::sleep(done.saturating_duration_since(Instant::now()));
    let restored_at = unix_ns();
    proxy.restore();

    let stop = alice_orders.order(ID_B, "filled");
    let limit = bob_orders.order(ID_C, "filled");
    let closed = alice_positions.position(|p| p["state"] == "closed");
    let opened = bob_positions.position(|p| p["state"] == "open");
    assert_eq!(closed["position_id"], held[0]["position_id"]);
    assert_eq!(closed["quantity"], "0");
    let closed_at = closed["ts_closed"].as_u64().unwrap();
    let opened_at = opened["ts_opened"].as_u64().unwrap();
    for at in [closed_at, opened_at] {
        assert!(
            cut_at < at && at < restored_at,
            "{cut_at} {at} {restored_at}"
        );
    }

    assert_eq!(record(&server, SIM_1, ALICE, ID_B)["state"], "filled");
    assert_eq!(record(&server, SIM_2, BOB, ID_C)["state"], "filled");
    assert_eq!(stop["filled_quantity"], "1");
    assert_eq!(limit["filled_quantity"], "1");
    assert_eq!(list(&server, SIM_1, ALICE, "positions"), [closed]);
    assert_eq!(list(&server, SIM_2, BOB, "positions"), [opened]);
    assert_eq!(list(&server, SIM_1, ALICE, "orders").len(), 2);
    assert_eq!(list(&server, SIM_2, BOB, "orders").len(), 1);
    assert_no_command_twice(&engine.command_log(), &[ID_A, ID_B, ID_C]);
}

/// Kills the engine that `serve` started and waits for the one it starts in its place.
fn kill_engine(server: &Server) {
    let socket = server.dir.path().join("rt/engine.sock");
    let first = engine_child(server.pid(), &socket, None, LIMIT).expect("the engine of serve");
    send_signal(first, "-KILL");
    engine_child(server.pid(), &socket, Some(first), LIMIT).expect("a new engine");
}

#[test]
fn a_killed_simulated_engine_leaves_its_order_and_position_as_gone() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let (_, _, position) = position_and_resting_order(&server);
    let mut orders = Watch::open(&server, &format!("{SIM_1}/orders"), ALICE);
    let mut positions = Watch::open(&server, &format!("{SIM_1}/positions"), ALICE);
    let mut link = Watch::open(&server, &format!("{SIM_1}/link"), ALICE);

    kill_engine(&server);
    link.lost_and_back();

    let gone = |v: &Value| v["unknown_reason"] == "engine_restarted";
    let order = orders.until(|v| v["type"] == "order_update" && gone(&v["order"]))["order"].clone();
    assert_eq!(order["command_id"], ID_B);
    assert_eq!(order["state"], "unknown");
    let last = positions.position(gone);
    assert_eq!(last["position_id"], position["position_id"]);
    assert_eq!(last["state"], "unknown");

    let listed = list(&server, SIM_1, ALICE, "orders");
    assert!(
        !listed.iter().any(|o| o["command_id"] == ID_B),
        "{listed:?}"
    );
    assert!(list(&server, SIM_1, ALICE, "positions").is_empty());
    let kept = record(&server, SIM_1, ALICE, ID_B);
    assert_eq!(kept["state"], "unknown", "{kept}");
    assert_eq!(kept["unknown_reason"], "engine_restarted", "{kept}");

    submit(
        &server,
        SIM_1,
        ALICE,
        ID_F,
        "buy",
        json!({"order_type":"limit","price":"99.00"}),
    );
    wait_state(&server, SIM_1, ALICE, ID_F, "accepted");
    orders.order(ID_F, "accepted");
    assert_no_command_twice(&server.command_log(), &[ID_A, ID_B, ID_F]);
}

/// One RESP command; returns the reply's elements (arrays are flattened).
fn resp(addr: &str, args: &[&str]) -> Vec<String> {
    let mut stream = std::net::TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut cmd = format!("*{}\r\n", args.len());
    for a in args {
        cmd.push_str(&format!("${}\r\n{a}\r\n", a.len()));
    }
    stream.write_all(cmd.as_bytes()).unwrap();
    let mut reader = BufReader::new(stream);
    let mut line = || {
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        line.trim_end().to_owned()
    };
    let head = line();
    assert!(
        !head.is_empty() && !head.starts_with('-'),
        "{addr}: {head:?} to {args:?}"
    );
    match head.strip_prefix('*') {
        Some(count) => (0..count.parse::<usize>().unwrap())
            .map(|_| {
                line();
                line()
            })
            .collect(),
        None => vec![head],
    }
}

/// Deletes the engine's keys when dropped; declared before the engine so it is killed first.
struct Keys<'a>(&'a str);

const PATTERN: &str = "trader-TICKBREW-001*";

impl Drop for Keys<'_> {
    fn drop(&mut self) {
        for key in resp(self.0, &["KEYS", PATTERN]) {
            resp(self.0, &["DEL", &key]);
        }
    }
}

#[test]
#[ignore = "requires an empty Valkey server; set TICKBREW_TEST_VALKEY=host:port and run with --ignored"]
fn a_killed_engine_with_a_cache_database_brings_back_its_order_and_position() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let addr = std::env::var("TICKBREW_TEST_VALKEY")
        .expect("set TICKBREW_TEST_VALKEY=host:port to run against a Valkey server");
    let (host, port) = addr.rsplit_once(':').expect("host:port");
    assert!(
        resp(&addr, &["KEYS", PATTERN]).is_empty(),
        "{addr} already holds {PATTERN} keys; use an empty database"
    );
    let _keys = Keys(&addr);

    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("gateway.json");
    std::fs::write(
        &config,
        format!(
            r#"{{"users":[{{"name":"alice","token":"{ALICE}"}}],
                "accounts":[{{"id":"SIM-001","owner":"alice","currency":"USD","starting_balance":"1000000"}}],
                "instruments":[{{"symbol":"SYN","tick_size":"0.25","size_increment":"1","quote_currency":"USD",
                    "start_price":"100.00","top_size":"10"}}],
                "cache_database":{{"type":"redis","host":"{host}","port":{port}}}}}"#
        ),
    )
    .unwrap();
    let script = dir.path().join("script.txt");
    std::fs::write(&script, "100.00\n".repeat(2000)).unwrap();
    let log = dir.path().join("commands.ndjson");
    let mut args = vec!["--config".to_owned(), config.to_str().unwrap().to_owned()];
    for a in [
        "--script",
        &format!("SYN={}", script.display()),
        "--interval-ms",
        "100",
        "--command-log",
        log.to_str().unwrap(),
    ] {
        args.extend(["--engine-arg".to_owned(), a.to_owned()]);
    }
    let server = Server::start_in(dir, &args);

    let (filled, resting, position) = position_and_resting_order(&server);
    let mut orders = Watch::open(&server, &format!("{SIM_1}/orders"), ALICE);
    let mut positions = Watch::open(&server, &format!("{SIM_1}/positions"), ALICE);
    let mut link = Watch::open(&server, &format!("{SIM_1}/link"), ALICE);
    // The cache adapter writes behind: kill only once both orders and the position are stored.
    wait_until("the records in the cache database", || {
        let keys = resp(&addr, &["KEYS", PATTERN]);
        let stored = |order: &Value| {
            let id = order["client_order_id"].as_str().unwrap();
            keys.iter()
                .any(|k| k.contains(":orders:") && k.ends_with(id))
        };
        stored(&filled) && stored(&resting) && keys.iter().any(|k| k.contains(":positions:"))
    });

    kill_engine(&server);
    link.lost_and_back();

    orders.order(ID_B, "unknown");
    let order = orders.order(ID_B, "accepted");
    assert_eq!(order["client_order_id"], resting["client_order_id"]);
    positions.position(|p| p["state"] == "unknown");
    let back = positions.position(|p| p["state"] == "open");
    assert_eq!(back["position_id"], position["position_id"]);
    assert_eq!(back["quantity"], "1");

    let now = list(&server, SIM_1, ALICE, "positions");
    assert_eq!(now.len(), 1, "{now:?}");
    assert_eq!(
        (
            &now[0]["position_id"],
            &now[0]["state"],
            &now[0]["quantity"]
        ),
        (&position["position_id"], &json!("open"), &json!("1"))
    );
    let listed = list(&server, SIM_1, ALICE, "orders");
    assert_eq!(listed.len(), 2, "{listed:?}");
    assert_eq!(record(&server, SIM_1, ALICE, ID_B)["state"], "accepted");
    assert_eq!(record(&server, SIM_1, ALICE, ID_A)["state"], "filled");
    for watch in [&orders, &positions] {
        assert!(
            !watch
                .seen
                .iter()
                .any(|v| v.to_string().contains("engine_restarted")),
            "{:?}",
            watch.seen
        );
    }
    assert_no_command_twice(&log, &[ID_A, ID_B]);
}

/// A second `serve --no-spawn-engine`. It does not listen until it has the engine link, so it is returned as
/// its process and the lines it prints: `busy` once the engine refused it, `listening` once it serves.
struct Waiting {
    child: Option<Child>,
    dir: Option<tempfile::TempDir>,
    busy: mpsc::Receiver<()>,
    listening: mpsc::Receiver<SocketAddr>,
}

impl Waiting {
    fn start(socket: &Path) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
            .arg("serve")
            .args(["--listen", "127.0.0.1:0", "--no-spawn-engine"])
            .arg("--runtime-dir")
            .arg(dir.path().join("rt"))
            .arg("--engine-socket")
            .arg(socket)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn tickbrew serve");
        let stderr = BufReader::new(child.stderr.take().unwrap());
        let (busy_tx, busy) = mpsc::channel();
        std::thread::spawn(move || {
            for line in stderr.lines().map_while(Result::ok) {
                if line.contains("Busy") {
                    let _ = busy_tx.send(());
                }
            }
        });
        let stdout = BufReader::new(child.stdout.take().unwrap());
        let (listening_tx, listening) = mpsc::channel();
        std::thread::spawn(move || {
            for line in stdout.lines().map_while(Result::ok) {
                if let Some(addr) = line.strip_prefix("tickbrew: listening on http://") {
                    let _ = listening_tx.send(addr.parse().unwrap());
                }
            }
        });
        Self {
            child: Some(child),
            dir: Some(dir),
            busy,
            listening,
        }
    }

    fn serving(mut self) -> Server {
        let addr = self
            .listening
            .recv_timeout(LIMIT)
            .expect("it takes the link");
        Server {
            child: self.child.take().unwrap(),
            addr,
            dir: self.dir.take().unwrap(),
        }
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

#[test]
fn a_second_gateway_waits_and_takes_the_link_when_the_first_ends() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = Engine::start(&"100.00\n".repeat(2000));
    let mut first = gateway_for(&engine.socket());
    let (_, resting, position) = position_and_resting_order(&first);
    let mut first_orders = Watch::open(&first, &format!("{SIM_1}/orders"), ALICE);

    let waiting = Waiting::start(&engine.socket());
    waiting.busy.recv_timeout(LIMIT).expect("refused as busy");
    assert!(
        waiting.listening.try_recv().is_err(),
        "it serves without the link"
    );
    // The first one keeps the link while the second one retries.
    submit(
        &first,
        SIM_1,
        ALICE,
        ID_C,
        "buy",
        json!({"order_type":"limit","price":"99.00"}),
    );
    wait_state(&first, SIM_1, ALICE, ID_C, "accepted");
    first_orders.order(ID_C, "accepted");

    first.terminate();
    let second = waiting.serving();

    let mut orders = Watch::open(&second, &format!("{SIM_1}/orders"), ALICE);
    let positions = Watch::open(&second, &format!("{SIM_1}/positions"), ALICE);
    for id in [ID_B, ID_C] {
        wait_state(&second, SIM_1, ALICE, id, "accepted");
    }
    assert_eq!(
        record(&second, SIM_1, ALICE, ID_B)["client_order_id"],
        resting["client_order_id"]
    );
    let now = list(&second, SIM_1, ALICE, "positions");
    assert_eq!(now.len(), 1, "{now:?}");
    assert_eq!(
        (
            &now[0]["position_id"],
            &now[0]["state"],
            &now[0]["quantity"]
        ),
        (&position["position_id"], &json!("open"), &json!("1"))
    );
    let listed = list(&second, SIM_1, ALICE, "orders");
    for id in [ID_B, ID_C] {
        assert!(listed.iter().any(|o| o["command_id"] == id), "{listed:?}");
    }
    assert_eq!(orders.seen[0]["orders"], json!(listed));
    assert_eq!(positions.seen[0]["positions"], json!(now));
    submit(
        &second,
        SIM_1,
        ALICE,
        ID_D,
        "buy",
        json!({"order_type":"limit","price":"99.00"}),
    );
    wait_state(&second, SIM_1, ALICE, ID_D, "accepted");
    orders.order(ID_D, "accepted");
    assert_no_command_twice(&engine.command_log(), &[ID_A, ID_B, ID_C, ID_D]);
}
