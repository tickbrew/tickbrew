//! S3-S6: the link cut again and again, a netting account after an engine restart, watches opened during a
//! loss, `engine:/` rights and refusals, and what ends while nobody listens.

#![cfg(target_os = "linux")]

mod common;

use std::{
    collections::{BTreeMap, HashMap},
    io::{BufRead, BufReader, Write},
    os::unix::net::{UnixListener, UnixStream},
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};

use common::*;
use serde_json::{Value, json};

fn sleep_ms(ms: u64) {
    std::thread::sleep(Duration::from_millis(ms));
}

fn id(n: u32) -> String {
    format!("0b9c3f2e-5d4a-4e1b-9c7a-{n:012x}")
}

fn orders(server: &Server) -> Vec<Value> {
    list(server, SIM_1, ALICE, "orders")
}

fn states(server: &Server) -> BTreeMap<String, String> {
    orders(server)
        .iter()
        .map(|o| {
            (
                o["command_id"].as_str().unwrap().to_owned(),
                o["state"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

/// How many commands the engine has read.
fn read_count(log: &Path) -> usize {
    lines_in(log)
}

fn wait_read(log: &Path, after: usize, what: &str, pred: impl Fn(&Value) -> bool) {
    wait_until(what, || engine_lines(log).iter().skip(after).any(&pred));
}

/// Sets the flag when dropped, also when an assertion fails, so that the thread reading it ends.
struct SetOnDrop<'a>(&'a AtomicBool);

impl Drop for SetOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Whether the engine says it is done with `command_id`, asked by the test on a connection of its own. The
/// engine takes one client at a time, so the Gateway has to be cut off.
fn engine_done(socket: &Path, account: &str, command_id: &str) -> bool {
    let Ok(mut stream) = UnixStream::connect(socket) else {
        return false;
    };
    stream.set_read_timeout(Some(LIMIT)).unwrap();
    let query = json!({"v":1,"type":"query_command","command_id":command_id,"account":account});
    if writeln!(stream, "{query}").is_err() {
        return false;
    }
    for line in BufReader::new(stream).lines() {
        let Ok(line) = line else { break };
        let line: Value = serde_json::from_str(&line).unwrap();
        if line["type"] == "command_status" && line["command_id"] == command_id {
            return line["state"] == "done";
        }
    }
    false
}

/// The commands sent: id -> (kind, HTTP status, target of a cancel or a modify).
type Sent = BTreeMap<String, (&'static str, u16, String)>;

/// What is inconsistent between the commands sent, what the engine read and what the Gateway tells.
fn inconsistencies(server: &Server, log: &Path, sent: &Sent) -> Vec<String> {
    let mut read: HashMap<String, usize> = HashMap::new();
    for l in engine_lines(log) {
        if matches!(
            l["type"].as_str(),
            Some("submit_order" | "cancel_order" | "modify_order")
        ) {
            *read
                .entry(l["command_id"].as_str().unwrap().to_owned())
                .or_default() += 1;
        }
    }
    let listed: HashMap<String, Value> = orders(server)
        .into_iter()
        .map(|o| (o["command_id"].as_str().unwrap().to_owned(), o))
        .collect();
    let mut bad = Vec::new();
    let mut filled = 0;
    for (cmd, (op, status, target)) in sent {
        let n = read.get(cmd).copied().unwrap_or(0);
        if n > 1 {
            bad.push(format!("{cmd} {op} read {n} times"));
        }
        let answers: &[u16] = if target.is_empty() {
            &[202, 503]
        } else {
            &[202, 409, 503]
        };
        if !answers.contains(status) {
            bad.push(format!("{cmd} {op} answered {status}"));
        }
        if *status != 202 {
            if n != 0 {
                bad.push(format!(
                    "{cmd} {op} answered {status} and reached the engine"
                ));
            }
            continue;
        }
        let expired = |reason: &Value| reason.as_str().is_some_and(|r| r.starts_with("expired:"));
        if target.is_empty() {
            let order = listed.get(cmd).cloned().unwrap_or_default();
            match order["state"].as_str() {
                Some("filled") if n == 1 && *op == "market" => filled += 1,
                Some("accepted" | "canceled") if n == 1 && *op == "limit" => {}
                Some("refused") if n == 0 && order["reason"] == "not_received" => {}
                // Read after its deadline, on a slow machine.
                Some("refused") if n == 1 && expired(&order["reason"]) => {}
                _ => bad.push(format!("{cmd} {op} ends {order}, read {n}")),
            }
        } else {
            let order = listed.get(target).cloned().unwrap_or_default();
            let command = order["commands"]
                .as_array()
                .and_then(|c| c.iter().find(|c| c["command_id"] == *cmd))
                .cloned()
                .unwrap_or_default();
            let state = command["state"].as_str().unwrap_or("?");
            let order_state = order["state"].as_str().unwrap_or("?");
            let ended = matches!(order_state, "filled" | "canceled" | "refused" | "expired");
            let ok = match (*op, n) {
                // The order never existed in the engine.
                _ if order_state == "refused" => matches!(state, "refused" | "superseded"),
                // Lost on the way: nobody can tell while the order works, and it was not sent again.
                (_, 0) => (state == "unknown" && !ended) || (state == "superseded" && ended),
                ("cancel", _) => {
                    order_state == "canceled" && matches!(state, "applied" | "superseded")
                }
                _ => match state {
                    "applied" => true,
                    "unknown" => !ended,
                    "superseded" => ended,
                    "refused" => expired(&command["reason"]),
                    _ => false,
                },
            };
            if !ok {
                bad.push(format!("{cmd} {op} {state}, read {n}: {order}"));
            }
        }
    }
    let held: usize = list(server, SIM_1, ALICE, "positions")
        .iter()
        .filter(|p| p["state"] == "open")
        .map(|p| p["quantity"].as_str().unwrap().parse::<usize>().unwrap())
        .sum();
    if held != filled {
        bad.push(format!("positions hold {held}, {filled} orders filled"));
    }
    bad
}

#[test]
fn link_cut_again_and_again_sends_no_command_twice_and_ends_every_record() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = Engine::start(&"100.00\n".repeat(20000));
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("proxy.sock");
    let proxy = Proxy::start(&socket, engine.socket());
    let server = gateway_for(&socket);
    let log = engine.command_log();
    let stop = AtomicBool::new(false);

    let sent: Sent = std::thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let mut sent = Sent::new();
            let mut resting: Vec<String> = Vec::new();
            let mut n = 1u32;
            while !stop.load(Ordering::SeqCst) {
                let cmd = id(n);
                if n % 7 == 3 && !resting.is_empty() {
                    let target = resting.remove(0);
                    let (op, body) = if n.is_multiple_of(2) {
                        ("cancel", json!({"op":"cancel","command_id":cmd}))
                    } else {
                        (
                            "modify",
                            json!({"op":"modify","command_id":cmd,"price":"98.00"}),
                        )
                    };
                    let (status, _) =
                        server.post(&format!("{SIM_1}/orders/{target}"), ALICE, &body);
                    sent.insert(cmd, (op, status, target));
                } else {
                    let market = n.is_multiple_of(5);
                    let body = if market {
                        json!({"op":"submit","command_id":cmd,"instrument":"cfd/SYN","side":"buy",
                            "quantity":"1","order_type":"market"})
                    } else {
                        json!({"op":"submit","command_id":cmd,"instrument":"cfd/SYN","side":"buy",
                            "quantity":"1","order_type":"limit","price":"99.00"})
                    };
                    let (status, _) = server.post(&format!("{SIM_1}/orders"), ALICE, &body);
                    if status == 202 && !market {
                        resting.push(cmd.clone());
                    }
                    let kind = if market { "market" } else { "limit" };
                    sent.insert(cmd, (kind, status, String::new()));
                }
                n += 1;
                sleep_ms(15);
            }
            sent
        });
        let _stop = SetOnDrop(&stop);
        // A submit is taken only over a live link; a `query_command` is also read before that. A submit of a
        // severed connection may still be unread by the engine, so wait first for the `hello` of the present
        // one: the engine has read all of the earlier ones by then.
        let linked = || {
            wait_until("the engine's hello", || proxy.greeted());
            wait_read(&log, read_count(&log), "a submit read", |l| {
                l["type"] == "submit_order"
            });
        };

        // Cuts in time: a few in a few seconds.
        linked();
        for down in [30, 200, 80, 300] {
            proxy.cut();
            sleep_ms(down);
            proxy.restore();
            linked();
            sleep_ms(200);
        }
        // Mute: the engine reads a market order and nothing comes back; then the link is cut, and the
        // replay and the answers are cut too after `budget` bytes.
        for budget in [0, 700, 4_000, 25_000] {
            linked();
            proxy.mute.store(true, Ordering::SeqCst);
            wait_read(&log, read_count(&log), "a market order read", |l| {
                l["type"] == "submit_order" && l["order_type"] == "market"
            });
            proxy.cut();
            proxy.mute.store(false, Ordering::SeqCst);
            let severed = proxy.severed.load(Ordering::SeqCst);
            proxy.budget.store(budget, Ordering::SeqCst);
            proxy.restore();
            if budget != 0 {
                wait_until("the budget spent", || {
                    proxy.severed.load(Ordering::SeqCst) > severed
                });
                proxy.budget.store(0, Ordering::SeqCst);
                // A reconnect before that store keeps the old budget and would be severed while muted.
                proxy.drop_all();
            }
        }
        // Cuts in bytes: mid hello, mid replay, mid answers.
        for budget in [300, 900, 2_000, 5_000, 9_000] {
            let severed = proxy.severed.load(Ordering::SeqCst);
            proxy.budget.store(budget, Ordering::SeqCst);
            proxy.drop_all();
            wait_until("a connection severed", || {
                proxy.severed.load(Ordering::SeqCst) > severed
            });
        }
        proxy.budget.store(0, Ordering::SeqCst);
        proxy.drop_all();
        linked();
        stop.store(true, Ordering::SeqCst);
        worker.join().unwrap()
    });

    let mut bad = Vec::new();
    let deadline = Instant::now() + LIMIT;
    loop {
        bad.clear();
        bad.extend(inconsistencies(&server, &log, &sent));
        if bad.is_empty() || Instant::now() >= deadline {
            break;
        }
        sleep_ms(200);
    }
    assert!(
        bad.is_empty(),
        "{} inconsistencies, first: {:?}",
        bad.len(),
        &bad[..bad.len().min(8)]
    );
    assert!(
        engine_lines(&log)
            .iter()
            .any(|l| l["type"] == "query_command"),
        "no command was asked about"
    );
    // A second Gateway, started afresh on the same engine, tells the same states.
    let told = states(&server);
    let mut first = server;
    first.terminate();
    let second = gateway_for(&engine.socket());
    wait_until("the second Gateway to hold the open orders", || {
        let now = states(&second);
        told.iter()
            .filter(|(_, state)| *state == "accepted")
            .all(|(id, _)| now.contains_key(id))
    });
    for (id, state) in states(&second) {
        assert_eq!(told.get(&id), Some(&state), "{id}");
    }
}

const CONFIG: &str = r#"{
  "users":[{"name":"alice","token":"dev-alice"},{"name":"ops","token":"tok-ops"}],
  "administrators":["ops"],
  "accounts":[{"id":"SIM-001","owner":"alice","oms":"netting","currency":"USD","starting_balance":"1000000"}],
  "instruments":[{"symbol":"SYN","tick_size":"0.25","size_increment":"1","quote_currency":"USD",
     "start_price":"100.00","top_size":"10"}]
}"#;

fn engine_of(server: &Server, exclude: Option<u32>) -> u32 {
    engine_child(
        server.pid(),
        &server.dir.path().join("rt/engine.sock"),
        exclude,
        LIMIT,
    )
    .expect("engine of serve")
}

fn frame(ws: &mut Ws) -> Value {
    match ws.next(LIMIT) {
        Frame::Json(v) => v,
        other => panic!("watch got {other:?}"),
    }
}

fn cli(server: &Server, token: Option<&str>, args: &[&str]) -> (i32, String) {
    let out = tickbrew_cli(server.addr, token, args);
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.code().unwrap_or(-1), text)
}

#[test]
fn a_restarted_engine_is_told_to_watches_opened_in_the_loss_and_only_an_administrator_starts_it() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::configured(CONFIG, &"100.00\n".repeat(20000));
    let order = |n: u32, side: &str, fields: Value| {
        submit(&server, SIM_1, ALICE, &id(n), side, fields);
    };
    let state = |n: u32| {
        server
            .get(&format!("{SIM_1}/orders/{}", id(n)), Some(ALICE))
            .1["order"]
            .clone()
    };
    order(1, "buy", json!({"quantity":"2","order_type":"market"}));
    wait_until("filled", || state(1)["state"] == "filled");
    order(
        2,
        "sell",
        json!({"order_type":"stop","trigger_price":"90.00"}),
    );
    wait_until("accepted", || state(2)["state"] == "accepted");
    let positions =
        || server.get(&format!("{SIM_1}/positions"), Some(ALICE)).1["positions"].clone();
    wait_until("position", || {
        positions().as_array().is_some_and(|p| !p.is_empty())
    });

    // Rights of engine:/ are checked before the body is read.
    let raw = |token: Option<&str>, body: &str| {
        http(server.addr, "POST", "/v1/ns/engine", token, Some(body))
    };
    for (token, body, status) in [
        (None, "{\"op\":\"start\"}", 401),
        (None, "nonsense", 401),
        (Some(ALICE), "{\"op\":\"start\"}", 403),
        (Some(ALICE), "nonsense", 403),
        (Some(ALICE), "{\"op\":\"grant\"}", 403),
        (Some("tok-ops"), "nonsense", 400),
        (Some("tok-ops"), "{\"op\":\"start\"}", 409),
        (Some("tok-ops"), "{\"op\":\"start\",\"x\":1}", 400),
    ] {
        let reply = raw(token, body);
        assert_eq!(reply.0, status, "{token:?} {body}: {}", reply.1);
    }
    let (status, read) = server.get("/v1/ns/engine", Some(ALICE));
    assert_eq!(status, 200, "{read}");
    assert_eq!(
        (&read["state"], &read["can_start"]),
        (&json!("running"), &json!(false))
    );
    assert_eq!(server.get("/v1/ns/engine", None).0, 401);
    assert_eq!(cli(&server, Some(ALICE), &["engine-status"]).0, 0);
    for (token, args, cause) in [
        (None, "engine-status", "unauthenticated"),
        (Some(ALICE), "engine-start", "forbidden"),
        (Some("tok-ops"), "engine-start", "engine is already running"),
    ] {
        let (code, text) = cli(&server, token, &[args]);
        assert_eq!(code, 3, "{args}: {text}");
        assert!(text.contains(cause), "{args}: {text}");
    }

    // A foreign listener takes the socket before the engine is killed, so the restart cannot win it; a
    // start is asked for during the wait.
    let socket = server.dir.path().join("rt/engine.sock");
    let first = engine_of(&server, None);
    let mut early = Watch::open(server.addr, &format!("{SIM_1}/orders"), ALICE);
    std::fs::remove_file(&socket).unwrap();
    let foreign = UnixListener::bind(&socket).unwrap();
    send_signal(first, "-KILL");
    let engine_state = || server.get("/v1/ns/engine", Some("tok-ops")).1;
    wait_until("the restart under way", || {
        engine_state()["state"] == "starting"
    });
    let during_wait = raw(Some("tok-ops"), "{\"op\":\"start\"}");
    assert_eq!(during_wait.0, 409, "{}", during_wait.1);
    let refusal = &during_wait.1;
    assert!(
        refusal["error"]["message"]
            .as_str()
            .is_some_and(|m| m.contains("starting")),
        "{refusal}"
    );
    // Watches opened during the loss.
    wait_until("the link lost", || {
        server.get(&format!("{SIM_1}/link"), Some(ALICE)).1["state"] == "unknown"
    });
    let mut link = server.ws(&format!("{SIM_1}/link"), ALICE);
    assert_eq!(frame(&mut link)["state"], "unknown");
    let mut during = Watch::open(server.addr, &format!("{SIM_1}/orders"), ALICE);
    assert_eq!(
        during.seen[0]["orders"][1]["state"], "unknown",
        "{:?}",
        during.seen
    );
    wait_until("stopped", || engine_state()["state"] == "stopped");
    let stopped = engine_state();
    assert_eq!(stopped["can_start"], true, "{stopped}");
    assert_eq!(stopped["exits"].as_array().unwrap().len(), 1, "{stopped}");
    assert_eq!(
        stopped["cause"], "another engine is listening on the engine socket",
        "{stopped}"
    );
    let with_foreign = raw(Some("tok-ops"), "{\"op\":\"start\"}");
    assert_eq!(with_foreign.0, 409, "{}", with_foreign.1);
    assert_eq!(server.submit(ALICE, "SIM-001", &id(50), "99.00").0, 503);
    drop(foreign);
    std::fs::remove_file(&socket).unwrap();
    let codes: Vec<(u16, Value)> = std::thread::scope(|s| {
        let calls: Vec<_> = (0..6)
            .map(|_| s.spawn(|| raw(Some("tok-ops"), "{\"op\":\"start\"}")))
            .collect();
        calls.into_iter().map(|c| c.join().unwrap()).collect()
    });
    assert_eq!(codes.iter().filter(|c| c.0 == 200).count(), 1, "{codes:?}");
    assert_eq!(codes.iter().filter(|c| c.0 == 409).count(), 5, "{codes:?}");
    engine_of(&server, Some(first));
    let back = frame(&mut link);
    assert!(back["state"].is_null(), "{back}");
    for watch in [&mut early, &mut during] {
        watch.until(|v| {
            v["order"]["command_id"] == id(2) && v["order"]["unknown_reason"] == "engine_restarted"
        });
        let snapshot = watch.until(|v| v["type"] == "snapshot");
        assert!(
            !snapshot["orders"]
                .as_array()
                .unwrap()
                .iter()
                .any(|o| o["command_id"] == id(2)),
            "{snapshot}"
        );
    }
    // The Gateway may be linked while the supervisor has not yet seen the engine listen.
    wait_until("engine running", || engine_state()["state"] == "running");
    assert!(!states(&server).contains_key(&id(2)));
    let gone = state(2);
    assert_eq!(
        (&gone["state"], &gone["unknown_reason"]),
        (&json!("unknown"), &json!("engine_restarted")),
        "{gone}"
    );
    let running = engine_state();
    assert_eq!(running["exits"], json!([]), "{running}");
    assert_eq!(positions(), json!([]));
    order(3, "buy", json!({"order_type":"market"}));
    wait_until("new order filled", || state(3)["state"] == "filled");
    wait_until("new position", || {
        positions().as_array().is_some_and(|p| !p.is_empty())
    });
}

#[test]
fn a_restarted_netting_account_empties_its_watch_and_engine_commands_report_no_server() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::configured(
        &CONFIG.replace(r#""oms":"netting""#, r#""oms":"hedging""#),
        &"100.00\n".repeat(20000),
    );
    let (status, body) = server.post(
        &format!("{SIM_1}/settings"),
        ALICE,
        &json!({"op":"set","command_id":id(900),"settings":{"position_mode":"netting"}}),
    );
    assert_eq!(status, 200, "{body}");
    let order = json!({"op":"submit","command_id":id(901),"instrument":"cfd/SYN","side":"buy",
        "quantity":"2","order_type":"market"});
    wait_until("submit", || {
        server.post(&format!("{SIM_1}/orders"), ALICE, &order).0 == 202
    });
    let positions =
        || server.get(&format!("{SIM_1}/positions"), Some(ALICE)).1["positions"].clone();
    wait_until("position", || {
        positions().as_array().is_some_and(|p| !p.is_empty())
    });
    let mut watch = Watch::open(server.addr, &format!("{SIM_1}/positions"), ALICE);
    send_signal(engine_of(&server, None), "-KILL");
    watch.position(|p| p["state"] == "unknown" && p["unknown_reason"] == "engine_link_lost");
    watch.position(|p| p["state"] == "unknown" && p["unknown_reason"] == "engine_restarted");
    watch.until(|v| v["type"] == "snapshot" && v["positions"] == json!([]));
    assert_eq!(positions(), json!([]));
    for (command, extra) in [
        ("engine-status", "cannot connect"),
        ("engine-start", "nothing was sent"),
    ] {
        let args = [command, "--server", "http://127.0.0.1:1"];
        let (code, text) = cli(&server, Some("tok-ops"), &args);
        assert_eq!(code, 4, "{command}: {text}");
        assert!(text.contains(extra), "{command}: {text}");
    }
}

/// What ends while nobody listens is told by `query_command`: crossed stops held locally (netting position
/// mode), crossed venue stops with their rejection and conversion, a netting reversal and a close.
#[test]
fn crossed_stops_a_reversal_and_a_close_are_told_after_the_cut() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // An engine and a Gateway of two accounts: a hedging one, so that `position_mode = netting` makes plans
    // and holds stops locally, and a netting one, whose stops go to the venue.
    let dir = tempfile::tempdir().unwrap();
    let mut whole: Value = serde_json::from_str(CONFIG).unwrap();
    whole["accounts"][0]["oms"] = json!("hedging");
    let mut venue = whole["accounts"][0].clone();
    venue["id"] = json!("SIM-002");
    venue["oms"] = json!("netting");
    whole["accounts"].as_array_mut().unwrap().push(venue);
    let gateway_config = dir.path().join("gateway.json");
    std::fs::write(&gateway_config, whole.to_string()).unwrap();
    let engine_config = dir.path().join("engine-config.json");
    let mut part = json!({"accounts":whole["accounts"],"instruments":whole["instruments"]});
    for account in part["accounts"].as_array_mut().unwrap() {
        account.as_object_mut().unwrap().remove("owner");
    }
    std::fs::write(&engine_config, part.to_string()).unwrap();
    let engine = Engine::start_with(&"100.00\n".repeat(20000), Some(&engine_config));
    let log = engine.command_log();
    let socket = dir.path().join("proxy.sock");
    let proxy = Proxy::start(&socket, engine.socket());
    let server = Server::start_in(
        tempfile::tempdir().unwrap(),
        &[
            "--no-spawn-engine".into(),
            "--engine-socket".into(),
            socket.to_str().unwrap().into(),
            "--config".into(),
            gateway_config.to_str().unwrap().into(),
        ],
    );
    let sim_2 = SIM_1.replace("SIM-001", "SIM-002");
    let post_to = |account: &str, path: &str, body: Value| {
        let mut last = (0, Value::Null);
        wait_until("command taken", || {
            last = server.post(&format!("{account}/{path}"), ALICE, &body);
            last.0 != 503
        });
        assert!(matches!(last.0, 200 | 202), "{path}: {}", last.1);
    };
    let post = |path: &str, body: Value| post_to(SIM_1, path, body);
    let order = |n: u32| record(&server, SIM_1, ALICE, &id(n));
    let positions = || list(&server, SIM_1, ALICE, "positions");
    let market = |n: u32, side: &str, q: &str| {
        json!({"op":"submit","command_id":id(n),"instrument":"cfd/SYN","side":side,"quantity":q,
            "order_type":"market"})
    };
    let stop = |n: u32, side: &str, trigger: &str, policy: &str| {
        json!({"op":"submit","command_id":id(n),"instrument":"cfd/SYN","side":side,"quantity":"1",
            "order_type":"stop","trigger_price":trigger,"stop_in_market":policy})
    };
    // Sends commands whose events are all lost: the engine reads them, the link is cut, the engine finishes
    // them with no Gateway connected, and only then is the link restored. Returns how many lines the engine
    // had read by then.
    let unheard = |send: &dyn Fn(), sent: &[u32], done: &[(&str, String)]| {
        proxy.mute.store(true, Ordering::SeqCst);
        send();
        for n in sent {
            wait_read(&log, 0, "the command read", |l| {
                l["command_id"] == id(*n) && l["type"] != "query_command"
            });
        }
        proxy.cut();
        proxy.mute.store(false, Ordering::SeqCst);
        for (account, command_id) in done {
            wait_until(&format!("the engine done with {command_id}"), || {
                engine_done(&engine.socket(), account, command_id)
            });
        }
        let mark = read_count(&log);
        proxy.restore();
        mark
    };
    let asked_after = |mark: usize, sent: &[String]| {
        let asked = || -> Vec<Value> {
            engine_lines(&log)
                .iter()
                .skip(mark)
                .filter(|l| l["type"] == "query_command")
                .map(|l| l["command_id"].clone())
                .collect()
        };
        wait_until("the commands asked about", || {
            sent.iter().all(|c| asked().contains(&json!(c)))
        });
    };
    for (n, key, value) in [(700, "position_mode", "netting"), (701, "reversal", "on")] {
        post(
            "settings",
            json!({"op":"set","command_id":id(n),"settings":{key:value}}),
        );
    }
    post("orders", market(1, "buy", "2"));
    wait_until("filled", || order(1)["state"] == "filled");

    // Already crossed stops: two held locally, which fill, and two at the venue, which rejects both; the one
    // with `stop_in_market = market` is then sent as a market order.
    let converted = format!("{}.m", id(7));
    let mark = unheard(
        &|| {
            post("orders", stop(2, "sell", "101.00", "reject"));
            post("orders", stop(3, "buy", "99.00", "reject"));
            post_to(&sim_2, "orders", stop(6, "sell", "101.00", "reject"));
            post_to(&sim_2, "orders", stop(7, "buy", "99.00", "market"));
        },
        &[2, 3, 6, 7],
        &[
            ("SIM-001", id(2)),
            ("SIM-001", id(3)),
            ("SIM-002", id(6)),
            ("SIM-002", id(7)),
            ("SIM-002", converted.clone()),
        ],
    );
    let at_venue = |command_id: &str| record(&server, &sim_2, ALICE, command_id);
    wait_until("the stops told", || {
        [2, 3].iter().all(|n| order(*n)["state"] == "filled")
            && [6, 7]
                .iter()
                .all(|n| at_venue(&id(*n))["state"] == "rejected")
            && at_venue(&id(7))["converted_to"] == converted
            && list(&server, &sim_2, ALICE, "orders")
                .iter()
                .any(|o| o["command_id"] == converted && o["state"] == "filled")
    });
    assert!(at_venue(&id(6))["converted_to"].is_null());
    assert_eq!(at_venue(&converted)["state"], "filled");
    asked_after(mark, &[id(2), id(3), id(6), id(7)]);

    // Long 2: selling 5 closes and reverses.
    let mark = unheard(
        &|| post("orders", market(4, "sell", "5")),
        &[4],
        &[("SIM-001", id(4))],
    );
    wait_until("the reversal filled", || order(4)["state"] == "filled");
    asked_after(mark, &[id(4)]);
    let reversal = order(4);
    let legs = reversal["netting"]["legs"].as_array().unwrap().len();
    assert_eq!(legs, 2, "a close and an entry: {reversal}");

    // A close that fills while nobody listens.
    let mut open = Value::Null;
    wait_until("the reversed position", || {
        let found = positions().into_iter().find(|p| p["state"] == "open");
        open = found.unwrap_or_default();
        open["side"] == "short" && open["quantity"] == "3"
    });
    let position = open["position_id"].as_str().unwrap();
    let mark = unheard(
        &|| {
            post(
                &format!("positions/{position}"),
                json!({"op":"close","command_id":id(5)}),
            )
        },
        &[5],
        &[("SIM-001", id(5))],
    );
    wait_until("the close filled", || order(5)["state"] == "filled");
    asked_after(mark, &[id(5)]);
    wait_until("flat", || {
        let held = positions();
        !held.is_empty() && held.iter().all(|p| p["state"] == "closed")
    });
    let sent = [1, 2, 3, 4, 5, 6, 7].map(id);
    let mut expected: Vec<&str> = sent.iter().map(String::as_str).collect();
    // The conversion is the engine's own order: no command of it is read.
    let settings = [700, 701].map(id);
    expected.extend(settings.iter().map(String::as_str));
    assert_no_command_twice(&log, &expected);
}
