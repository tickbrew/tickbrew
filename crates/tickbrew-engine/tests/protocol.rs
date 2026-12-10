//! Black-box tests: spawn the built engine binary on a temporary Unix socket and speak protocol v0.
//!
//! Scratch state (socket, script, command log) lives in a `tempfile` directory under the system temp dir,
//! never inside the worktree. Engines are heavy (a full NautilusTrader node), so tests run one at a time.

use std::{
    io::{BufRead, BufReader, Write},
    os::unix::{fs::PermissionsExt, net::UnixStream},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::Mutex,
    time::{Duration, Instant},
};

use tickbrew_proto::{
    EngineMessage, ErrorCode, GatewayMessage, OrderEventKind, decode_engine, encode_gateway,
};

static SERIAL: Mutex<()> = Mutex::new(());

const ID1: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b01";
const ID2: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b02";

struct Engine {
    child: Child,
    dir: tempfile::TempDir,
    socket: PathBuf,
}

impl Engine {
    fn spawn_in(dir: tempfile::TempDir, extra: &[&str]) -> Self {
        let socket = dir.path().join("engine.sock");
        let child = Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
            .arg("--socket")
            .arg(&socket)
            .args(extra)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn engine");
        Self { child, dir, socket }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn client(&self) -> Client {
        let deadline = Instant::now() + Duration::from_secs(90);
        loop {
            // A regular stale file may exist before the engine replaces it; only a socket connects.
            if let Ok(stream) = UnixStream::connect(&self.socket) {
                return Client::new(stream);
            }
            assert!(
                Instant::now() < deadline,
                "engine socket never became connectable"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    fn wait_exit(&mut self, timeout: Duration) -> Option<i32> {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status.code();
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        None
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Client {
    reader: BufReader<UnixStream>,
}

impl Client {
    fn new(stream: UnixStream) -> Self {
        stream
            .set_read_timeout(Some(Duration::from_millis(200)))
            .unwrap();
        Self {
            reader: BufReader::new(stream),
        }
    }

    fn send_raw(&mut self, line: &str) {
        let s = self.reader.get_mut();
        s.write_all(line.as_bytes()).unwrap();
        s.write_all(b"\n").unwrap();
    }

    fn send(&mut self, msg: &GatewayMessage) {
        self.send_raw(&encode_gateway(msg).unwrap());
    }

    /// Next message within `timeout`; `None` on timeout or EOF.
    fn next(&mut self, timeout: Duration) -> Option<EngineMessage> {
        let deadline = Instant::now() + timeout;
        let mut line = String::new();
        loop {
            match self.reader.read_line(&mut line) {
                Ok(0) => return None,
                Ok(_) if line.ends_with('\n') => {
                    return Some(decode_engine(&line).expect("engine line decodes"));
                }
                Ok(_) => {}
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) => {}
                Err(_) => return None,
            }
            if Instant::now() >= deadline {
                return None;
            }
        }
    }

    /// Reads until `done` returns true, returning everything read (quotes included).
    fn read_until(
        &mut self,
        timeout: Duration,
        mut done: impl FnMut(&[EngineMessage]) -> bool,
    ) -> Vec<EngineMessage> {
        let deadline = Instant::now() + timeout;
        let mut all = Vec::new();
        while Instant::now() < deadline {
            if let Some(m) = self.next(Duration::from_millis(500)) {
                all.push(m);
                if done(&all) {
                    break;
                }
            }
        }
        all
    }

    fn expect_hello_and_first_quote(&mut self) {
        let msgs = self.read_until(Duration::from_secs(30), |m| {
            m.iter().any(|x| matches!(x, EngineMessage::Quote { .. }))
        });
        assert!(
            matches!(msgs.first(), Some(EngineMessage::Hello { .. })),
            "hello must come first: {msgs:?}"
        );
    }
}

fn submit(command_id: &str, account: &str, side: &str, qty: &str, price: &str) -> GatewayMessage {
    GatewayMessage::SubmitOrder {
        command_id: command_id.into(),
        account: account.into(),
        symbol: "SYN".into(),
        side: side.into(),
        order_type: "limit".into(),
        quantity: qty.into(),
        price: price.into(),
    }
}

fn order_events(msgs: &[EngineMessage]) -> Vec<&EngineMessage> {
    msgs.iter()
        .filter(|m| matches!(m, EngineMessage::OrderEvent { .. }))
        .collect()
}

fn kinds(msgs: &[EngineMessage]) -> Vec<OrderEventKind> {
    order_events(msgs)
        .into_iter()
        .map(|m| match m {
            EngineMessage::OrderEvent { event, .. } => *event,
            _ => unreachable!(),
        })
        .collect()
}

/// A script that holds 100.00 for `hold` steps, then drops to 99.50 (ask 99.75) and holds.
fn write_script(path: &Path, hold: usize) {
    let mut text = "100.00\n".repeat(hold);
    text.push_str("99.50\n");
    std::fs::write(path, text).unwrap();
}

fn script_engine(hold: usize, extra: &[&str]) -> Engine {
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("script.txt");
    write_script(&script, hold);
    let mut args = vec!["--script", script.to_str().unwrap(), "--interval-ms", "100"];
    args.extend_from_slice(extra);
    Engine::spawn_in(dir, &args)
}

#[test]
fn buy_limit_is_submitted_accepted_then_filled_when_price_crosses() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = script_engine(25, &[]);
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&submit(ID1, "SIM-001", "buy", "1", "99.75"));

    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Filled)
    });
    let received = msgs
        .iter()
        .position(|m| matches!(m, EngineMessage::CommandReceived { .. }))
        .expect("command_received");
    let EngineMessage::CommandReceived {
        command_id,
        client_order_id,
        duplicate,
    } = &msgs[received]
    else {
        unreachable!()
    };
    assert_eq!((command_id.as_str(), *duplicate), (ID1, false));
    assert_eq!(
        kinds(&msgs),
        vec![
            OrderEventKind::Submitted,
            OrderEventKind::Accepted,
            OrderEventKind::Filled
        ],
        "{msgs:?}"
    );
    let first_event = msgs
        .iter()
        .position(|m| matches!(m, EngineMessage::OrderEvent { .. }))
        .unwrap();
    assert!(
        received < first_event,
        "command_received precedes the first order event"
    );

    let mut last_ts = 0;
    for m in order_events(&msgs) {
        let EngineMessage::OrderEvent {
            event,
            command_id,
            account,
            symbol,
            client_order_id: coid,
            venue_order_id,
            last_px,
            last_qty,
            reason,
            ts_event,
            ts_init,
        } = m
        else {
            unreachable!()
        };
        assert_eq!(command_id, ID1);
        assert_eq!(
            (account.as_str(), symbol.as_str(), coid),
            ("SIM-001", "SYN", client_order_id)
        );
        assert!(reason.is_none());
        assert!(*ts_event >= last_ts, "ts_event must not decrease");
        assert!(*ts_event > 0 && *ts_init > 0);
        last_ts = *ts_event;
        match event {
            OrderEventKind::Submitted => {
                assert!(venue_order_id.is_none() && last_px.is_none() && last_qty.is_none())
            }
            OrderEventKind::Accepted => {
                assert!(venue_order_id.is_some() && last_px.is_none() && last_qty.is_none())
            }
            OrderEventKind::Filled => {
                assert!(venue_order_id.is_some());
                assert_eq!(last_px.as_deref(), Some("99.75"));
                assert_eq!(last_qty.as_deref(), Some("1"));
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    // The order rested first: quotes arrived between the accepted and filled events.
    let accepted_at = msgs
        .iter()
        .position(|m| {
            matches!(
                m,
                EngineMessage::OrderEvent {
                    event: OrderEventKind::Accepted,
                    ..
                }
            )
        })
        .unwrap();
    let filled_at = msgs
        .iter()
        .position(|m| {
            matches!(
                m,
                EngineMessage::OrderEvent {
                    event: OrderEventKind::Filled,
                    ..
                }
            )
        })
        .unwrap();
    assert!(
        msgs[accepted_at..filled_at]
            .iter()
            .any(|m| matches!(m, EngineMessage::Quote { .. }))
    );
}

#[test]
fn risk_engine_denies_a_price_with_too_many_decimals() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = script_engine(1000, &[]);
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&submit(ID1, "SIM-001", "buy", "1", "99.755"));

    let msgs = c.read_until(Duration::from_secs(20), |m| !order_events(m).is_empty());
    assert!(msgs.iter().any(|m| matches!(
        m,
        EngineMessage::CommandReceived {
            duplicate: false,
            ..
        }
    )));
    assert_eq!(kinds(&msgs), vec![OrderEventKind::Denied], "{msgs:?}");
    let EngineMessage::OrderEvent {
        reason,
        command_id,
        venue_order_id,
        ..
    } = order_events(&msgs)[0]
    else {
        unreachable!()
    };
    assert_eq!(command_id, ID1);
    assert!(venue_order_id.is_none());
    // The text is NautilusTrader's own: `OrderDeniedReason::PricePrecisionExceedsMaximum` in
    // nautilus-model-0.69.0 `events/order/denied_reason.rs:72`, passed through unchanged.
    let reason = reason.as_deref().expect("denied carries a reason");
    assert_eq!(
        reason,
        "PRICE_PRECISION_EXCEEDS_MAXIMUM: field=PRICE, price=99.755, precision=3, max_precision=2",
        "NautilusTrader reason text"
    );
}

#[test]
fn duplicate_command_id_creates_no_second_order() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = script_engine(1000, &[]);
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&submit(ID1, "SIM-001", "buy", "1", "99.75"));
    c.send(&submit(ID1, "SIM-001", "buy", "1", "99.75"));
    // Wait for the first order to be accepted, then give a second order every chance to show up.
    let mut msgs = c.read_until(Duration::from_secs(20), |m| {
        kinds(m).contains(&OrderEventKind::Accepted)
    });
    msgs.extend(c.read_until(Duration::from_secs(2), |_| false));

    let received: Vec<_> = msgs
        .iter()
        .filter_map(|m| match m {
            EngineMessage::CommandReceived {
                client_order_id,
                duplicate,
                ..
            } => Some((client_order_id.clone(), *duplicate)),
            _ => None,
        })
        .collect();
    assert_eq!(received.len(), 2, "{msgs:?}");
    // The duplicate is answered by the server and may overtake the node's reply for the original.
    assert_eq!(received.iter().filter(|r| r.1).count(), 1);
    assert_eq!(
        received[0].0, received[1].0,
        "the duplicate points at the original order"
    );
    assert_eq!(
        kinds(&msgs),
        vec![OrderEventKind::Submitted, OrderEventKind::Accepted],
        "exactly one order: {msgs:?}"
    );
}

#[test]
fn protocol_errors_never_reach_nautilus_trader() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = script_engine(1000, &[]);
    let mut c = engine.client();
    c.expect_hello_and_first_quote();

    c.send(&submit(ID1, "SIM-009", "buy", "1", "99.75"));
    let mut bad_symbol = submit(ID2, "SIM-001", "buy", "1", "99.75");
    if let GatewayMessage::SubmitOrder { symbol, .. } = &mut bad_symbol {
        *symbol = "NOPE".into();
    }
    c.send(&bad_symbol);
    c.send_raw(r#"{"v":0,"type":"submit_order","command_id":"0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b03","account":"SIM-001","symbol":"SYN","side":"hold","order_type":"limit","quantity":"1","price":"99.75"}"#);
    c.send_raw("not json");
    c.send_raw(r#"{"v":0,"type":"cancel_order"}"#);

    let mut msgs = c.read_until(Duration::from_secs(10), |m| {
        m.iter()
            .filter(|x| matches!(x, EngineMessage::Error { .. }))
            .count()
            >= 5
    });
    msgs.extend(c.read_until(Duration::from_secs(2), |_| false));
    let errors: Vec<_> = msgs
        .iter()
        .filter_map(|m| match m {
            EngineMessage::Error {
                command_id, code, ..
            } => Some((command_id.clone(), *code)),
            _ => None,
        })
        .collect();
    assert_eq!(
        errors,
        vec![
            (Some(ID1.to_owned()), ErrorCode::UnknownAccount),
            (Some(ID2.to_owned()), ErrorCode::UnknownSymbol),
            (
                Some("0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b03".to_owned()),
                ErrorCode::InvalidValue
            ),
            (None, ErrorCode::Malformed),
            (None, ErrorCode::UnknownType),
        ]
    );
    assert!(
        order_events(&msgs).is_empty(),
        "no NautilusTrader order event: {msgs:?}"
    );
    assert!(
        !msgs
            .iter()
            .any(|m| matches!(m, EngineMessage::CommandReceived { .. }))
    );
    // The retained command_id was never consumed: the same id can still place an order.
    c.send(&submit(ID1, "SIM-001", "buy", "1", "99.75"));
    let msgs = c.read_until(Duration::from_secs(20), |m| {
        kinds(m).contains(&OrderEventKind::Accepted)
    });
    assert!(
        msgs.iter().any(|m| matches!(
            m,
            EngineMessage::CommandReceived {
                duplicate: false,
                ..
            }
        )),
        "{msgs:?}"
    );
}

#[test]
fn sim_002_works_independently_of_sim_001() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = script_engine(25, &[]);
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    // Only SIM-002 trades: SIM-001 must stay silent.
    c.send(&submit(ID2, "SIM-002", "buy", "1", "99.75"));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Filled)
    });
    assert_eq!(
        kinds(&msgs),
        vec![
            OrderEventKind::Submitted,
            OrderEventKind::Accepted,
            OrderEventKind::Filled
        ],
        "{msgs:?}"
    );
    for m in order_events(&msgs) {
        let EngineMessage::OrderEvent {
            account,
            command_id,
            ..
        } = m
        else {
            unreachable!()
        };
        assert_eq!((account.as_str(), command_id.as_str()), ("SIM-002", ID2));
    }

    // Then SIM-001 on the same engine, with its own order and venue order ids.
    let engine = script_engine(40, &[]);
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&submit(ID1, "SIM-001", "buy", "1", "99.75"));
    c.send(&submit(ID2, "SIM-002", "buy", "1", "99.75"));
    let msgs = c.read_until(Duration::from_secs(40), |m| {
        m.iter()
            .filter(|x| {
                matches!(
                    x,
                    EngineMessage::OrderEvent {
                        event: OrderEventKind::Filled,
                        ..
                    }
                )
            })
            .count()
            == 2
    });
    for (id, account) in [(ID1, "SIM-001"), (ID2, "SIM-002")] {
        let mine: Vec<_> = order_events(&msgs)
            .into_iter()
            .filter(
                |m| matches!(m, EngineMessage::OrderEvent { command_id, .. } if command_id == id),
            )
            .collect();
        assert_eq!(mine.len(), 3, "{account}: {msgs:?}");
        for m in mine {
            let EngineMessage::OrderEvent { account: a, .. } = m else {
                unreachable!()
            };
            assert_eq!(a, account);
        }
    }
}

#[test]
fn fault_exit_after_receive_logs_one_submit_and_exits_70() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("commands.ndjson");
    let mut engine = Engine::spawn_in(
        dir,
        &[
            "--command-log",
            log.to_str().unwrap(),
            "--fault",
            "exit-after-receive",
        ],
    );
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&submit(ID1, "SIM-001", "buy", "1", "99.75"));

    assert_eq!(engine.wait_exit(Duration::from_secs(20)), Some(70));
    let mut after = Vec::new();
    while let Some(m) = c.next(Duration::from_millis(500)) {
        after.push(m);
    }
    assert!(
        !after.iter().any(|m| matches!(
            m,
            EngineMessage::CommandReceived { .. } | EngineMessage::OrderEvent { .. }
        )),
        "nothing answered or dispatched: {after:?}"
    );
    let text = std::fs::read_to_string(&log).unwrap();
    let lines: Vec<_> = text.lines().collect();
    assert_eq!(lines.len(), 1, "{text}");
    let v: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(
        (v["type"].as_str(), v["command_id"].as_str()),
        (Some("submit_order"), Some(ID1))
    );
}

#[test]
fn command_log_records_each_received_submit_before_dispatch() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("commands.ndjson");
    let script = dir.path().join("script.txt");
    write_script(&script, 1000);
    let engine = Engine::spawn_in(
        dir,
        &[
            "--script",
            script.to_str().unwrap(),
            "--interval-ms",
            "100",
            "--command-log",
            log.to_str().unwrap(),
        ],
    );
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&submit(ID1, "SIM-001", "buy", "1", "99.75"));
    c.send(&submit(ID2, "SIM-009", "buy", "1", "99.75"));
    // Wait for both replies so the log is complete: the order is accepted and SIM-009 is refused.
    let _ = c.read_until(Duration::from_secs(20), |m| {
        kinds(m).contains(&OrderEventKind::Accepted)
            && m.iter().any(
                |x| matches!(x, EngineMessage::Error { command_id: Some(id), .. } if id == ID2),
            )
    });
    let text = std::fs::read_to_string(&log).unwrap();
    assert_eq!(text.lines().count(), 2, "{text}");
}

#[test]
fn transport_rules_socket_mode_stale_file_busy_version_and_ping() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    // A stale socket (bound, then abandoned) at the path is replaced.
    drop(std::os::unix::net::UnixListener::bind(dir.path().join("engine.sock")).unwrap());
    let engine = Engine::spawn_in(dir, &["--seed", "7", "--interval-ms", "100"]);
    let mut c = engine.client();
    let mode = std::fs::metadata(&engine.socket)
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o600);
    let _ = engine.path("x");

    let msgs = c.read_until(Duration::from_secs(30), |m| {
        m.iter().any(|x| matches!(x, EngineMessage::Quote { .. }))
    });
    let EngineMessage::Hello {
        accounts,
        instruments,
        nautilus,
        ..
    } = &msgs[0]
    else {
        panic!("{msgs:?}")
    };
    assert_eq!(accounts, &["SIM-001", "SIM-002"]);
    assert_eq!(
        (
            instruments[0].symbol.as_str(),
            instruments[0].tick_size.as_str(),
            instruments[0].price_precision
        ),
        ("SYN", "0.25", 2)
    );
    assert_eq!(nautilus, "0.69.0");

    // Second concurrent connection: busy, then closed. The first keeps working.
    let mut second = engine.client();
    let busy = second.next(Duration::from_secs(5)).expect("busy error");
    assert!(
        matches!(
            busy,
            EngineMessage::Error {
                code: ErrorCode::Busy,
                ..
            }
        ),
        "{busy:?}"
    );
    assert!(
        second.next(Duration::from_secs(2)).is_none(),
        "closed after busy"
    );

    c.send(&GatewayMessage::Ping { nonce: 7 });
    let msgs = c.read_until(Duration::from_secs(5), |m| {
        m.iter().any(|x| matches!(x, EngineMessage::Pong { .. }))
    });
    assert!(msgs.contains(&EngineMessage::Pong { nonce: 7 }));

    // Wrong version: error then close.
    c.send_raw(r#"{"v":1,"type":"ping","nonce":1}"#);
    let msgs = c.read_until(Duration::from_secs(5), |m| {
        m.iter().any(|x| matches!(x, EngineMessage::Error { .. }))
    });
    assert!(msgs.iter().any(|m| matches!(
        m,
        EngineMessage::Error {
            code: ErrorCode::UnsupportedVersion,
            ..
        }
    )));
    while c.next(Duration::from_secs(3)).is_some() {}

    // After the connection closed, a new client is accepted again.
    let mut again = engine.client();
    let first = again
        .next(Duration::from_secs(10))
        .expect("hello for the new client");
    assert!(matches!(first, EngineMessage::Hello { .. }), "{first:?}");
}

fn exit_code_of(mut child: Child) -> Option<i32> {
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait().unwrap() {
            return status.code();
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let _ = child.kill();
    None
}

fn spawn_raw(socket: &Path) -> Child {
    Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
        .arg("--socket")
        .arg(socket)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap()
}

#[test]
fn a_regular_file_at_the_socket_path_is_refused_and_left_alone() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("engine.sock");
    std::fs::write(&path, b"precious").unwrap();
    assert_eq!(exit_code_of(spawn_raw(&path)), Some(1));
    assert_eq!(std::fs::read(&path).unwrap(), b"precious");
}

#[test]
fn a_live_engine_at_the_socket_path_is_refused_and_keeps_serving() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::spawn_in(dir, &["--interval-ms", "100"]);
    let mut first = engine.client();
    first.expect_hello_and_first_quote();
    assert_eq!(exit_code_of(spawn_raw(&engine.socket)), Some(1));
    first.send(&GatewayMessage::Ping { nonce: 3 });
    let msgs = first.read_until(Duration::from_secs(5), |m| {
        m.contains(&EngineMessage::Pong { nonce: 3 })
    });
    assert!(msgs.contains(&EngineMessage::Pong { nonce: 3 }));
}

#[test]
fn command_id_is_case_insensitive_for_idempotency() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = script_engine(1000, &[]);
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&submit(ID1, "SIM-001", "buy", "1", "99.75"));
    c.send(&submit(&ID1.to_uppercase(), "SIM-001", "buy", "1", "99.75"));
    let mut msgs = c.read_until(Duration::from_secs(20), |m| {
        kinds(m).contains(&OrderEventKind::Accepted)
    });
    msgs.extend(c.read_until(Duration::from_secs(2), |_| false));
    let mut dups: Vec<bool> = msgs
        .iter()
        .filter_map(|m| match m {
            EngineMessage::CommandReceived { duplicate, .. } => Some(*duplicate),
            _ => None,
        })
        .collect();
    dups.sort();
    assert_eq!(dups, vec![false, true], "{msgs:?}");
    assert_eq!(
        kinds(&msgs),
        vec![OrderEventKind::Submitted, OrderEventKind::Accepted]
    );
}

#[test]
fn invalid_utf8_is_malformed_and_crlf_lines_are_accepted() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = script_engine(1000, &[]);
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    let s = c.reader.get_mut();
    s.write_all(b"{\"v\":0,\"type\":\"ping\",\"nonce\":1,\"x\":\"\xff\"}\n")
        .unwrap();
    s.write_all(b"{\"v\":0,\"type\":\"ping\",\"nonce\":2}\r\n")
        .unwrap();
    let msgs = c.read_until(Duration::from_secs(5), |m| {
        m.contains(&EngineMessage::Pong { nonce: 2 })
    });
    assert!(
        msgs.iter().any(|m| matches!(
            m,
            EngineMessage::Error {
                code: ErrorCode::Malformed,
                ..
            }
        )),
        "{msgs:?}"
    );
    assert!(!msgs.contains(&EngineMessage::Pong { nonce: 1 }));
    assert!(msgs.contains(&EngineMessage::Pong { nonce: 2 }));
}

#[test]
fn an_unrepresentable_command_gets_only_error_and_can_be_retried() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = script_engine(1000, &[]);
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    // A quantity that passes the wire rules (strictly positive decimal string) but that NautilusTrader
    // cannot represent (20 decimals > 16 dp): refused by the server, so only `error` comes back. No input
    // is known that passes the server yet fails `LimitOrder::new_checked` or `add_order` on the node thread;
    // that path shares `node::reject`, whose release-and-error behaviour is the same as exercised here.
    c.send(&submit(
        ID1,
        "SIM-001",
        "buy",
        "0.00000000000000000001",
        "99.75",
    ));
    let mut msgs = c.read_until(Duration::from_secs(10), |m| {
        m.iter().any(|x| matches!(x, EngineMessage::Error { .. }))
    });
    msgs.extend(c.read_until(Duration::from_secs(1), |_| false));
    assert!(
        msgs.iter().any(|m| matches!(m, EngineMessage::Error { command_id: Some(id), code: ErrorCode::InvalidValue, .. } if id == ID1)),
        "{msgs:?}"
    );
    assert!(
        !msgs
            .iter()
            .any(|m| matches!(m, EngineMessage::CommandReceived { .. })),
        "{msgs:?}"
    );
    assert!(
        order_events(&msgs).is_empty(),
        "nothing reached NautilusTrader: {msgs:?}"
    );

    // The same command_id is not a duplicate: a valid retry is a new command.
    c.send(&submit(ID1, "SIM-001", "buy", "1", "99.75"));
    let msgs = c.read_until(Duration::from_secs(20), |m| {
        kinds(m).contains(&OrderEventKind::Accepted)
    });
    let first = msgs
        .iter()
        .find(|m| matches!(m, EngineMessage::CommandReceived { .. }));
    assert!(
        matches!(
            first,
            Some(EngineMessage::CommandReceived {
                duplicate: false,
                ..
            })
        ),
        "{msgs:?}"
    );
}
