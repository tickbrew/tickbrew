//! Black-box tests: spawn the built engine binary on a temporary Unix socket and speak protocol v1.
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
    AccountInfo, EngineMessage, ErrorCode, GatewayMessage, InstrumentInfo, OrderEventKind,
    decode_engine, encode_gateway,
};

static SERIAL: Mutex<()> = Mutex::new(());

const ID1: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b01";
const ID2: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b02";
const ID3: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b03";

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
    let script_arg = format!("SYN={}", script.to_str().unwrap());
    let mut args = vec!["--script", script_arg.as_str(), "--interval-ms", "100"];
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

/// Reads until `done`, then keeps reading for `extra` so anything wrongly dispatched shows up too.
fn read_settled(
    c: &mut Client,
    timeout: Duration,
    done: impl FnMut(&[EngineMessage]) -> bool,
    extra: Duration,
) -> Vec<EngineMessage> {
    let mut msgs = c.read_until(timeout, done);
    msgs.extend(c.read_until(extra, |_| false));
    msgs
}

fn error_codes(msgs: &[EngineMessage]) -> Vec<(Option<String>, ErrorCode)> {
    msgs.iter()
        .filter_map(|m| match m {
            EngineMessage::Error {
                command_id, code, ..
            } => Some((command_id.clone(), *code)),
            _ => None,
        })
        .collect()
}

#[test]
fn risk_engine_denies_an_order_the_account_cannot_afford() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = script_engine(1000, &[]);
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    // 100,000,000 x 99.75 is far beyond the 1,000,000 USD of SIM-001.
    c.send(&submit(ID1, "SIM-001", "buy", "100000000", "99.75"));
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
    // The text is NautilusTrader's own risk engine reason, passed through unchanged.
    assert_eq!(
        reason.as_deref(),
        Some("NOTIONAL_EXCEEDS_FREE_BALANCE: free=1000000.00 USD, notional=9975000000.00 USD")
    );
}

#[test]
fn a_price_off_the_tick_grid_or_a_quantity_off_the_size_increment_never_reaches_nautilus_trader() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = script_engine(1000, &[]);
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&submit(ID1, "SIM-001", "buy", "1", "99.755"));
    c.send(&submit(ID2, "SIM-001", "buy", "1", "99.80"));
    c.send(&submit(ID3, "SIM-001", "buy", "1.5", "99.75"));
    let msgs = read_settled(
        &mut c,
        Duration::from_secs(10),
        |m| error_codes(m).len() >= 3,
        Duration::from_secs(1),
    );
    assert_eq!(
        error_codes(&msgs),
        vec![
            (Some(ID1.to_owned()), ErrorCode::InvalidValue),
            (Some(ID2.to_owned()), ErrorCode::InvalidValue),
            (Some(ID3.to_owned()), ErrorCode::InvalidValue),
        ]
    );
    assert!(order_events(&msgs).is_empty(), "{msgs:?}");
    assert!(
        !msgs
            .iter()
            .any(|m| matches!(m, EngineMessage::CommandReceived { .. }))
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
    c.send_raw(r#"{"v":1,"type":"submit_order","command_id":"0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b03","account":"SIM-001","symbol":"SYN","side":"hold","order_type":"limit","quantity":"1","price":"99.75"}"#);
    c.send_raw("not json");
    c.send_raw(r#"{"v":1,"type":"frobnicate"}"#);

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
            &format!("SYN={}", script.to_str().unwrap()),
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
    assert_eq!(
        accounts,
        &[
            AccountInfo {
                account: "SIM-001".into(),
                oms: "netting".into(),
                currency: "USD".into()
            },
            AccountInfo {
                account: "SIM-002".into(),
                oms: "netting".into(),
                currency: "USD".into()
            }
        ]
    );
    assert_eq!(
        instruments,
        &[InstrumentInfo {
            symbol: "SYN".into(),
            tick_size: "0.25".into(),
            price_precision: 2,
            size_increment: "1".into(),
            size_precision: 0,
            quote_currency: "USD".into()
        }]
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
    c.send_raw(r#"{"v":0,"type":"ping","nonce":1}"#);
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
    s.write_all(b"{\"v\":1,\"type\":\"ping\",\"nonce\":1,\"x\":\"\xff\"}\n")
        .unwrap();
    s.write_all(b"{\"v\":1,\"type\":\"ping\",\"nonce\":2}\r\n")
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

// ---- configuration (S3) ------------------------------------------------------------------------

const TWO_INSTRUMENTS: &str = r#"{
  "accounts":[
    {"id":"NET-1","oms":"netting","currency":"USD","starting_balance":"500000"},
    {"id":"HEDGE-1","oms":"hedging","currency":"USD","starting_balance":"500000"},
    {"id":"DEFAULT-1","currency":"USD","starting_balance":"500000"}],
  "instruments":[
    {"symbol":"AAA","tick_size":"0.05","size_increment":"5","quote_currency":"USD","start_price":"50.00","top_size":"20"},
    {"symbol":"EUR","tick_size":"0.0001","size_increment":"1000","quote_currency":"USD","start_price":"1.0850","top_size":"100000"}]}"#;

/// An engine started with `--config` (and optional scripts), all files in its scratch directory.
fn config_engine(config: &str, scripts: &[(&str, &str)], extra: &[&str]) -> Engine {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("engine.json");
    std::fs::write(&cfg, config).unwrap();
    let mut args = vec![
        "--config".to_owned(),
        cfg.to_str().unwrap().to_owned(),
        "--interval-ms".to_owned(),
        "50".to_owned(),
    ];
    for (i, (symbol, text)) in scripts.iter().enumerate() {
        let path = dir.path().join(format!("script{i}.txt"));
        std::fs::write(&path, text).unwrap();
        args.push("--script".into());
        args.push(format!("{symbol}={}", path.to_str().unwrap()));
    }
    args.extend(extra.iter().map(|s| (*s).to_owned()));
    let refs: Vec<&str> = args.iter().map(String::as_str).collect();
    Engine::spawn_in(dir, &refs)
}

fn submit_for(
    command_id: &str,
    account: &str,
    symbol: &str,
    side: &str,
    qty: &str,
    price: &str,
) -> GatewayMessage {
    GatewayMessage::SubmitOrder {
        command_id: command_id.into(),
        account: account.into(),
        symbol: symbol.into(),
        side: side.into(),
        order_type: "limit".into(),
        quantity: qty.into(),
        price: price.into(),
    }
}

fn bids_of(msgs: &[EngineMessage], symbol: &str) -> Vec<String> {
    msgs.iter()
        .filter_map(|m| match m {
            EngineMessage::Quote { symbol: s, bid, .. } if s == symbol => Some(bid.clone()),
            _ => None,
        })
        .collect()
}

#[test]
fn config_defines_accounts_and_instruments_in_hello_and_quotes() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = config_engine(TWO_INSTRUMENTS, &[], &[]);
    let mut c = engine.client();
    let msgs = c.read_until(Duration::from_secs(60), |m| {
        bids_of(m, "AAA").len() >= 3 && bids_of(m, "EUR").len() >= 3
    });
    let Some(EngineMessage::Hello {
        accounts,
        instruments,
        ..
    }) = msgs.first()
    else {
        panic!("hello first: {msgs:?}")
    };
    let account = |id: &str, oms: &str| AccountInfo {
        account: id.into(),
        oms: oms.into(),
        currency: "USD".into(),
    };
    assert_eq!(
        accounts,
        &[
            account("NET-1", "netting"),
            account("HEDGE-1", "hedging"),
            account("DEFAULT-1", "netting")
        ]
    );
    assert_eq!(
        instruments,
        &[
            InstrumentInfo {
                symbol: "AAA".into(),
                tick_size: "0.05".into(),
                price_precision: 2,
                size_increment: "5".into(),
                size_precision: 0,
                quote_currency: "USD".into()
            },
            InstrumentInfo {
                symbol: "EUR".into(),
                tick_size: "0.0001".into(),
                price_precision: 4,
                size_increment: "1000".into(),
                size_precision: 0,
                quote_currency: "USD".into()
            }
        ]
    );
    // Each instrument quotes on its own grid, starting at its configured price with its configured size.
    assert_eq!(bids_of(&msgs, "AAA")[0], "50.00");
    assert_eq!(bids_of(&msgs, "EUR")[0], "1.0850");
    let first_eur = msgs
        .iter()
        .find_map(|m| match m {
            EngineMessage::Quote {
                symbol,
                ask,
                bid_size,
                ask_size,
                ..
            } if symbol == "EUR" => Some((ask.clone(), bid_size.clone(), ask_size.clone())),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        first_eur,
        ("1.0851".into(), "100000".into(), "100000".into())
    );
    // SYN is no longer special: it is not configured here.
    c.send(&submit_for(ID1, "NET-1", "SYN", "buy", "5", "50.00"));
    let msgs = c.read_until(Duration::from_secs(10), |m| !error_codes(m).is_empty());
    assert_eq!(
        error_codes(&msgs),
        vec![(Some(ID1.to_owned()), ErrorCode::UnknownSymbol)]
    );
}

#[test]
fn instrument_number_i_walks_with_seed_plus_i() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let one = |symbol: &str| {
        format!(
            r#"{{"accounts":[{{"id":"A","currency":"USD","starting_balance":"1000"}}],
              "instruments":[{{"symbol":"{symbol}","tick_size":"0.25","size_increment":"1","quote_currency":"USD","start_price":"100.00","top_size":"10"}}]}}"#
        )
    };
    let two = r#"{"accounts":[{"id":"A","currency":"USD","starting_balance":"1000"}],
      "instruments":[
        {"symbol":"I0","tick_size":"0.25","size_increment":"1","quote_currency":"USD","start_price":"100.00","top_size":"10"},
        {"symbol":"I1","tick_size":"0.25","size_increment":"1","quote_currency":"USD","start_price":"100.00","top_size":"10"}]}"#;
    let series = |config: &str, symbol: &str, seed: &str| {
        let engine = config_engine(config, &[], &["--seed", seed]);
        let mut c = engine.client();
        let msgs = c.read_until(Duration::from_secs(60), |m| bids_of(m, symbol).len() >= 25);
        bids_of(&msgs, symbol)[..25].to_vec()
    };
    let seed5 = series(two, "I0", "5");
    let both = {
        let engine = config_engine(two, &[], &["--seed", "5"]);
        let mut c = engine.client();
        let msgs = c.read_until(Duration::from_secs(60), |m| {
            bids_of(m, "I0").len() >= 25 && bids_of(m, "I1").len() >= 25
        });
        (
            bids_of(&msgs, "I0")[..25].to_vec(),
            bids_of(&msgs, "I1")[..25].to_vec(),
        )
    };
    assert_eq!(both.0, seed5, "instrument 0 uses --seed");
    assert_ne!(both.0, both.1, "instrument 1 walks another series");
    assert_eq!(
        both.1,
        series(&one("X"), "X", "6"),
        "instrument 1 uses --seed + 1"
    );
}

#[test]
fn every_account_can_open_a_short_position_from_flat() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // Bid 100.00 / ask 100.25 forever: a sell limit at 99.75 is marketable and fills at once. The accounts
    // cover netting, hedging and the default oms.
    let engine = config_engine(
        TWO_INSTRUMENTS,
        &[("AAA", "100.00\n"), ("EUR", "1.0850\n")],
        &[],
    );
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    for (n, account) in ["NET-1", "HEDGE-1", "DEFAULT-1"].into_iter().enumerate() {
        let id = format!("0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b1{n}");
        c.send(&submit_for(&id, account, "AAA", "sell", "5", "99.75"));
        let msgs = c.read_until(Duration::from_secs(30), |m| {
            kinds(m).contains(&OrderEventKind::Filled) || kinds(m).contains(&OrderEventKind::Denied)
        });
        assert_eq!(
            kinds(&msgs),
            vec![
                OrderEventKind::Submitted,
                OrderEventKind::Accepted,
                OrderEventKind::Filled
            ],
            "{account} must be able to sell from flat: {msgs:?}"
        );
        let EngineMessage::OrderEvent {
            last_px, last_qty, ..
        } = order_events(&msgs)[2]
        else {
            unreachable!()
        };
        assert_eq!(
            (last_px.as_deref(), last_qty.as_deref()),
            (Some("100.00"), Some("5")),
            "filled at the bid"
        );
    }
}

#[test]
fn script_lines_may_set_the_quoted_size_and_default_to_top_size() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // Long scripts: the first steps are consumed before the client connects, so every step is the same.
    let engine = config_engine(
        TWO_INSTRUMENTS,
        &[
            ("EUR", &"1.0850 3000\n".repeat(1000)),
            ("AAA", &"50.00\n".repeat(1000)),
        ],
        &[],
    );
    let mut c = engine.client();
    let msgs = c.read_until(Duration::from_secs(60), |m| {
        bids_of(m, "EUR").len() >= 2 && bids_of(m, "AAA").len() >= 2
    });
    let top = |symbol: &str| {
        msgs.iter()
            .filter_map(|m| match m {
                EngineMessage::Quote {
                    symbol: s,
                    bid,
                    ask,
                    bid_size,
                    ask_size,
                    ..
                } if s == symbol => {
                    Some((bid.clone(), ask.clone(), bid_size.clone(), ask_size.clone()))
                }
                _ => None,
            })
            .next()
            .unwrap()
    };
    let s = |v: &str| v.to_owned();
    assert_eq!(top("EUR"), (s("1.0850"), s("1.0851"), s("3000"), s("3000")));
    assert_eq!(top("AAA"), (s("50.00"), s("50.05"), s("20"), s("20")));
}

fn exit_status_of_engine_with(config: Option<&str>, extra: &[&str]) -> (Option<i32>, String, bool) {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"));
    cmd.arg("--socket").arg(&socket);
    if let Some(text) = config {
        let path = dir.path().join("engine.json");
        std::fs::write(&path, text).unwrap();
        cmd.arg("--config").arg(&path);
    }
    let out = cmd
        .args(extra)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    (
        out.status.code(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
        socket.exists(),
    )
}

#[test]
fn an_invalid_configuration_exits_2_with_a_message_before_opening_the_socket() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let acc = r#"{"id":"A","currency":"USD","starting_balance":"1000"}"#;
    let ins = r#"{"symbol":"S","tick_size":"0.25","size_increment":"1","quote_currency":"USD","start_price":"100.00","top_size":"10"}"#;
    let cases: Vec<(String, &str)> = vec![
        ("not json".into(), "parsing"),
        (
            format!(
                r#"{{"accounts":[{acc}],"instruments":[{}]}}"#,
                ins.replace("\"S\"", "\"A B\"")
            ),
            "symbol",
        ),
        (
            format!(
                r#"{{"accounts":[{acc}],"instruments":[{}]}}"#,
                ins.replace("\"S\"", "\"ÉX\"")
            ),
            "symbol",
        ),
        (
            format!(
                r#"{{"accounts":[{acc}],"instruments":[{}]}}"#,
                ins.replace("\"S\"", "\"A=B\"")
            ),
            "symbol",
        ),
        (
            format!(
                r#"{{"accounts":[{}],"instruments":[{ins}]}}"#,
                acc.replace("1000", "99999999999999999999999999")
            ),
            "starting_balance",
        ),
        (
            format!(
                r#"{{"accounts":[{}],"instruments":[{ins}]}}"#,
                acc.replace("1000", "100000000000000000000")
            ),
            "starting_balance",
        ),
        (
            format!(
                r#"{{"accounts":[{acc}],"instruments":[{}]}}"#,
                ins.replace("\"0.25\"", "\"99999999999\"")
            ),
            "instrument",
        ),
        (
            format!(
                r#"{{"accounts":[{acc}],"instruments":[{}]}}"#,
                ins.replace("\"10\"", "\"99999999999999999999\"")
            ),
            "instrument",
        ),
        (
            format!(
                r#"{{"accounts":[{}],"instruments":[{ins}]}}"#,
                acc.replace("\"A\"", "\"a/b\"")
            ),
            "account id",
        ),
        (
            format!(
                r#"{{"accounts":[{}],"instruments":[{ins}]}}"#,
                acc.replace("\"A\"", "\"a?b\"")
            ),
            "account id",
        ),
        (
            format!(
                r#"{{"accounts":[{}],"instruments":[{ins}]}}"#,
                acc.replace("\"A\"", "\"a#b\"")
            ),
            "account id",
        ),
        (
            format!(
                r#"{{"accounts":[{}],"instruments":[{ins}]}}"#,
                acc.replace("\"A\"", "\"a b\"")
            ),
            "account id",
        ),
        (
            format!(
                r#"{{"accounts":[{}],"instruments":[{ins}]}}"#,
                acc.replace("\"A\"", "\"..\"")
            ),
            "account id",
        ),
        (
            format!(r#"{{"accounts":[],"instruments":[{ins}]}}"#),
            "account",
        ),
        (
            format!(r#"{{"accounts":[{acc}],"instruments":[]}}"#),
            "instrument",
        ),
        (
            format!(r#"{{"accounts":[{acc},{acc}],"instruments":[{ins}]}}"#),
            "duplicate",
        ),
        (
            format!(r#"{{"accounts":[{acc}],"instruments":[{ins},{ins}]}}"#),
            "duplicate",
        ),
        (
            format!(
                r#"{{"accounts":[{acc}],"instruments":[{}]}}"#,
                ins.replace("0.25", "0")
            ),
            "tick_size",
        ),
        (
            format!(
                r#"{{"accounts":[{acc}],"instruments":[{}]}}"#,
                ins.replace("100.00", "100.10")
            ),
            "start_price",
        ),
        (
            format!(
                r#"{{"accounts":[{acc}],"instruments":[{}]}}"#,
                ins.replace("\"S\"", "\"\"")
            ),
            "symbol",
        ),
        (
            format!(
                r#"{{"accounts":[{}],"instruments":[{ins}]}}"#,
                acc.replace("USD", "ZZZ")
            ),
            "currency",
        ),
        (
            format!(
                r#"{{"accounts":[{}],"instruments":[{ins}]}}"#,
                acc.replace("\"currency\"", "\"oms\":\"margin\",\"currency\"")
            ),
            "parsing",
        ),
        (
            format!(
                r#"{{"users":[{{"name":"a","token":"t"}}],"accounts":[{acc}],"instruments":[{ins}]}}"#
            ),
            "users",
        ),
    ];
    for (text, needle) in &cases {
        let (code, stderr, socket) = exit_status_of_engine_with(Some(text), &[]);
        assert_eq!(code, Some(2), "{text}: {stderr}");
        assert!(stderr.contains(needle), "{text}: {stderr}");
        assert!(!socket, "the socket must not be opened for {text}");
    }
    // A missing config file and an unknown --script symbol are the same kind of failure.
    let (code, stderr, socket) =
        exit_status_of_engine_with(None, &["--config", "/nonexistent/engine.json"]);
    assert_eq!((code, socket), (Some(2), false), "{stderr}");
    let (code, stderr, socket) = exit_status_of_engine_with(None, &["--script", "NOPE=/dev/null"]);
    assert_eq!((code, socket), (Some(2), false), "{stderr}");
    assert!(stderr.contains("NOPE"), "{stderr}");
    // A malformed --script argument is a usage error.
    let (code, _, _) = exit_status_of_engine_with(None, &["--script", "/dev/null"]);
    assert_eq!(code, Some(2));
}

#[test]
fn commands_are_validated_against_the_configured_instrument() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = config_engine(TWO_INSTRUMENTS, &[("AAA", "100.00\n")], &[]);
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    // AAA: tick 0.05, increment 5. EUR: tick 0.0001, increment 1000.
    c.send(&submit_for(ID1, "NET-1", "AAA", "buy", "3", "49.95")); // size off the increment
    c.send(&submit_for(ID2, "NET-1", "AAA", "buy", "5", "49.97")); // price off the tick
    c.send(&submit_for(ID3, "NET-1", "EUR", "buy", "1000", "1.08505")); // price off the tick (4 dp)
    let msgs = read_settled(
        &mut c,
        Duration::from_secs(10),
        |m| error_codes(m).len() >= 3,
        Duration::from_secs(1),
    );
    assert_eq!(
        error_codes(&msgs),
        vec![
            (Some(ID1.to_owned()), ErrorCode::InvalidValue),
            (Some(ID2.to_owned()), ErrorCode::InvalidValue),
            (Some(ID3.to_owned()), ErrorCode::InvalidValue),
        ]
    );
    assert!(order_events(&msgs).is_empty(), "{msgs:?}");
    // Valid values on each instrument's own grid reach NautilusTrader.
    c.send(&submit_for(
        "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b21",
        "NET-1",
        "AAA",
        "buy",
        "10",
        "49.95",
    ));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Accepted)
    });
    assert_eq!(
        kinds(&msgs),
        vec![OrderEventKind::Submitted, OrderEventKind::Accepted],
        "{msgs:?}"
    );
}

#[test]
fn trailing_zeros_are_accepted_and_normalized_so_risk_never_denies_them() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = script_engine(1000, &[]);
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    // SYN: tick 0.25 (2 decimals), increment 1 (0 decimals). "99.750" and "1.0" are valid multiples.
    c.send(&submit(ID1, "SIM-001", "buy", "1.0", "99.750"));
    let msgs = c.read_until(Duration::from_secs(20), |m| {
        kinds(m).contains(&OrderEventKind::Accepted) || kinds(m).contains(&OrderEventKind::Denied)
    });
    assert_eq!(
        kinds(&msgs),
        vec![OrderEventKind::Submitted, OrderEventKind::Accepted],
        "{msgs:?}"
    );
    // Non-zero digits beyond the precision stay off-grid.
    c.send(&submit(ID2, "SIM-001", "buy", "1.01", "99.75"));
    c.send(&submit(ID3, "SIM-001", "buy", "1", "99.7501"));
    let msgs = c.read_until(Duration::from_secs(10), |m| error_codes(m).len() >= 2);
    assert_eq!(
        error_codes(&msgs),
        vec![
            (Some(ID2.to_owned()), ErrorCode::InvalidValue),
            (Some(ID3.to_owned()), ErrorCode::InvalidValue)
        ]
    );
}

#[test]
fn an_over_long_decimal_is_invalid_value_even_for_an_unknown_account() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = script_engine(1000, &[]);
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&submit(ID1, "NOPE-1", "buy", "1", "99.7500000001"));
    let msgs = c.read_until(Duration::from_secs(10), |m| !error_codes(m).is_empty());
    assert_eq!(
        error_codes(&msgs),
        vec![(Some(ID1.to_owned()), ErrorCode::InvalidValue)]
    );
}

#[test]
fn a_script_path_need_not_be_utf8() {
    use std::os::unix::ffi::OsStrExt;
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let path = dir
        .path()
        .join(std::ffi::OsStr::from_bytes(b"s\xffcript.txt"));
    std::fs::write(&path, "100.00\n".repeat(1000)).unwrap();
    let mut spec = std::ffi::OsString::from("SYN=");
    spec.push(path.as_os_str());
    let socket = dir.path().join("engine.sock");
    let child = Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
        .arg("--socket")
        .arg(&socket)
        .arg("--script")
        .arg(&spec)
        .args(["--interval-ms", "100"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let engine = Engine { child, dir, socket };
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
}
