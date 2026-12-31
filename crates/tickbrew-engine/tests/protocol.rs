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
    AccountInfo, ClxAction, ClxOutcome, ClxResult, ClxTarget, CommandState, ConversionRoute,
    ConversionStage, Custody, EngineMessage, ErrorCode, GatewayMessage, InstrumentInfo,
    MARKET_ORDER_SUFFIX, OrderEventKind, OrderStatus, PositionEventKind, PositionSide,
    StopInMarket, decode_engine, encode_gateway,
};

static SERIAL: Mutex<()> = Mutex::new(());

/// A simulated account as `hello` announces it (`docs/namespace-v2.md`).
fn sim_account(id: &str, oms: &str) -> AccountInfo {
    AccountInfo {
        account: id.into(),
        adapter: "sim".into(),
        broker: "TickBrew".into(),
        environment: "sim".into(),
        number: id.into(),
        oms: oms.into(),
        currency: "USD".into(),
    }
}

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
        Self::spawn_env(dir, extra, &[])
    }

    fn spawn_env(dir: tempfile::TempDir, extra: &[&str], env: &[(&str, &str)]) -> Self {
        let socket = dir.path().join("engine.sock");
        let child = Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
            .arg("--socket")
            .arg(&socket)
            .args(extra)
            .envs(env.iter().copied())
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

    /// For an order that must rest before a scripted price event: reads until the order is accepted (or
    /// refused), fails fast with a clear message if it was not accepted or the event already passed (a slow
    /// start, not a defect), then keeps reading until `done`. `bid` is the price the script holds before the event.
    fn read_resting_then(
        &mut self,
        bid: &str,
        timeout: Duration,
        mut done: impl FnMut(&[EngineMessage]) -> bool,
    ) -> Vec<EngineMessage> {
        let deadline = Instant::now() + timeout;
        let mut all = self.read_until(timeout, |m| {
            kinds(m).iter().any(|k| {
                matches!(
                    k,
                    OrderEventKind::Accepted | OrderEventKind::Rejected | OrderEventKind::Denied
                )
            })
        });
        assert!(
            kinds(&all).contains(&OrderEventKind::Accepted),
            "the order was never accepted (rejected, denied, or no event in time): {all:?}"
        );
        assert_rested_before_the_price_event(&all, bid);
        while !done(&all) && Instant::now() < deadline {
            if let Some(m) = self.next(Duration::from_millis(500)) {
                all.push(m);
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
        expires_at: None,
        command_id: command_id.into(),
        account: account.into(),
        symbol: "SYN".into(),
        side: side.into(),
        order_type: "limit".into(),
        quantity: qty.into(),
        price: Some(price.into()),
        trigger_price: None,
        stop_in_market: StopInMarket::Reject,
        custody: Custody::Venue,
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
            status,
            command_id,
            account,
            symbol,
            client_order_id: coid,
            venue_order_id,
            last_px,
            last_qty,
            trade_id,
            position_id,
            filled_qty,
            leaves_qty,
            avg_px,
            cause_command_id,
            quantity,
            price,
            trigger_price,
            reason,
            custody,
            ts_event,
            ts_init,
            ..
        } = m
        else {
            unreachable!()
        };
        assert_eq!(command_id, ID1);
        assert!(
            cause_command_id.is_none()
                && quantity.is_none()
                && price.is_none()
                && trigger_price.is_none(),
            "a plain submit flow has no command cause and no updated values"
        );
        assert_eq!(
            (account.as_str(), symbol.as_str(), coid),
            ("SIM-001", "SYN", client_order_id)
        );
        assert!(reason.is_none());
        assert_eq!(*custody, Custody::Venue, "a venue order is never local");
        assert!(*ts_event >= last_ts, "ts_event must not decrease");
        assert!(*ts_event > 0 && *ts_init > 0);
        last_ts = *ts_event;
        match event {
            OrderEventKind::Submitted => {
                assert_eq!(*status, OrderStatus::Submitted);
                assert!(venue_order_id.is_none() && last_px.is_none() && last_qty.is_none());
                assert!(trade_id.is_none() && position_id.is_none());
            }
            OrderEventKind::Accepted => {
                assert_eq!(*status, OrderStatus::Accepted);
                assert!(venue_order_id.is_some() && last_px.is_none() && last_qty.is_none());
                assert!(trade_id.is_none() && position_id.is_none());
            }
            OrderEventKind::Filled => {
                // A fill that leaves nothing open is `filled`, the terminal status.
                assert_eq!(*status, OrderStatus::Filled);
                assert!(venue_order_id.is_some());
                assert_eq!(last_px.as_deref(), Some("99.75"));
                assert_eq!(last_qty.as_deref(), Some("1"));
                assert!(trade_id.as_deref().is_some_and(|t| !t.is_empty()));
                assert!(
                    position_id
                        .as_deref()
                        .is_some_and(|p| p.starts_with("SYN."))
                );
                assert_eq!(
                    (
                        filled_qty.as_deref(),
                        leaves_qty.as_deref(),
                        avg_px.as_deref()
                    ),
                    (Some("1"), Some("0"), Some("99.75"))
                );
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
    c.send_raw(r#"{"v":1,"type":"submit_order","command_id":"0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b03","account":"SIM-001","symbol":"SYN","side":"hold","order_type":"limit","quantity":"1","price":"99.75","stop_in_market":"reject"}"#);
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
            sim_account("SIM-001", "netting"),
            sim_account("SIM-002", "netting")
        ]
    );
    assert_eq!(
        instruments,
        &[InstrumentInfo {
            symbol: "SYN".into(),
            kind: "cfd".into(),
            tick_size: "0.25".into(),
            price_precision: 2,
            size_increment: "1".into(),
            size_precision: 0,
            quote_currency: "USD".into(),
            lot_size: None,
            description: None,
            attributes: Default::default(),
            accounts: vec!["SIM-001".into(), "SIM-002".into()],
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

#[test]
fn a_client_that_ended_does_not_leave_the_engine_busy_while_its_output_drains() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = Engine::spawn_in(tempfile::tempdir().unwrap(), &["--interval-ms", "100"]);
    let mut first = engine.client();
    first.expect_hello_and_first_quote();
    // Many more answers than the socket holds, none of them read, and nothing more to send.
    const PINGS: u64 = 20_000;
    for nonce in 0..PINGS {
        first.send(&GatewayMessage::Ping { nonce });
    }
    first
        .reader
        .get_ref()
        .shutdown(std::net::Shutdown::Write)
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(10);
    let _served = loop {
        let mut next = engine.client();
        match next.next(Duration::from_secs(5)).expect("an answer") {
            EngineMessage::Hello { .. } => break next,
            other => assert!(Instant::now() < deadline, "still {other:?}"),
        }
        std::thread::sleep(Duration::from_millis(50));
    };

    // The first one still gets every answer, and then the end.
    let mut pongs = 0;
    while let Some(message) = first.next(Duration::from_secs(10)) {
        if matches!(message, EngineMessage::Pong { .. }) {
            pongs += 1;
        }
    }
    assert_eq!(pongs, PINGS);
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
    {"symbol":"AAA","tick_size":"0.05","size_increment":"5","quote_currency":"USD","start_price":"50.00","top_size":"20",
     "description":"Triple A","asset_class":"Equity","category":"Test"},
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
        expires_at: None,
        command_id: command_id.into(),
        account: account.into(),
        symbol: symbol.into(),
        side: side.into(),
        order_type: "limit".into(),
        quantity: qty.into(),
        price: Some(price.into()),
        trigger_price: None,
        stop_in_market: StopInMarket::Reject,
        custody: Custody::Venue,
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
    assert_eq!(
        accounts,
        &[
            sim_account("NET-1", "netting"),
            sim_account("HEDGE-1", "hedging"),
            sim_account("DEFAULT-1", "netting")
        ]
    );
    let every_account = vec!["NET-1".to_owned(), "HEDGE-1".into(), "DEFAULT-1".into()];
    assert_eq!(
        instruments,
        &[
            InstrumentInfo {
                symbol: "AAA".into(),
                kind: "cfd".into(),
                tick_size: "0.05".into(),
                price_precision: 2,
                size_increment: "5".into(),
                size_precision: 0,
                quote_currency: "USD".into(),
                lot_size: None,
                description: Some("Triple A".into()),
                attributes: [
                    ("asset_class".to_owned(), "Equity".to_owned()),
                    ("category".to_owned(), "Test".to_owned())
                ]
                .into(),
                accounts: every_account.clone(),
            },
            InstrumentInfo {
                symbol: "EUR".into(),
                kind: "cfd".into(),
                tick_size: "0.0001".into(),
                price_precision: 4,
                size_increment: "1000".into(),
                size_precision: 0,
                quote_currency: "USD".into(),
                lot_size: None,
                description: None,
                attributes: Default::default(),
                accounts: every_account,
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
            } if symbol == "EUR" => Some((
                ask.clone(),
                bid_size.clone().unwrap(),
                ask_size.clone().unwrap(),
            )),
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

/// S3/S4: a simulated quote carries its sizes and a `ts_init` equal to its own timestamp.
#[test]
fn a_simulated_quote_carries_its_sizes_and_a_ts_init_equal_to_its_ts_event() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = script_engine(1000, &[]);
    let mut c = engine.client();
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        m.iter()
            .filter(|x| matches!(x, EngineMessage::Quote { .. }))
            .count()
            >= 3
    });
    let quotes: Vec<_> = msgs
        .iter()
        .filter_map(|m| match m {
            EngineMessage::Quote {
                account,
                symbol,
                bid_size,
                ask_size,
                ts_event,
                ts_init,
                ..
            } => Some((
                account.clone(),
                symbol.clone(),
                bid_size.clone(),
                ask_size.clone(),
                *ts_event,
                *ts_init,
            )),
            _ => None,
        })
        .collect();
    assert!(quotes.len() >= 3, "{msgs:?}");
    for (account, symbol, bid_size, ask_size, ts_event, ts_init) in &quotes {
        assert_eq!((account.as_deref(), symbol.as_str()), (None, "SYN"));
        assert_eq!(bid_size.as_deref(), Some("10"));
        assert_eq!(ask_size.as_deref(), Some("10"));
        assert_eq!(
            *ts_init,
            Some(*ts_event),
            "the simulated series uses its own ts for both"
        );
    }
    // The timestamps still increase strictly (ts_event behavior is unchanged).
    assert!(quotes.windows(2).all(|w| w[0].4 < w[1].4));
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
    assert_eq!(
        top("EUR"),
        (s("1.0850"), s("1.0851"), Some(s("3000")), Some(s("3000")))
    );
    assert_eq!(
        top("AAA"),
        (s("50.00"), s("50.05"), Some(s("20")), Some(s("20")))
    );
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

// ---- order types and partial fills (gateway-v1 T2: S4, S5) ----

/// A script made of `(line, repeat)` pairs; the engine holds the last line forever.
fn script_text(parts: &[(&str, usize)]) -> String {
    parts
        .iter()
        .map(|(line, n)| format!("{line}\n").repeat(*n))
        .collect()
}

fn engine_with_script(text: &str) -> Engine {
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("script.txt");
    std::fs::write(&script, text).unwrap();
    let script_arg = format!("SYN={}", script.to_str().unwrap());
    Engine::spawn_in(
        dir,
        &["--script", script_arg.as_str(), "--interval-ms", "100"],
    )
}

fn typed(
    command_id: &str,
    side: &str,
    qty: &str,
    order_type: &str,
    price: Option<&str>,
    trigger_price: Option<&str>,
) -> GatewayMessage {
    GatewayMessage::SubmitOrder {
        expires_at: None,
        command_id: command_id.into(),
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        side: side.into(),
        order_type: order_type.into(),
        quantity: qty.into(),
        price: price.map(Into::into),
        trigger_price: trigger_price.map(Into::into),
        stop_in_market: StopInMarket::Reject,
        custody: Custody::Venue,
    }
}

/// `(event, status)` of every order event, in order.
fn statuses(msgs: &[EngineMessage]) -> Vec<(OrderEventKind, OrderStatus)> {
    order_events(msgs)
        .into_iter()
        .map(|m| match m {
            EngineMessage::OrderEvent { event, status, .. } => (*event, *status),
            _ => unreachable!(),
        })
        .collect()
}

fn fill_of(m: &EngineMessage) -> (Option<&str>, Option<&str>) {
    let EngineMessage::OrderEvent {
        last_px, last_qty, ..
    } = m
    else {
        panic!("not an order event: {m:?}");
    };
    (last_px.as_deref(), last_qty.as_deref())
}

#[test]
fn a_market_order_fills_at_the_top_of_book_without_resting() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 2000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&typed(ID1, "buy", "3", "market", None, None));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Filled)
    });
    assert!(
        msgs.iter().any(|m| matches!(
            m,
            EngineMessage::CommandReceived { command_id, duplicate: false, .. } if command_id == ID1
        )),
        "{msgs:?}"
    );
    let evs = statuses(&msgs);
    assert_eq!(
        evs.first(),
        Some(&(OrderEventKind::Submitted, OrderStatus::Submitted))
    );
    assert_eq!(
        evs.last(),
        Some(&(OrderEventKind::Filled, OrderStatus::Filled))
    );
    assert!(
        !evs.iter().any(|(e, _)| matches!(
            e,
            OrderEventKind::Triggered | OrderEventKind::PartiallyFilled
        )),
        "{evs:?}"
    );
    let filled = order_events(&msgs).into_iter().last().unwrap();
    assert_eq!(
        fill_of(filled),
        (Some("100.25"), Some("3")),
        "bought at the ask"
    );
    let EngineMessage::OrderEvent {
        filled_qty,
        leaves_qty,
        avg_px,
        position_id,
        ..
    } = filled
    else {
        unreachable!()
    };
    assert_eq!(
        (
            filled_qty.as_deref(),
            leaves_qty.as_deref(),
            avg_px.as_deref()
        ),
        (Some("3"), Some("0"), Some("100.25"))
    );
    assert!(position_id.is_some());
}

/// Quotes sit at ask 100.25 for 60 steps, then the ask rises to 100.75 and stays there.
fn rising_script() -> String {
    script_text(&[("100.00", 60), ("100.50", 2000)])
}

#[test]
fn a_stop_market_order_rests_until_triggered_then_fills_as_a_market_order() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&rising_script());
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&typed(ID1, "buy", "2", "stop", None, Some("100.75")));
    let msgs = c.read_resting_then("100.00", Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Filled)
    });
    // NautilusTrader emits no `triggered` for a stop-market order: accepted goes straight to the fill.
    assert_eq!(
        statuses(&msgs),
        vec![
            (OrderEventKind::Submitted, OrderStatus::Submitted),
            (OrderEventKind::Accepted, OrderStatus::Accepted),
            (OrderEventKind::Filled, OrderStatus::Filled),
        ],
        "{msgs:?}"
    );
    let evs = order_events(&msgs);
    assert_eq!(fill_of(evs[2]), (Some("100.75"), Some("2")));
    // It rested while the ask was below the trigger.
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
fn a_stop_limit_order_triggers_then_fills_when_its_limit_allows() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&rising_script());
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&typed(
        ID1,
        "buy",
        "2",
        "stop_limit",
        Some("101.00"),
        Some("100.75"),
    ));
    let msgs = c.read_resting_then("100.00", Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Filled)
    });
    assert_eq!(
        statuses(&msgs),
        vec![
            (OrderEventKind::Submitted, OrderStatus::Submitted),
            (OrderEventKind::Accepted, OrderStatus::Accepted),
            (OrderEventKind::Triggered, OrderStatus::Triggered),
            (OrderEventKind::Filled, OrderStatus::Filled),
        ],
        "{msgs:?}"
    );
    assert_eq!(fill_of(order_events(&msgs)[3]), (Some("100.75"), Some("2")));
}

#[test]
fn a_triggered_stop_limit_order_keeps_working_when_its_limit_does_not_cross() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&rising_script());
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    // Limit 100.25 is below the 100.75 ask the trigger needs: it triggers and rests.
    c.send(&typed(
        ID1,
        "buy",
        "2",
        "stop_limit",
        Some("100.25"),
        Some("100.75"),
    ));
    let mut msgs = c.read_resting_then("100.00", Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Triggered)
    });
    msgs.extend(c.read_until(Duration::from_secs(2), |_| false));
    assert_eq!(
        statuses(&msgs),
        vec![
            (OrderEventKind::Submitted, OrderStatus::Submitted),
            (OrderEventKind::Accepted, OrderStatus::Accepted),
            (OrderEventKind::Triggered, OrderStatus::Triggered),
        ],
        "triggered is not terminal and nothing fills: {msgs:?}"
    );
}

#[test]
fn invalid_field_combinations_and_off_tick_prices_never_reach_nautilus_trader() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 2000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    let cases = [
        typed(ID1, "buy", "1", "market", Some("100.25"), None),
        typed(ID1, "buy", "1", "market", None, Some("100.75")),
        typed(ID1, "buy", "1", "limit", None, None),
        typed(ID1, "buy", "1", "limit", Some("99.75"), Some("100.75")),
        typed(ID1, "buy", "1", "stop", None, None),
        typed(ID1, "buy", "1", "stop", Some("99.75"), Some("100.75")),
        typed(ID1, "buy", "1", "stop_limit", Some("101.00"), None),
        typed(ID1, "buy", "1", "stop_limit", None, Some("100.75")),
        typed(ID1, "buy", "1", "stop", None, Some("100.80")),
        typed(
            ID1,
            "buy",
            "1",
            "stop_limit",
            Some("101.10"),
            Some("100.75"),
        ),
        typed(
            ID1,
            "buy",
            "1",
            "stop_limit",
            Some("101.00"),
            Some("100.80"),
        ),
        typed(ID1, "buy", "1", "stop", None, Some("0")),
        typed(ID1, "buy", "1", "iceberg", Some("99.75"), None),
    ];
    for msg in &cases {
        c.send(msg);
        let msgs = read_settled(
            &mut c,
            Duration::from_secs(10),
            |m| !error_codes(m).is_empty(),
            Duration::from_millis(300),
        );
        assert_eq!(
            error_codes(&msgs),
            vec![(Some(ID1.to_owned()), ErrorCode::InvalidValue)],
            "{msg:?}: {msgs:?}"
        );
        assert!(
            order_events(&msgs).is_empty()
                && !msgs
                    .iter()
                    .any(|m| matches!(m, EngineMessage::CommandReceived { .. })),
            "{msg:?} must not reach NautilusTrader: {msgs:?}"
        );
    }
    // The command id was never reserved: a valid order with it goes through.
    c.send(&typed(ID1, "buy", "1", "market", None, None));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Filled)
    });
    assert!(error_codes(&msgs).is_empty(), "{msgs:?}");
}

/// Top of book is 10 until two dips: first the ask is 99.75 with only 4 offered, later with 6.
fn dip_script() -> String {
    script_text(&[
        ("100.00", 60),
        ("99.50 4", 1),
        ("100.00", 25),
        ("99.50 6", 1),
        ("100.00", 2000),
    ])
}

#[test]
fn a_fill_larger_than_the_top_of_book_is_partial_and_the_order_keeps_working() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&dip_script());
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&typed(ID1, "buy", "10", "limit", Some("99.75"), None));
    let msgs = c.read_resting_then("100.00", Duration::from_secs(60), |m| {
        kinds(m).contains(&OrderEventKind::Filled)
    });
    assert_eq!(
        statuses(&msgs),
        vec![
            (OrderEventKind::Submitted, OrderStatus::Submitted),
            (OrderEventKind::Accepted, OrderStatus::Accepted),
            (
                OrderEventKind::PartiallyFilled,
                OrderStatus::PartiallyFilled
            ),
            (OrderEventKind::Filled, OrderStatus::Filled),
        ],
        "{msgs:?}"
    );
    let evs = order_events(&msgs);
    let detail = |m: &EngineMessage| {
        let EngineMessage::OrderEvent {
            last_px,
            last_qty,
            trade_id,
            position_id,
            filled_qty,
            leaves_qty,
            avg_px,
            ..
        } = m
        else {
            unreachable!()
        };
        (
            last_px.clone(),
            last_qty.clone(),
            trade_id.clone(),
            position_id.clone(),
            filled_qty.clone(),
            leaves_qty.clone(),
            avg_px.clone(),
        )
    };
    let (p_px, p_qty, p_trade, p_pos, p_filled, p_leaves, p_avg) = detail(evs[2]);
    assert_eq!(
        (
            p_px.as_deref(),
            p_qty.as_deref(),
            p_filled.as_deref(),
            p_leaves.as_deref(),
            p_avg.as_deref()
        ),
        (
            Some("99.75"),
            Some("4"),
            Some("4"),
            Some("6"),
            Some("99.75")
        )
    );
    let (f_px, f_qty, f_trade, f_pos, f_filled, f_leaves, f_avg) = detail(evs[3]);
    assert_eq!(
        (
            f_px.as_deref(),
            f_qty.as_deref(),
            f_filled.as_deref(),
            f_leaves.as_deref(),
            f_avg.as_deref()
        ),
        (
            Some("99.75"),
            Some("6"),
            Some("10"),
            Some("0"),
            Some("99.75")
        )
    );
    assert!(
        p_trade.is_some() && f_trade.is_some() && p_trade != f_trade,
        "one trade id per fill"
    );
    assert!(
        p_pos.is_some() && p_pos == f_pos,
        "both fills belong to one position"
    );
    // The dip between the two fills left the order resting: quotes arrived between them.
    let first = msgs
        .iter()
        .position(|m| {
            matches!(
                m,
                EngineMessage::OrderEvent {
                    event: OrderEventKind::PartiallyFilled,
                    ..
                }
            )
        })
        .unwrap();
    let second = msgs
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
        msgs[first..second]
            .iter()
            .any(|m| matches!(m, EngineMessage::Quote { .. }))
    );
}

#[test]
fn a_partial_fill_alone_is_not_terminal_and_nothing_else_follows() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // One dip only: the order stays partially filled.
    let engine = engine_with_script(&script_text(&[
        ("100.00", 60),
        ("99.50 4", 1),
        ("100.00", 2000),
    ]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&typed(ID1, "buy", "10", "limit", Some("99.75"), None));
    let mut msgs = c.read_resting_then("100.00", Duration::from_secs(60), |m| {
        kinds(m).contains(&OrderEventKind::PartiallyFilled)
    });
    msgs.extend(c.read_until(Duration::from_secs(2), |_| false));
    assert_eq!(
        statuses(&msgs).last(),
        Some(&(
            OrderEventKind::PartiallyFilled,
            OrderStatus::PartiallyFilled
        )),
        "{msgs:?}"
    );
    assert!(!kinds(&msgs).contains(&OrderEventKind::Filled));
}

#[test]
fn a_stop_already_in_the_market_is_rejected_with_nautilus_traders_reason() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 2000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    // The ask is 100.25: a buy trigger at or below it is already in the market.
    for (id, ty, price) in [(ID1, "stop", None), (ID2, "stop_limit", Some("101.00"))] {
        c.send(&typed(id, "buy", "1", ty, price, Some("100.25")));
        let msgs = c.read_until(Duration::from_secs(30), |m| {
            kinds(m).contains(&OrderEventKind::Rejected)
        });
        assert!(error_codes(&msgs).is_empty(), "not an error: {msgs:?}");
        assert!(
            msgs.iter().any(|m| matches!(
                m,
                EngineMessage::CommandReceived { command_id, duplicate: false, .. } if command_id == id
            )),
            "{msgs:?}"
        );
        let last = *order_events(&msgs).last().unwrap();
        let EngineMessage::OrderEvent {
            event,
            status,
            reason,
            ..
        } = last
        else {
            unreachable!()
        };
        assert_eq!(
            (*event, *status),
            (OrderEventKind::Rejected, OrderStatus::Rejected)
        );
        let reason = reason.as_deref().unwrap_or_default();
        assert!(
            reason.contains("was in the market")
                && reason.contains("rejected because of configuration"),
            "{reason}"
        );
    }
}

#[test]
fn a_market_order_larger_than_the_top_of_book_fills_in_two_steps() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // Ask 100.25 offers 4 only; the remainder fills at one tick of slippage.
    let engine = engine_with_script(&script_text(&[("100.00 4", 2000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&typed(ID1, "buy", "10", "market", None, None));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Filled)
    });
    let evs = order_events(&msgs);
    let fills: Vec<_> = evs
        .iter()
        .filter(|m| {
            matches!(
                m,
                EngineMessage::OrderEvent {
                    event: OrderEventKind::PartiallyFilled | OrderEventKind::Filled,
                    ..
                }
            )
        })
        .collect();
    assert_eq!(fills.len(), 2, "{msgs:?}");
    assert_eq!(fill_of(fills[0]), (Some("100.25"), Some("4")));
    assert_eq!(fill_of(fills[1]), (Some("100.50"), Some("6")));
    let EngineMessage::OrderEvent {
        event,
        status,
        filled_qty,
        leaves_qty,
        avg_px,
        ..
    } = fills[1]
    else {
        unreachable!()
    };
    assert_eq!(
        (*event, *status),
        (OrderEventKind::Filled, OrderStatus::Filled)
    );
    assert_eq!(
        (
            filled_qty.as_deref(),
            leaves_qty.as_deref(),
            avg_px.as_deref()
        ),
        (Some("10"), Some("0"), Some("100.4"))
    );
}

#[test]
fn a_position_average_is_formatted_like_the_orders_average_not_rounded_to_the_tick() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // Ask 100.25 offers 10; the 2 left fill at one tick of slippage, 100.50: the average is 100.291666...
    let engine = engine_with_script(&script_text(&[("100.00 10", 2000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&typed(ID1, "buy", "12", "market", None, None));
    let mut msgs = Vec::new();
    read_into(&mut c, &mut msgs, |m| {
        kinds(m).contains(&OrderEventKind::Filled)
    });
    read_position_events(&mut c, &mut msgs, 2);
    let order_avg = order_events(&msgs)
        .into_iter()
        .filter_map(|m| match m {
            EngineMessage::OrderEvent {
                event: OrderEventKind::Filled,
                avg_px,
                ..
            } => avg_px.clone(),
            _ => None,
        })
        .next_back()
        .expect("the filled event carries avg_px");
    assert_eq!(order_avg, "100.291666667");
    let ps = positions(&msgs);
    assert_eq!(
        ps.iter()
            .map(|p| (p.event, p.quantity.as_str(), p.avg_px_open.as_str()))
            .collect::<Vec<_>>(),
        vec![
            (PositionEventKind::Opened, "10", "100.25"),
            (PositionEventKind::Changed, "12", "100.291666667"),
        ],
        "{msgs:?}"
    );
}

#[test]
fn an_off_grid_quantity_is_invalid_value_for_every_order_type() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 2000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    for msg in [
        typed(ID1, "buy", "1.5", "market", None, None),
        typed(ID1, "buy", "0", "stop", None, Some("100.75")),
        typed(
            ID1,
            "buy",
            "2.5",
            "stop_limit",
            Some("101.00"),
            Some("100.75"),
        ),
    ] {
        c.send(&msg);
        let msgs = read_settled(
            &mut c,
            Duration::from_secs(10),
            |m| !error_codes(m).is_empty(),
            Duration::from_millis(300),
        );
        assert_eq!(
            error_codes(&msgs),
            vec![(Some(ID1.to_owned()), ErrorCode::InvalidValue)],
            "{msg:?}: {msgs:?}"
        );
    }
}

// ---- per-event values (gateway-v1 T2 fix batch) ------------------------------------------------

const FRACTIONAL_SYN: &str = r#"{
  "accounts":[{"id":"NET-1","oms":"netting","currency":"USD","starting_balance":"500000"}],
  "instruments":[
    {"symbol":"SYN","tick_size":"0.25","size_increment":"0.01","quote_currency":"USD","start_price":"100.00","top_size":"10"}]}"#;

/// Fails fast, with a clear message, when the scripted price event already happened by the time the order
/// rested: a slow start, not a defect of the engine. `bid` is the price the script holds before the event.
fn assert_rested_before_the_price_event(msgs: &[EngineMessage], bid: &str) {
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
        .unwrap_or_else(|| panic!("the order was never accepted: {msgs:?}"));
    assert!(
        bids_of(&msgs[..accepted_at], "SYN")
            .iter()
            .all(|b| b == bid),
        "startup was too slow: the scripted price event passed before the order rested: {msgs:?}"
    );
}

#[test]
fn every_event_carries_the_orders_values_as_of_that_event() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // The limit does not cross after the trigger, so the order triggers and rests with nothing filled.
    let engine = config_engine(
        FRACTIONAL_SYN,
        &[("SYN", &script_text(&[("100.00", 120), ("100.50", 2000)]))],
        &[],
    );
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&typed_for_fractional());
    let mut msgs = c.read_resting_then("100.00", Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Triggered)
    });
    msgs.extend(c.read_until(Duration::from_secs(1), |_| false));
    assert_eq!(
        statuses(&msgs),
        vec![
            (OrderEventKind::Submitted, OrderStatus::Submitted),
            (OrderEventKind::Accepted, OrderStatus::Accepted),
            (OrderEventKind::Triggered, OrderStatus::Triggered),
        ],
        "each event has its own status, in order: {msgs:?}"
    );
    // `triggered` is sent in the quote step that triggered the order, not one interval later.
    let triggered_at = msgs
        .iter()
        .position(|m| {
            matches!(
                m,
                EngineMessage::OrderEvent {
                    event: OrderEventKind::Triggered,
                    ..
                }
            )
        })
        .unwrap();
    assert!(
        bids_of(&msgs[..triggered_at], "SYN")
            .iter()
            .filter(|b| *b == "100.50")
            .count()
            <= 1,
        "triggered came a quote step late: {msgs:?}"
    );
    for m in order_events(&msgs) {
        let EngineMessage::OrderEvent {
            event,
            filled_qty,
            leaves_qty,
            avg_px,
            ..
        } = m
        else {
            unreachable!()
        };
        assert_eq!(
            (
                filled_qty.as_deref(),
                leaves_qty.as_deref(),
                avg_px.as_deref()
            ),
            (Some("0.00"), Some("1.50"), None),
            "{event:?} quantities, in the instrument's precision"
        );
    }
}

fn typed_for_fractional() -> GatewayMessage {
    let GatewayMessage::SubmitOrder {
        command_id,
        symbol,
        side,
        order_type,
        quantity,
        price,
        trigger_price,
        ..
    } = typed(
        ID1,
        "buy",
        "1.50",
        "stop_limit",
        Some("100.25"),
        Some("100.75"),
    )
    else {
        unreachable!()
    };
    GatewayMessage::SubmitOrder {
        expires_at: None,
        command_id,
        account: "NET-1".into(),
        symbol,
        side,
        order_type,
        quantity,
        price,
        trigger_price,
        stop_in_market: StopInMarket::Reject,
        custody: Custody::Venue,
    }
}

// ---- engine failures end the process (gateway-v1 T3, step 0a) ----------------------------------

/// Starts an engine with a debug-build-only fault (`TICKBREW_ENGINE_FAULT`, compiled out of release builds), lets
/// a client connect, sends one order and returns the engine and the client.
fn faulty_engine_after_one_order(fault: &str) -> (Engine, Client) {
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("script.txt");
    std::fs::write(&script, "100.00\n".repeat(2000)).unwrap();
    let script_arg = format!("SYN={}", script.to_str().unwrap());
    let engine = Engine::spawn_env(
        dir,
        &["--script", script_arg.as_str(), "--interval-ms", "100"],
        &[("TICKBREW_ENGINE_FAULT", fault)],
    );
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&submit(ID1, "SIM-001", "buy", "1", "99.75"));
    (engine, c)
}

#[cfg(debug_assertions)]
fn assert_engine_ended_with_failure(mut engine: Engine, mut c: Client) {
    let code = engine.wait_exit(Duration::from_secs(20));
    assert!(
        matches!(code, Some(code) if code != 0),
        "a failed driver or an order-event invariant must end the engine with a nonzero status, got {code:?}"
    );
    // The socket closed: whatever was queued is drained and then the stream ends.
    let _ = c.read_until(Duration::from_secs(5), |_| false);
    assert!(
        c.next(Duration::from_millis(500)).is_none(),
        "the connection must be closed"
    );
}

#[cfg(debug_assertions)]
#[test]
fn a_driver_panic_ends_the_engine_with_a_nonzero_status() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (engine, c) = faulty_engine_after_one_order("driver-panic");
    assert_engine_ended_with_failure(engine, c);
}

#[cfg(debug_assertions)]
#[test]
fn an_order_event_invariant_failure_ends_the_engine_with_a_nonzero_status() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (engine, c) = faulty_engine_after_one_order("order-invariant");
    assert_engine_ended_with_failure(engine, c);
}

/// Release builds compile the fault hook out: the variable is ignored and the engine keeps running.
#[cfg(not(debug_assertions))]
#[test]
fn the_fault_variable_is_ignored_in_release_builds() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (mut engine, mut c) = faulty_engine_after_one_order("driver-panic");
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Accepted)
    });
    assert!(kinds(&msgs).contains(&OrderEventKind::Accepted), "{msgs:?}");
    assert_eq!(engine.wait_exit(Duration::from_secs(2)), None);
}

#[test]
fn without_a_fault_the_same_order_leaves_the_engine_running() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("script.txt");
    std::fs::write(&script, "100.00\n".repeat(2000)).unwrap();
    let script_arg = format!("SYN={}", script.to_str().unwrap());
    let mut engine = Engine::spawn_in(
        dir,
        &["--script", script_arg.as_str(), "--interval-ms", "100"],
    );
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&submit(ID1, "SIM-001", "buy", "1", "99.75"));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Accepted)
    });
    assert!(kinds(&msgs).contains(&OrderEventKind::Accepted), "{msgs:?}");
    assert_eq!(engine.wait_exit(Duration::from_secs(2)), None);
}

// ---- cancel and modify (gateway-v1 T3: S6, S7) ---------------------------------------------------

const ID4: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b04";
const ID5: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b05";

fn cancel_msg(command_id: &str, order_command_id: &str) -> GatewayMessage {
    GatewayMessage::CancelOrder {
        command_id: command_id.into(),
        account: "SIM-001".into(),
        order_command_id: order_command_id.into(),
    }
}

fn modify_msg(
    command_id: &str,
    order_command_id: &str,
    quantity: Option<&str>,
    price: Option<&str>,
    trigger_price: Option<&str>,
) -> GatewayMessage {
    GatewayMessage::ModifyOrder {
        expires_at: None,
        command_id: command_id.into(),
        account: "SIM-001".into(),
        order_command_id: order_command_id.into(),
        quantity: quantity.map(Into::into),
        price: price.map(Into::into),
        trigger_price: trigger_price.map(Into::into),
        stop_in_market: StopInMarket::Reject,
    }
}

/// A resting buy limit of 10 at 99.75 (the script holds 100.00 for a long time), a client that saw it accepted,
/// and the order's `client_order_id`.
fn resting_limit() -> (Engine, Client, String) {
    let engine = engine_with_script(&script_text(&[("100.00", 4000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&typed(ID1, "buy", "10", "limit", Some("99.75"), None));
    let msgs = c.read_resting_then("100.00", Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Accepted)
    });
    let client_order_id = received_for(&msgs, ID1).expect("the submit was received").0;
    (engine, c, client_order_id)
}

/// `(client_order_id, duplicate)` of the `command_received` that answers `command_id`.
fn received_for(msgs: &[EngineMessage], command_id: &str) -> Option<(String, bool)> {
    msgs.iter().find_map(|m| match m {
        EngineMessage::CommandReceived {
            command_id: id,
            client_order_id,
            duplicate,
        } if id.eq_ignore_ascii_case(command_id) => Some((client_order_id.clone(), *duplicate)),
        _ => None,
    })
}

/// `(code, message)` of every `error` that answers `command_id`.
fn errors_for(msgs: &[EngineMessage], command_id: &str) -> Vec<(ErrorCode, String)> {
    msgs.iter()
        .filter_map(|m| match m {
            EngineMessage::Error {
                command_id: Some(id),
                code,
                message,
            } if id.eq_ignore_ascii_case(command_id) => Some((*code, message.clone())),
            _ => None,
        })
        .collect()
}

/// The first order event of `kind`.
fn first_event(msgs: &[EngineMessage], kind: OrderEventKind) -> &EngineMessage {
    order_events(msgs)
        .into_iter()
        .find(|m| matches!(m, EngineMessage::OrderEvent { event, .. } if *event == kind))
        .unwrap_or_else(|| panic!("no {kind:?} event in {msgs:?}"))
}

/// The cause, status and reason of an order event.
fn cause_status_reason(m: &EngineMessage) -> (Option<&str>, OrderStatus, Option<&str>) {
    let EngineMessage::OrderEvent {
        cause_command_id,
        status,
        reason,
        ..
    } = m
    else {
        panic!("not an order event: {m:?}");
    };
    (cause_command_id.as_deref(), *status, reason.as_deref())
}

/// Nothing but quotes arrives for a while.
fn assert_quiet(c: &mut Client, window: Duration) {
    let msgs = c.read_until(window, |_| false);
    let rest: Vec<_> = msgs
        .iter()
        .filter(|m| !matches!(m, EngineMessage::Quote { .. }))
        .collect();
    assert!(rest.is_empty(), "unexpected messages: {rest:?}");
}

#[test]
fn cancel_of_a_resting_limit_is_received_then_canceled_with_its_cause() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (_engine, mut c, order) = resting_limit();
    c.send(&cancel_msg(ID2, ID1));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Canceled)
    });
    assert_eq!(received_for(&msgs, ID2), Some((order, false)));
    // The 0.69 sandbox goes straight to `canceled`: it emits no `pending_cancel`.
    assert_eq!(
        statuses(&msgs),
        vec![(OrderEventKind::Canceled, OrderStatus::Canceled)],
        "{msgs:?}"
    );
    let canceled = first_event(&msgs, OrderEventKind::Canceled);
    assert_eq!(
        cause_status_reason(canceled),
        (Some(ID2), OrderStatus::Canceled, None)
    );
    let EngineMessage::OrderEvent {
        command_id,
        filled_qty,
        venue_order_id,
        ..
    } = canceled
    else {
        unreachable!()
    };
    assert_eq!(command_id, ID1, "events carry the order's submit command");
    assert_eq!(filled_qty.as_deref(), Some("0"));
    assert_eq!(venue_order_id.as_deref(), Some("SIM1-0-1"));
    let received_at = msgs
        .iter()
        .position(|m| matches!(m, EngineMessage::CommandReceived { .. }))
        .unwrap();
    let canceled_at = msgs
        .iter()
        .position(|m| matches!(m, EngineMessage::OrderEvent { .. }))
        .unwrap();
    assert!(received_at < canceled_at, "command_received comes first");
    assert_quiet(&mut c, Duration::from_secs(1));
}

#[test]
fn cancel_of_a_filled_order_is_invalid_state_and_reaches_nothing() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 4000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&typed(ID1, "buy", "1", "market", None, None));
    // The fill brings one position event; wait for it so that the quiet check below sees nothing of the fill.
    let mut filled = Vec::new();
    read_position_events(&mut c, &mut filled, 1);
    assert!(
        kinds(&filled).contains(&OrderEventKind::Filled),
        "{filled:?}"
    );
    c.send(&cancel_msg(ID2, ID1));
    let msgs = c.read_until(Duration::from_secs(5), |m| !errors_for(m, ID2).is_empty());
    assert_eq!(
        errors_for(&msgs, ID2)
            .iter()
            .map(|(code, _)| *code)
            .collect::<Vec<_>>(),
        [ErrorCode::InvalidState],
        "{msgs:?}"
    );
    assert!(received_for(&msgs, ID2).is_none(), "{msgs:?}");
    assert_quiet(&mut c, Duration::from_secs(1));
}

#[test]
fn modify_of_a_resting_limit_updates_it_with_the_new_values() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (_engine, mut c, order) = resting_limit();
    c.send(&modify_msg(ID2, ID1, Some("5"), Some("99.50"), None));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Updated)
    });
    assert_eq!(received_for(&msgs, ID2), Some((order, false)));
    // The 0.69 sandbox goes straight to `updated`: it emits no `pending_update`.
    assert_eq!(
        statuses(&msgs),
        vec![(OrderEventKind::Updated, OrderStatus::Accepted)],
        "{msgs:?}"
    );
    let updated = first_event(&msgs, OrderEventKind::Updated);
    assert_eq!(
        cause_status_reason(updated),
        (Some(ID2), OrderStatus::Accepted, None)
    );
    let EngineMessage::OrderEvent {
        quantity,
        price,
        trigger_price,
        leaves_qty,
        ..
    } = updated
    else {
        unreachable!()
    };
    assert_eq!(
        (
            quantity.as_deref(),
            price.as_deref(),
            trigger_price.as_deref(),
            leaves_qty.as_deref()
        ),
        (Some("5"), Some("99.50"), None, Some("5"))
    );
    // The order keeps working: a cancel is still accepted, and a second modify while none is in flight too.
    c.send(&modify_msg(ID3, ID1, None, Some("99.25"), None));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Updated)
    });
    let EngineMessage::OrderEvent {
        quantity, price, ..
    } = first_event(&msgs, OrderEventKind::Updated)
    else {
        unreachable!()
    };
    assert_eq!(
        (quantity.as_deref(), price.as_deref()),
        (Some("5"), Some("99.25")),
        "a modify without a quantity keeps the current one"
    );
}

#[test]
fn modify_of_a_resting_stop_moves_its_trigger() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 4000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&typed(ID1, "buy", "2", "stop", None, Some("100.75")));
    c.read_resting_then("100.00", Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Accepted)
    });
    c.send(&modify_msg(ID2, ID1, None, None, Some("101.25")));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Updated)
    });
    let updated = first_event(&msgs, OrderEventKind::Updated);
    assert_eq!(
        cause_status_reason(updated),
        (Some(ID2), OrderStatus::Accepted, None)
    );
    let EngineMessage::OrderEvent {
        quantity,
        price,
        trigger_price,
        ..
    } = updated
    else {
        unreachable!()
    };
    assert_eq!(
        (
            quantity.as_deref(),
            price.as_deref(),
            trigger_price.as_deref()
        ),
        (Some("2"), None, Some("101.25"))
    );
}

#[test]
fn modify_moving_a_stop_trigger_into_the_market_is_rejected_and_the_order_keeps_working() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&rising_script());
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&typed(ID1, "buy", "2", "stop", None, Some("100.75")));
    c.read_resting_then("100.00", Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Accepted)
    });
    // The ask is 100.25: a buy stop at 100.25 is already in the market.
    c.send(&modify_msg(ID2, ID1, None, None, Some("100.25")));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::ModifyRejected)
    });
    assert!(received_for(&msgs, ID2).is_some(), "{msgs:?}");
    let rejected = first_event(&msgs, OrderEventKind::ModifyRejected);
    let (cause, status, reason) = cause_status_reason(rejected);
    assert_eq!((cause, status), (Some(ID2), OrderStatus::Accepted));
    let reason = reason.expect("NautilusTrader's reason");
    assert!(
        reason.contains("new stop px of 100.25 was in the market"),
        "{reason}"
    );
    assert!(!kinds(&msgs).contains(&OrderEventKind::Updated), "{msgs:?}");
    // Unchanged: it still fires at its original 100.75 when the ask gets there.
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Filled)
    });
    assert_eq!(
        fill_of(order_events(&msgs).last().unwrap()),
        (Some("100.75"), Some("2"))
    );
}

#[test]
fn modify_below_the_filled_quantity_is_rejected_with_nautilus_traders_reason() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // One dip offers 4 at 99.75, then the book moves away for good: the order stays partially filled.
    let engine = engine_with_script(&script_text(&[
        ("100.00", 60),
        ("99.50 4", 1),
        ("100.00", 4000),
    ]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&typed(ID1, "buy", "10", "limit", Some("99.75"), None));
    c.read_resting_then("100.00", Duration::from_secs(60), |m| {
        kinds(m).contains(&OrderEventKind::PartiallyFilled)
    });
    c.send(&modify_msg(ID2, ID1, Some("3"), None, None));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::ModifyRejected)
    });
    let (cause, status, reason) =
        cause_status_reason(first_event(&msgs, OrderEventKind::ModifyRejected));
    assert_eq!((cause, status), (Some(ID2), OrderStatus::PartiallyFilled));
    assert!(
        reason.is_some_and(|r| r.contains("below filled quantity")),
        "{reason:?}"
    );
    // A cancel of a partially filled order cancels what is left and keeps what was filled.
    c.send(&cancel_msg(ID3, ID1));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Canceled)
    });
    let canceled = first_event(&msgs, OrderEventKind::Canceled);
    assert_eq!(
        cause_status_reason(canceled),
        (Some(ID3), OrderStatus::Canceled, None)
    );
    let EngineMessage::OrderEvent { filled_qty, .. } = canceled else {
        unreachable!()
    };
    assert_eq!(filled_qty.as_deref(), Some("4"));
}

#[test]
fn a_modify_the_order_cannot_take_is_refused_before_nautilus_trader() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (_engine, mut c, _) = resting_limit();
    // A market order (already filled here) cannot be modified: invalid_state, whatever the fields are.
    c.send(&typed(ID4, "buy", "1", "market", None, None));
    c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Filled)
    });
    let cases = [
        (
            modify_msg(ID2, ID4, None, Some("99.50"), None),
            ErrorCode::InvalidState,
        ),
        // The limit order takes no trigger price; the grid and the increment are the instrument's.
        (
            modify_msg(ID3, ID1, None, None, Some("101.00")),
            ErrorCode::InvalidValue,
        ),
        (
            modify_msg(ID3, ID1, None, Some("99.80"), None),
            ErrorCode::InvalidValue,
        ),
        (
            modify_msg(ID3, ID1, Some("1.5"), None, None),
            ErrorCode::InvalidValue,
        ),
        (
            modify_msg(ID3, ID1, None, None, None),
            ErrorCode::InvalidValue,
        ),
        (
            modify_msg(ID3, ID1, Some("0"), None, None),
            ErrorCode::InvalidValue,
        ),
        (
            modify_msg(ID3, ID5, None, Some("99.50"), None),
            ErrorCode::UnknownOrder,
        ),
    ];
    for (msg, code) in cases {
        let GatewayMessage::ModifyOrder { command_id, .. } = &msg else {
            unreachable!()
        };
        let command_id = command_id.clone();
        c.send(&msg);
        let msgs = c.read_until(Duration::from_secs(5), |m| {
            !errors_for(m, &command_id).is_empty()
        });
        assert_eq!(
            errors_for(&msgs, &command_id)
                .iter()
                .map(|(c, _)| *c)
                .collect::<Vec<_>>(),
            [code],
            "{msg:?}: {msgs:?}"
        );
        assert!(received_for(&msgs, &command_id).is_none(), "{msg:?}");
    }
    // Nothing above reserved a place: the same order takes a valid modify at once.
    c.send(&modify_msg(ID3, ID1, None, Some("99.50"), None));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Updated)
    });
    assert!(received_for(&msgs, ID3).is_some(), "{msgs:?}");
    // Stop orders take no price.
    c.send(&typed(ID5, "buy", "1", "stop", None, Some("100.75")));
    c.read_until(Duration::from_secs(30), |m| {
        kinds(m)
            .iter()
            .filter(|k| **k == OrderEventKind::Accepted)
            .count()
            >= 1
    });
    let stop_id = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b06";
    c.send(&modify_msg(stop_id, ID5, None, Some("99.50"), None));
    let msgs = c.read_until(Duration::from_secs(5), |m| {
        !errors_for(m, stop_id).is_empty()
    });
    assert_eq!(
        errors_for(&msgs, stop_id)
            .iter()
            .map(|(c, _)| *c)
            .collect::<Vec<_>>(),
        [ErrorCode::InvalidValue]
    );
}

#[test]
fn a_second_cancel_while_one_is_in_flight_is_invalid_state() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (_engine, mut c, _) = resting_limit();
    // Back to back: whether or not the first has already been answered, only one cancel is ever accepted.
    c.send(&cancel_msg(ID2, ID1));
    c.send(&cancel_msg(ID3, ID1));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Canceled) && !errors_for(m, ID3).is_empty()
    });
    assert!(received_for(&msgs, ID2).is_some(), "{msgs:?}");
    assert!(received_for(&msgs, ID3).is_none(), "{msgs:?}");
    assert_eq!(
        errors_for(&msgs, ID3)
            .iter()
            .map(|(c, _)| *c)
            .collect::<Vec<_>>(),
        [ErrorCode::InvalidState]
    );
    assert_eq!(
        cause_status_reason(first_event(&msgs, OrderEventKind::Canceled)).0,
        Some(ID2)
    );
    assert_quiet(&mut c, Duration::from_secs(1));
}

#[test]
fn a_repeated_cancel_or_modify_command_id_is_a_duplicate_with_no_other_effect() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (_engine, mut c, order) = resting_limit();
    c.send(&modify_msg(ID2, ID1, None, Some("99.50"), None));
    c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Updated)
    });
    // The same modify again (any case, other values): answered as a duplicate, never applied again.
    c.send(&modify_msg(
        &ID2.to_ascii_uppercase(),
        ID1,
        None,
        Some("99.25"),
        None,
    ));
    let msgs = c.read_until(Duration::from_secs(5), |m| received_for(m, ID2).is_some());
    assert_eq!(received_for(&msgs, ID2), Some((order.clone(), true)));
    assert_quiet(&mut c, Duration::from_secs(1));
    c.send(&cancel_msg(ID3, ID1));
    c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Canceled)
    });
    // Idempotency wins over the order being closed now.
    c.send(&cancel_msg(ID3, ID1));
    let msgs = c.read_until(Duration::from_secs(5), |m| received_for(m, ID3).is_some());
    assert_eq!(received_for(&msgs, ID3), Some((order, true)));
    assert!(errors_for(&msgs, ID3).is_empty(), "{msgs:?}");
    assert_quiet(&mut c, Duration::from_secs(1));
}

#[test]
fn a_command_id_cannot_be_reused_for_another_type_or_target() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (_engine, mut c, _) = resting_limit();
    c.send(&typed(ID4, "buy", "10", "limit", Some("99.75"), None));
    c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Accepted)
    });
    c.send(&cancel_msg(ID2, ID1));
    c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Canceled)
    });
    let invalid_value = |msgs: &[EngineMessage], id: &str| {
        assert_eq!(
            errors_for(msgs, id)
                .iter()
                .map(|(c, _)| *c)
                .collect::<Vec<_>>(),
            [ErrorCode::InvalidValue],
            "{id}: {msgs:?}"
        );
        assert!(received_for(msgs, id).is_none(), "{id}: {msgs:?}");
    };
    // The cancel's id on another order, as a modify, and as a new submit; the submit's id as a cancel.
    for msg in [
        cancel_msg(ID2, ID4),
        modify_msg(ID2, ID4, None, Some("99.50"), None),
        typed(ID2, "buy", "1", "limit", Some("99.75"), None),
        cancel_msg(ID1, ID4),
        modify_msg(ID1, ID4, None, Some("99.50"), None),
    ] {
        let id = match &msg {
            GatewayMessage::CancelOrder { command_id, .. }
            | GatewayMessage::ModifyOrder { command_id, .. }
            | GatewayMessage::SubmitOrder { command_id, .. }
            | GatewayMessage::ClosePosition { command_id, .. }
            | GatewayMessage::KeepSide { command_id, .. } => command_id.clone(),
            GatewayMessage::SetAccountSettings { .. }
            | GatewayMessage::PanicClose { .. }
            | GatewayMessage::CancelExternalOrder { .. }
            | GatewayMessage::QueryCommand { .. }
            | GatewayMessage::Ping { .. } => unreachable!(),
        };
        c.send(&msg);
        let msgs = c.read_until(Duration::from_secs(5), |m| !errors_for(m, &id).is_empty());
        invalid_value(&msgs, &id);
    }
    // The second order was never touched.
    c.send(&cancel_msg(ID3, ID4));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Canceled)
    });
    assert_eq!(
        cause_status_reason(first_event(&msgs, OrderEventKind::Canceled)).0,
        Some(ID3)
    );
}

#[test]
fn a_reused_command_id_is_invalid_value_before_any_target_or_type_refusal() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (_engine, mut c, _) = resting_limit();
    // A market order: it cannot be modified.
    c.send(&typed(ID4, "buy", "1", "market", None, None));
    c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Filled)
    });
    c.send(&modify_msg(ID2, ID1, None, Some("99.50"), None));
    c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Updated)
    });
    let unknown_order = fresh(0x7e);
    let other_account = |msg: GatewayMessage| match msg {
        GatewayMessage::SubmitOrder {
            command_id,
            symbol,
            side,
            order_type,
            quantity,
            price,
            trigger_price,
            stop_in_market,
            custody,
            ..
        } => GatewayMessage::SubmitOrder {
            expires_at: None,
            command_id,
            account: "SIM-002".into(),
            symbol,
            side,
            order_type,
            quantity,
            price,
            trigger_price,
            stop_in_market,
            custody,
        },
        other => other,
    };
    for msg in [
        // The modify's id as a cancel of an order that does not exist (was `unknown_order`).
        cancel_msg(ID2, &unknown_order),
        // ... and as a modify of the market order (was `invalid_state`).
        modify_msg(ID2, ID4, None, Some("99.50"), None),
        // The first submit's id again, for another account.
        other_account(submit(ID1, "SIM-001", "buy", "10", "99.75")),
    ] {
        let id = match &msg {
            GatewayMessage::CancelOrder { command_id, .. }
            | GatewayMessage::ModifyOrder { command_id, .. }
            | GatewayMessage::SubmitOrder { command_id, .. }
            | GatewayMessage::ClosePosition { command_id, .. }
            | GatewayMessage::KeepSide { command_id, .. } => command_id.clone(),
            GatewayMessage::SetAccountSettings { .. }
            | GatewayMessage::PanicClose { .. }
            | GatewayMessage::CancelExternalOrder { .. }
            | GatewayMessage::QueryCommand { .. }
            | GatewayMessage::Ping { .. } => unreachable!(),
        };
        c.send(&msg);
        let msgs = c.read_until(Duration::from_secs(5), |m| !errors_for(m, &id).is_empty());
        assert_eq!(
            errors_for(&msgs, &id)
                .iter()
                .map(|(c, _)| *c)
                .collect::<Vec<_>>(),
            [ErrorCode::InvalidValue],
            "{id}: {msgs:?}"
        );
        assert!(received_for(&msgs, &id).is_none(), "{id}: {msgs:?}");
    }
    // The same kind on the same target is still a duplicate, whatever else is true now.
    c.send(&modify_msg(ID2, ID1, None, Some("99.25"), None));
    let msgs = c.read_until(Duration::from_secs(5), |m| received_for(m, ID2).is_some());
    assert_eq!(received_for(&msgs, ID2).map(|r| r.1), Some(true));
}

/// A fresh UUID per `n`.
fn fresh(n: u8) -> String {
    format!("0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b{n:02x}")
}

#[test]
fn cancel_and_modify_of_an_unknown_order_or_account_are_errors() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (_engine, mut c, _) = resting_limit();
    let other_account = |msg: GatewayMessage, account: &str| match msg {
        GatewayMessage::CancelOrder {
            command_id,
            order_command_id,
            ..
        } => GatewayMessage::CancelOrder {
            command_id,
            account: account.into(),
            order_command_id,
        },
        GatewayMessage::ModifyOrder {
            command_id,
            order_command_id,
            quantity,
            price,
            trigger_price,
            stop_in_market,
            ..
        } => GatewayMessage::ModifyOrder {
            expires_at: None,
            command_id,
            account: account.into(),
            order_command_id,
            quantity,
            price,
            trigger_price,
            stop_in_market,
        },
        other => other,
    };
    // A modify that names the order, to have a command id that is not an order's.
    c.send(&modify_msg(ID2, ID1, None, Some("99.50"), None));
    c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Updated)
    });
    let cases = [
        (cancel_msg(&fresh(0x10), ID5), ErrorCode::UnknownOrder),
        // The order exists, but not on that account.
        (
            other_account(cancel_msg(&fresh(0x11), ID1), "SIM-002"),
            ErrorCode::UnknownOrder,
        ),
        (
            other_account(cancel_msg(&fresh(0x12), ID1), "SIM-009"),
            ErrorCode::UnknownAccount,
        ),
        (
            other_account(
                modify_msg(&fresh(0x13), ID1, None, Some("99.50"), None),
                "SIM-002",
            ),
            ErrorCode::UnknownOrder,
        ),
        (
            other_account(
                modify_msg(&fresh(0x14), ID1, None, Some("99.50"), None),
                "SIM-009",
            ),
            ErrorCode::UnknownAccount,
        ),
        // The id of a modify names no order.
        (cancel_msg(&fresh(0x15), ID2), ErrorCode::UnknownOrder),
    ];
    for (msg, code) in cases {
        let (GatewayMessage::CancelOrder { command_id, .. }
        | GatewayMessage::ModifyOrder { command_id, .. }) = &msg
        else {
            unreachable!()
        };
        let id = command_id.clone();
        c.send(&msg);
        let msgs = c.read_until(Duration::from_secs(5), |m| !errors_for(m, &id).is_empty());
        assert_eq!(
            errors_for(&msgs, &id)
                .iter()
                .map(|(c, _)| *c)
                .collect::<Vec<_>>(),
            [code],
            "{msg:?}"
        );
    }
    // Refusals reserved nothing: the order is still cancelable, with an id a refusal used.
    c.send(&cancel_msg(&fresh(0x10), ID1));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Canceled)
    });
    assert!(received_for(&msgs, &fresh(0x10)).is_some(), "{msgs:?}");
}

#[test]
fn every_cancel_and_modify_is_logged_before_dispatch_even_when_refused() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("script.txt");
    std::fs::write(&script, "100.00\n".repeat(4000)).unwrap();
    let script_arg = format!("SYN={}", script.to_str().unwrap());
    let log = dir.path().join("commands.ndjson");
    let log_arg = log.to_str().unwrap().to_owned();
    let engine = Engine::spawn_in(
        dir,
        &[
            "--script",
            script_arg.as_str(),
            "--interval-ms",
            "100",
            "--command-log",
            log_arg.as_str(),
        ],
    );
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&typed(ID1, "buy", "10", "limit", Some("99.75"), None));
    c.read_resting_then("100.00", Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Accepted)
    });
    c.send(&modify_msg(ID2, ID1, None, Some("99.50"), None));
    c.send(&cancel_msg(ID3, ID5)); // refused: unknown order
    c.send(&cancel_msg(ID4, ID1));
    c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Canceled)
    });
    let text = std::fs::read_to_string(&log).unwrap();
    let types: Vec<String> = text
        .lines()
        .map(|l| {
            serde_json::from_str::<serde_json::Value>(l).unwrap()["type"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(
        types,
        [
            "submit_order",
            "modify_order",
            "cancel_order",
            "cancel_order"
        ]
    );
}

// ---- positions (gateway-v1 T4: S8) ----

/// One `position_event`, flattened for assertions.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Pos {
    event: PositionEventKind,
    account: String,
    symbol: String,
    position_id: String,
    side: PositionSide,
    quantity: String,
    avg_px_open: String,
    avg_px_close: Option<String>,
    realized_pnl: String,
    currency: String,
    closed: bool,
    ts_opened: u64,
    ts_event: u64,
}

fn positions(msgs: &[EngineMessage]) -> Vec<Pos> {
    msgs.iter()
        .filter_map(|m| match m {
            EngineMessage::PositionEvent {
                event,
                account,
                symbol,
                position_id,
                side,
                quantity,
                avg_px_open,
                avg_px_close,
                realized_pnl,
                currency,
                ts_opened,
                ts_closed,
                ts_event,
                ..
            } => Some(Pos {
                event: *event,
                account: account.clone(),
                symbol: symbol.clone(),
                position_id: position_id.clone(),
                side: *side,
                quantity: quantity.clone(),
                avg_px_open: avg_px_open.clone(),
                avg_px_close: avg_px_close.clone(),
                realized_pnl: realized_pnl.clone(),
                currency: currency.clone(),
                closed: ts_closed.is_some(),
                ts_opened: *ts_opened,
                ts_event: *ts_event,
            }),
            _ => None,
        })
        .collect()
}

/// The `position_id` of every fill, in order.
fn fill_position_ids(msgs: &[EngineMessage]) -> Vec<String> {
    order_events(msgs)
        .into_iter()
        .filter_map(|m| match m {
            EngineMessage::OrderEvent {
                last_px: Some(_),
                position_id,
                ..
            } => Some(position_id.clone().expect("a fill carries its position_id")),
            _ => None,
        })
        .collect()
}

/// Reads into `all` until `done(all)` holds, under the usual 30 s timeout.
fn read_into(
    c: &mut Client,
    all: &mut Vec<EngineMessage>,
    done: impl Fn(&[EngineMessage]) -> bool,
) {
    if done(all) {
        return;
    }
    let seen = all.clone();
    let mut got = c.read_until(Duration::from_secs(30), |m| {
        let mut now = seen.clone();
        now.extend_from_slice(m);
        done(&now)
    });
    all.append(&mut got);
}

/// True once a quote follows the last fill. The engine sends messages in order, so every position event of
/// that fill has already arrived, and none follows it unless the engine sends it later.
fn quote_after_last_fill(msgs: &[EngineMessage]) -> bool {
    let last_fill = msgs.iter().rposition(|m| {
        matches!(
            m,
            EngineMessage::OrderEvent {
                last_px: Some(_),
                ..
            }
        )
    });
    last_fill.is_some_and(|at| {
        msgs[at..]
            .iter()
            .any(|m| matches!(m, EngineMessage::Quote { .. }))
    })
}

/// Reads until `events` position events have arrived and a quote has followed the last fill, which proves
/// that no further position event came with it.
fn read_position_events(c: &mut Client, all: &mut Vec<EngineMessage>, events: usize) {
    read_into(c, all, |m| {
        positions(m).len() >= events && quote_after_last_fill(m)
    });
}

/// Sends each market order in turn and waits until its fill and the position events it brings have arrived,
/// and returns everything read. `(side, quantity, position events it brings)` per order, all on `SIM-001` /
/// `SYN`.
fn market_orders(c: &mut Client, orders: &[(&str, &str, usize)]) -> Vec<EngineMessage> {
    let ids = [ID1, ID2, ID3, ID4, ID5];
    let mut all = Vec::new();
    let mut events = 0;
    for (i, (side, qty, brings)) in orders.iter().enumerate() {
        c.send(&typed(ids[i], side, qty, "market", None, None));
        events += brings;
        read_into(c, &mut all, |m| fill_position_ids(m).len() > i);
        read_position_events(c, &mut all, events);
    }
    all
}

#[test]
fn a_netting_position_opens_changes_and_closes_with_the_fills_position_id() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 2000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    let msgs = market_orders(
        &mut c,
        &[("buy", "4", 1), ("buy", "2", 1), ("sell", "6", 1)],
    );
    for message in &msgs {
        if matches!(message, EngineMessage::PositionEvent { .. }) {
            let wire = serde_json::to_value(message).unwrap();
            assert!(wire.get("venue_avg_px_open").is_none(), "{wire}");
        }
    }
    let ps = positions(&msgs);
    let ids = fill_position_ids(&msgs);
    assert_eq!(ids.len(), 3, "{msgs:?}");
    assert!(
        ids.iter().all(|i| *i == ids[0]),
        "netting keeps one id: {ids:?}"
    );
    let pos = |event, side, qty: &str, close: Option<&str>, pnl: &str, closed| Pos {
        event,
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        position_id: ids[0].clone(),
        side,
        quantity: qty.into(),
        avg_px_open: "100.25".into(),
        avg_px_close: close.map(Into::into),
        realized_pnl: pnl.into(),
        currency: "USD".into(),
        closed,
        ts_opened: ps[0].ts_opened,
        ts_event: 0,
    };
    let strip = |p: &Pos| Pos {
        ts_event: 0,
        ..p.clone()
    };
    assert_eq!(
        ps.iter().map(strip).collect::<Vec<_>>(),
        vec![
            pos(
                PositionEventKind::Opened,
                PositionSide::Long,
                "4",
                None,
                "0.00",
                false
            ),
            pos(
                PositionEventKind::Changed,
                PositionSide::Long,
                "6",
                None,
                "0.00",
                false
            ),
            pos(
                PositionEventKind::Closed,
                PositionSide::Flat,
                "0",
                Some("100"),
                "-1.50",
                true
            ),
        ],
        "{msgs:?}"
    );
    assert!(ps[0].ts_opened > 0 && ps[0].ts_event >= ps[0].ts_opened);
    assert!(ps.windows(2).all(|w| w[0].ts_event <= w[1].ts_event));
}

#[test]
fn a_netting_flip_and_a_reopen_are_pinned_to_what_nautilus_trader_emits() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 2000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    // Long 4, then sell 6 (a flip), then buy 2 (closes the short 2), then buy 3 (opens again).
    let msgs = market_orders(
        &mut c,
        &[
            ("buy", "4", 1),
            ("sell", "6", 2),
            ("buy", "2", 1),
            ("buy", "3", 1),
        ],
    );
    let summary: Vec<_> = positions(&msgs)
        .into_iter()
        .map(|p| {
            (
                p.event,
                p.side,
                p.quantity,
                p.avg_px_open,
                p.avg_px_close,
                p.realized_pnl,
                p.closed,
            )
        })
        .collect();
    let row = |event, side, qty: &str, open: &str, close: Option<&str>, pnl: &str, closed| {
        (
            event,
            side,
            qty.to_owned(),
            open.to_owned(),
            close.map(str::to_owned),
            pnl.to_owned(),
            closed,
        )
    };
    // NautilusTrader 0.69, netting: a flip is the old position closed at its full size, then a new one
    // opened with the remainder; a closed position that trades again opens afresh. All of them keep the
    // one position_id of the instrument, which every fill also carries.
    assert_eq!(
        summary,
        vec![
            row(
                PositionEventKind::Opened,
                PositionSide::Long,
                "4",
                "100.25",
                None,
                "0.00",
                false
            ),
            row(
                PositionEventKind::Closed,
                PositionSide::Flat,
                "0",
                "100.25",
                Some("100"),
                "-1.00",
                true
            ),
            row(
                PositionEventKind::Opened,
                PositionSide::Short,
                "2",
                "100",
                None,
                "0.00",
                false
            ),
            row(
                PositionEventKind::Closed,
                PositionSide::Flat,
                "0",
                "100",
                Some("100.25"),
                "-0.50",
                true
            ),
            row(
                PositionEventKind::Opened,
                PositionSide::Long,
                "3",
                "100.25",
                None,
                "0.00",
                false
            ),
        ],
        "{msgs:?}"
    );
    let ids = fill_position_ids(&msgs);
    assert_eq!(ids.len(), 4);
    assert!(
        positions(&msgs).iter().all(|p| p.position_id == ids[0])
            && ids.iter().all(|i| *i == ids[0]),
        "one position_id for the whole netting history: {ids:?}"
    );
}

const HEDGING_ACCOUNT: &str = r#"{
  "accounts":[{"id":"HEDGE-1","oms":"hedging","currency":"USD","starting_balance":"500000"}],
  "instruments":[{"symbol":"AAA","tick_size":"0.05","size_increment":"5","quote_currency":"USD","start_price":"50.00","top_size":"20"}]}"#;

#[test]
fn a_hedging_account_opens_a_new_position_per_opening_fill() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = config_engine(HEDGING_ACCOUNT, &[("AAA", "50.00\n")], &[]);
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    let mut all = Vec::new();
    for (i, id) in [ID1, ID2].into_iter().enumerate() {
        c.send(&submit_for(id, "HEDGE-1", "AAA", "buy", "5", "50.50"));
        all.extend(c.read_until(Duration::from_secs(30), |m| {
            let mut seen = all.clone();
            seen.extend_from_slice(m);
            fill_position_ids(&seen).len() > i
        }));
    }
    read_position_events(&mut c, &mut all, 2);
    let ids = fill_position_ids(&all);
    assert_eq!(ids.len(), 2, "{all:?}");
    assert_ne!(ids[0], ids[1], "hedging: one position per opening fill");
    let ps = positions(&all);
    assert_eq!(
        ps.iter()
            .map(|p| (
                p.event,
                p.position_id.clone(),
                p.account.clone(),
                p.quantity.clone()
            ))
            .collect::<Vec<_>>(),
        vec![
            (
                PositionEventKind::Opened,
                ids[0].clone(),
                "HEDGE-1".into(),
                "5".into()
            ),
            (
                PositionEventKind::Opened,
                ids[1].clone(),
                "HEDGE-1".into(),
                "5".into()
            ),
        ],
        "{all:?}"
    );
}

#[test]
fn a_hedging_sell_without_a_position_id_is_pinned_to_what_nautilus_trader_does() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = config_engine(HEDGING_ACCOUNT, &[("AAA", "50.00\n")], &[]);
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    let mut all = Vec::new();
    c.send(&submit_for(ID1, "HEDGE-1", "AAA", "buy", "5", "50.50"));
    all.extend(c.read_until(Duration::from_secs(30), |m| {
        !fill_position_ids(m).is_empty()
    }));
    c.send(&submit_for(ID2, "HEDGE-1", "AAA", "sell", "5", "49.50"));
    all.extend(c.read_until(Duration::from_secs(30), |m| {
        let mut seen = all.clone();
        seen.extend_from_slice(m);
        fill_position_ids(&seen).len() >= 2
    }));
    read_position_events(&mut c, &mut all, 2);
    // NautilusTrader 0.69, hedging: a sell with no position_id does not reduce the open long; it opens a
    // second position, a short, with its own id. Closing a hedged position needs its position_id.
    let ids = fill_position_ids(&all);
    assert_eq!(ids.len(), 2, "{all:?}");
    assert_ne!(ids[0], ids[1]);
    assert_eq!(
        positions(&all)
            .into_iter()
            .map(|p| (p.event, p.side, p.quantity, p.position_id))
            .collect::<Vec<_>>(),
        vec![
            (
                PositionEventKind::Opened,
                PositionSide::Long,
                "5".to_owned(),
                ids[0].clone()
            ),
            (
                PositionEventKind::Opened,
                PositionSide::Short,
                "5".to_owned(),
                ids[1].clone()
            ),
        ],
        "{all:?}"
    );
}

#[test]
fn each_position_event_carries_the_values_as_of_that_event() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&dip_script());
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    // A buy limit of 10 fills 4 at 99.75 on the first dip and 6 more at the second.
    c.send(&typed(ID1, "buy", "10", "limit", Some("99.75"), None));
    let mut msgs = c.read_resting_then("100.00", Duration::from_secs(60), |m| {
        kinds(m).contains(&OrderEventKind::Filled)
    });
    read_position_events(&mut c, &mut msgs, 2);
    let ps = positions(&msgs);
    assert_eq!(
        ps.iter()
            .map(|p| (p.event, p.quantity.as_str(), p.avg_px_open.as_str(), p.side))
            .collect::<Vec<_>>(),
        vec![
            (PositionEventKind::Opened, "4", "99.75", PositionSide::Long),
            (
                PositionEventKind::Changed,
                "10",
                "99.75",
                PositionSide::Long
            ),
        ],
        "{msgs:?}"
    );
    assert!(ps[0].ts_event < ps[1].ts_event);
    assert!(ps.iter().all(|p| p.position_id == ps[0].position_id));
}

// ---- stop moved or placed into the market (gateway-v1 T6: S12) ----

fn with_choice(mut msg: GatewayMessage, choice: StopInMarket) -> GatewayMessage {
    if let GatewayMessage::SubmitOrder { stop_in_market, .. }
    | GatewayMessage::ModifyOrder { stop_in_market, .. } = &mut msg
    {
        *stop_in_market = choice;
    }
    msg
}

/// The wire name of a serializable enum value.
fn wire<T: serde::Serialize>(value: &T) -> String {
    serde_json::to_value(value)
        .unwrap()
        .as_str()
        .unwrap()
        .to_owned()
}

/// What happened to the orders, in order, as `<order label>:<event>` for an order event (with `<-<cause label>`
/// when the event carries a cause), `conv:<stage>:<route>` for a conversion and `pos:<event>:<side>` for a
/// position event. `labels` maps a `command_id` to its short label.
fn timeline(msgs: &[EngineMessage], labels: &[(&str, &str)]) -> Vec<String> {
    let label = |id: &str| {
        labels
            .iter()
            .find(|(k, _)| *k == id)
            .map_or_else(|| format!("?{id}"), |(_, v)| (*v).to_owned())
    };
    msgs.iter()
        .filter_map(|m| match m {
            EngineMessage::OrderEvent {
                command_id,
                event,
                cause_command_id,
                ..
            } => Some(match cause_command_id {
                Some(cause) => format!("{}:{}<-{}", label(command_id), wire(event), label(cause)),
                None => format!("{}:{}", label(command_id), wire(event)),
            }),
            EngineMessage::Conversion { stage, route, .. } => {
                Some(format!("conv:{}:{}", wire(stage), wire(route)))
            }
            EngineMessage::PositionEvent { event, side, .. } => {
                Some(format!("pos:{}:{}", wire(event), wire(side)))
            }
            _ => None,
        })
        .collect()
}

/// The conversion lines, in order.
fn conversions(msgs: &[EngineMessage]) -> Vec<&EngineMessage> {
    msgs.iter()
        .filter(|m| matches!(m, EngineMessage::Conversion { .. }))
        .collect()
}

/// `(stage, route, quantity, reduce_only, reason)` of a conversion line, plus the ids it names checked against
/// the expected order, cause and `<order>.m`.
fn conversion_fields<'a>(
    m: &'a EngineMessage,
    order: &str,
    cause: &str,
) -> (
    ConversionStage,
    ConversionRoute,
    Option<&'a str>,
    Option<bool>,
    Option<&'a str>,
) {
    let EngineMessage::Conversion {
        stage,
        account,
        order_command_id,
        cause_command_id,
        market_command_id,
        route,
        quantity,
        reduce_only,
        reason,
    } = m
    else {
        panic!("not a conversion: {m:?}");
    };
    assert_eq!(account, "SIM-001");
    assert_eq!(order_command_id, order);
    assert_eq!(cause_command_id, cause);
    assert_eq!(market_command_id, &format!("{order}.m"));
    (
        *stage,
        *route,
        quantity.as_deref(),
        *reduce_only,
        reason.as_deref(),
    )
}

/// `true` once the market order `<order>.m` has a `filled` event.
fn market_filled(msgs: &[EngineMessage], order: &str) -> bool {
    let id = format!("{order}.m");
    order_events(msgs).iter().any(|m| {
        matches!(m, EngineMessage::OrderEvent { command_id, event: OrderEventKind::Filled, .. } if *command_id == id)
    })
}

/// Events of one order (by `command_id`), in order.
fn events_of<'a>(msgs: &'a [EngineMessage], command_id: &str) -> Vec<&'a EngineMessage> {
    order_events(msgs)
        .into_iter()
        .filter(
            |m| matches!(m, EngineMessage::OrderEvent { command_id: id, .. } if id == command_id),
        )
        .collect()
}

fn fill_qty_of(m: &EngineMessage) -> Option<&str> {
    let EngineMessage::OrderEvent { last_qty, .. } = m else {
        panic!("not an order event: {m:?}");
    };
    last_qty.as_deref()
}

#[test]
fn a_stop_and_a_stop_limit_in_the_market_at_submit_become_market_orders_when_the_choice_is_market()
{
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 4000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    // The ask is 100.25: a buy trigger at or below it is already in the market.
    for (id, ty, price) in [(ID1, "stop", None), (ID2, "stop_limit", Some("101.00"))] {
        c.send(&with_choice(
            typed(id, "buy", "3", ty, price, Some("100.25")),
            StopInMarket::Market,
        ));
        let msgs = c.read_until(Duration::from_secs(30), |m| market_filled(m, id));
        assert!(error_codes(&msgs).is_empty(), "{msgs:?}");
        let m_id = format!("{id}.m");
        let events: Vec<_> = timeline(&msgs, &[(id, "stop"), (&m_id, "mkt")])
            .into_iter()
            .filter(|e| !e.starts_with("pos:"))
            .collect();
        // NautilusTrader's own answer first, unchanged; then the conversion; then the market order.
        assert_eq!(
            &events[..3],
            ["stop:submitted", "stop:rejected", "conv:started:direct"],
            "{events:?}"
        );
        assert!(
            events[3..].iter().all(|e| e.starts_with("mkt:")),
            "{events:?}"
        );
        assert_eq!(events[3], "mkt:submitted");
        assert_eq!(events.last().map(String::as_str), Some("mkt:filled"));
        let (stage, route, quantity, reduce_only, reason) =
            conversion_fields(conversions(&msgs)[0], id, id);
        assert_eq!(
            (stage, route, quantity, reduce_only, reason),
            (
                ConversionStage::Started,
                ConversionRoute::Direct,
                Some("3"),
                Some(false),
                None
            )
        );
        let rejected = first_event(&msgs, OrderEventKind::Rejected);
        let (cause, status, reason) = cause_status_reason(rejected);
        assert_eq!((cause, status), (None, OrderStatus::Rejected));
        assert!(
            reason.unwrap().contains("was in the market"),
            "NautilusTrader's reason is forwarded unchanged"
        );
        // The market order is a market order of the same account, symbol and side for the submit's quantity.
        let fills: Vec<_> = events_of(&msgs, &m_id)
            .into_iter()
            .filter(|m| fill_of(m).0.is_some())
            .collect();
        assert_eq!(fill_of(fills[0]), (Some("100.25"), Some("3")), "{msgs:?}");
        let EngineMessage::OrderEvent {
            account,
            symbol,
            client_order_id,
            cause_command_id,
            ..
        } = fills[0]
        else {
            unreachable!()
        };
        assert_eq!((account.as_str(), symbol.as_str()), ("SIM-001", "SYN"));
        assert!(cause_command_id.is_none());
        let stop_coid = received_for(&msgs, id).unwrap().0;
        assert_ne!(*client_order_id, stop_coid, "a different order");
    }
}

#[test]
fn a_stop_in_the_market_at_submit_with_the_choice_reject_is_only_rejected() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 4000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    for (id, ty, price) in [(ID1, "stop", None), (ID2, "stop_limit", Some("101.00"))] {
        c.send(&typed(id, "buy", "3", ty, price, Some("100.25")));
        let msgs = c.read_until(Duration::from_secs(30), |m| {
            kinds(m).contains(&OrderEventKind::Rejected)
        });
        assert_eq!(
            timeline(&msgs, &[(id, "stop")]),
            ["stop:submitted", "stop:rejected"]
        );
        assert_quiet(&mut c, Duration::from_secs(1));
    }
}

#[test]
fn a_non_in_market_refusal_is_not_converted_even_when_the_choice_is_market() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 4000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    // The risk engine denies a stop it cannot afford; the stop's trigger is in the market all the same.
    c.send(&with_choice(
        typed(ID1, "buy", "20000", "stop", None, Some("100.25")),
        StopInMarket::Market,
    ));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Denied)
    });
    assert_eq!(timeline(&msgs, &[(ID1, "stop")]), ["stop:denied"]);
    assert_quiet(&mut c, Duration::from_secs(1));
    // A stop that is not in the market is just accepted.
    c.send(&with_choice(
        typed(ID2, "buy", "1", "stop", None, Some("101.00")),
        StopInMarket::Market,
    ));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Accepted)
    });
    assert_eq!(
        timeline(&msgs, &[(ID2, "stop")]),
        ["stop:submitted", "stop:accepted"]
    );
    assert_quiet(&mut c, Duration::from_secs(1));
}

/// Long 4 on `SIM-001` (market buy `ID1` filled at 100.25, position opened), then a resting sell stop `ID2` of
/// `stop_qty` at 99.00 (the bid is 100.00, so it rests). Returns everything read so far.
fn long_four_with_a_resting_sell_stop(c: &mut Client, stop_qty: &str) -> Vec<EngineMessage> {
    c.send(&typed(ID1, "buy", "4", "market", None, None));
    let mut all = Vec::new();
    read_into(c, &mut all, |m| {
        fill_position_ids(m).len() == 1 && quote_after_last_fill(m)
    });
    c.send(&typed(ID2, "sell", stop_qty, "stop", None, Some("99.00")));
    read_into(c, &mut all, |m| {
        kinds(m)
            .iter()
            .filter(|k| **k == OrderEventKind::Accepted)
            .count()
            >= 2
    });
    all
}

#[test]
fn a_pure_exit_modified_into_the_market_is_a_reduce_only_market_and_the_cancel_together() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 4000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    let mut all = long_four_with_a_resting_sell_stop(&mut c, "4");
    // The bid is 100.00: a sell stop at 100.00 is already in the market.
    c.send(&with_choice(
        modify_msg(ID3, ID2, None, None, Some("100.00")),
        StopInMarket::Market,
    ));
    read_into(&mut c, &mut all, |m| {
        market_filled(m, ID2)
            && kinds(m).contains(&OrderEventKind::Canceled)
            && quote_after_last_fill(m)
    });
    assert!(error_codes(&all).is_empty(), "{all:?}");
    assert!(received_for(&all, ID3).is_some());
    let labels = [
        (ID1, "buy"),
        (ID2, "stop"),
        (ID3, "mod"),
        ("0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b02.m", "mkt"),
    ];
    let events = timeline(&all, &labels);
    // The first buy and its position, the stop, then the refusal forwarded unchanged and the conversion.
    let at = events
        .iter()
        .position(|e| e == "stop:modify_rejected<-mod")
        .unwrap();
    assert_eq!(events[at + 1], "conv:started:together", "{events:?}");
    let after: Vec<_> = events[at + 2..].to_vec();
    // Both go out together: the reduce-only market order fills and the stop is canceled, in whichever order
    // NautilusTrader's queues answer them.
    assert!(after.contains(&"mkt:filled".to_owned()), "{after:?}");
    assert!(after.contains(&"stop:canceled".to_owned()), "{after:?}");
    assert!(
        !after.iter().any(|e| e.starts_with("stop:canceled<-")),
        "the engine's own cancel has no cause: {after:?}"
    );
    let (stage, route, quantity, reduce_only, reason) =
        conversion_fields(conversions(&all)[0], ID2, ID3);
    assert_eq!(
        (stage, route, quantity, reduce_only, reason),
        (
            ConversionStage::Started,
            ConversionRoute::Together,
            Some("4"),
            Some(true),
            None
        )
    );
    // The market order sold 4 at the bid; the stop ended canceled with no cause; the position closed flat.
    let m_id = format!("{ID2}.m");
    let fills: Vec<_> = events_of(&all, &m_id)
        .into_iter()
        .filter(|m| fill_of(m).0.is_some())
        .collect();
    assert_eq!(fill_of(fills[0]), (Some("100.00"), Some("4")), "{all:?}");
    let canceled = first_event(&all, OrderEventKind::Canceled);
    let (cause, status, _) = cause_status_reason(canceled);
    assert_eq!((cause, status), (None, OrderStatus::Canceled));
    let ps = positions(&all);
    assert_eq!(
        ps.iter().map(|p| (p.event, p.side)).collect::<Vec<_>>(),
        [
            (PositionEventKind::Opened, PositionSide::Long),
            (PositionEventKind::Closed, PositionSide::Flat)
        ],
        "never short: {ps:?}"
    );
    assert_eq!(ps[1].quantity, "0");
    assert_quiet(&mut c, Duration::from_secs(1));
}

#[test]
fn a_stop_larger_than_the_position_is_canceled_first_and_then_a_market_order_for_what_was_left() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 4000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    let mut all = long_four_with_a_resting_sell_stop(&mut c, "6");
    c.send(&with_choice(
        modify_msg(ID3, ID2, None, None, Some("100.00")),
        StopInMarket::Market,
    ));
    read_into(&mut c, &mut all, |m| {
        market_filled(m, ID2) && quote_after_last_fill(m)
    });
    assert!(error_codes(&all).is_empty(), "{all:?}");
    let m_label = format!("{ID2}.m");
    let events = timeline(
        &all,
        &[(ID1, "buy"), (ID2, "stop"), (ID3, "mod"), (&m_label, "mkt")],
    );
    let at = events
        .iter()
        .position(|e| e == "stop:modify_rejected<-mod")
        .unwrap();
    let flow: Vec<_> = events[at + 1..]
        .iter()
        .filter(|e| !e.starts_with("pos:"))
        .cloned()
        .collect();
    // The stop is canceled (no cause) before the market order is announced or submitted.
    assert_eq!(flow[0], "conv:started:cancel_first", "{flow:?}");
    let canceled = flow.iter().position(|e| e == "stop:canceled").unwrap();
    let submitted = flow
        .iter()
        .position(|e| e == "conv:market_submitted:cancel_first")
        .unwrap();
    let first_mkt = flow.iter().position(|e| e.starts_with("mkt:")).unwrap();
    assert!(canceled < submitted && submitted < first_mkt, "{flow:?}");
    assert_eq!(flow.last().map(String::as_str), Some("mkt:filled"));
    let lines = conversions(&all);
    assert_eq!(lines.len(), 2);
    assert_eq!(
        conversion_fields(lines[0], ID2, ID3),
        (
            ConversionStage::Started,
            ConversionRoute::CancelFirst,
            None,
            None,
            None
        )
    );
    assert_eq!(
        conversion_fields(lines[1], ID2, ID3),
        (
            ConversionStage::MarketSubmitted,
            ConversionRoute::CancelFirst,
            Some("6"),
            Some(false),
            None
        )
    );
    // The market order is not reduce-only: it sold 6 and the position flipped, as the stop itself would have.
    let m_id = format!("{ID2}.m");
    let fills: Vec<_> = events_of(&all, &m_id)
        .into_iter()
        .filter(|m| fill_of(m).0.is_some())
        .collect();
    assert_eq!(fill_qty_of(fills[0]), Some("6"), "{all:?}");
    let ps: Vec<_> = positions(&all)
        .iter()
        .map(|p| (p.event, p.side, p.quantity.clone()))
        .collect();
    assert_eq!(
        ps,
        [
            (
                PositionEventKind::Opened,
                PositionSide::Long,
                "4".to_owned()
            ),
            (
                PositionEventKind::Closed,
                PositionSide::Flat,
                "0".to_owned()
            ),
            (
                PositionEventKind::Opened,
                PositionSide::Short,
                "2".to_owned()
            ),
        ],
        "{all:?}"
    );
    assert_quiet(&mut c, Duration::from_secs(1));
}

#[test]
fn an_entry_stop_modified_into_the_market_is_canceled_first() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 4000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    // Flat: a buy stop above the market is an entry, not an exit.
    c.send(&typed(ID1, "buy", "2", "stop", None, Some("101.00")));
    c.read_resting_then("100.00", Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Accepted)
    });
    c.send(&with_choice(
        modify_msg(ID2, ID1, None, None, Some("100.25")),
        StopInMarket::Market,
    ));
    let msgs = c.read_until(Duration::from_secs(30), |m| market_filled(m, ID1));
    let lines = conversions(&msgs);
    assert_eq!(
        lines
            .iter()
            .map(|m| conversion_fields(m, ID1, ID2))
            .collect::<Vec<_>>(),
        [
            (
                ConversionStage::Started,
                ConversionRoute::CancelFirst,
                None,
                None,
                None
            ),
            (
                ConversionStage::MarketSubmitted,
                ConversionRoute::CancelFirst,
                Some("2"),
                Some(false),
                None
            ),
        ]
    );
    let m_id = format!("{ID1}.m");
    let fills: Vec<_> = events_of(&msgs, &m_id)
        .into_iter()
        .filter(|m| fill_of(m).0.is_some())
        .collect();
    assert_eq!(fill_of(fills[0]), (Some("100.25"), Some("2")));
}

#[test]
fn a_hedging_account_never_converts_together() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let config = r#"{"accounts":[{"id":"SIM-001","oms":"hedging","currency":"USD","starting_balance":"1000000"}],
        "instruments":[{"symbol":"SYN","tick_size":"0.25","size_increment":"1","quote_currency":"USD","start_price":"100.00","top_size":"10"}]}"#;
    let engine = config_engine(config, &[("SYN", &script_text(&[("100.00", 4000)]))], &[]);
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    let mut all = long_four_with_a_resting_sell_stop(&mut c, "4");
    c.send(&with_choice(
        modify_msg(ID3, ID2, None, None, Some("100.00")),
        StopInMarket::Market,
    ));
    read_into(&mut c, &mut all, |m| {
        market_filled(m, ID2) && quote_after_last_fill(m)
    });
    let lines = conversions(&all);
    assert_eq!(
        lines
            .iter()
            .map(|m| conversion_fields(m, ID2, ID3))
            .collect::<Vec<_>>(),
        [
            (
                ConversionStage::Started,
                ConversionRoute::CancelFirst,
                None,
                None,
                None
            ),
            (
                ConversionStage::MarketSubmitted,
                ConversionRoute::CancelFirst,
                Some("4"),
                Some(false),
                None
            ),
        ]
    );
}

#[test]
fn a_modify_into_the_market_with_the_choice_reject_is_only_modify_rejected() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 4000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    let mut all = long_four_with_a_resting_sell_stop(&mut c, "4");
    c.send(&modify_msg(ID3, ID2, None, None, Some("100.00")));
    read_into(&mut c, &mut all, |m| {
        kinds(m).contains(&OrderEventKind::ModifyRejected)
    });
    assert_quiet(&mut c, Duration::from_secs(1));
    assert!(conversions(&all).is_empty(), "{all:?}");
}

#[test]
fn a_converted_market_order_can_be_canceled_by_its_dot_m_id_and_a_stop_converts_once() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 4000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&with_choice(
        typed(ID1, "buy", "1", "stop", None, Some("100.25")),
        StopInMarket::Market,
    ));
    let msgs = c.read_until(Duration::from_secs(30), |m| market_filled(m, ID1));
    assert!(market_filled(&msgs, ID1));
    // The market order is a known, closed order: a cancel of it is `invalid_state`, an unknown `.m` is not found.
    let m_id = format!("{ID1}.m");
    c.send(&cancel_msg(ID2, &m_id));
    let msgs = c.read_until(Duration::from_secs(10), |m| !errors_for(m, ID2).is_empty());
    assert_eq!(
        errors_for(&msgs, ID2)
            .iter()
            .map(|e| e.0)
            .collect::<Vec<_>>(),
        [ErrorCode::InvalidState],
        "{msgs:?}"
    );
    let unknown = format!("{ID3}.m");
    c.send(&cancel_msg(ID3, &unknown));
    let msgs = c.read_until(Duration::from_secs(10), |m| !errors_for(m, ID3).is_empty());
    assert_eq!(
        errors_for(&msgs, ID3)
            .iter()
            .map(|e| e.0)
            .collect::<Vec<_>>(),
        [ErrorCode::UnknownOrder]
    );
    // A modify of the market order is refused as for any market order.
    c.send(&modify_msg(
        "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b06",
        &m_id,
        Some("2"),
        None,
        None,
    ));
    let msgs = c.read_until(Duration::from_secs(10), |m| {
        !errors_for(m, "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b06").is_empty()
    });
    assert_eq!(
        errors_for(&msgs, "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b06")[0].0,
        ErrorCode::InvalidState
    );
}

/// `account_balance` is NautilusTrader's account state, translated: the starting balance of each account is
/// reported once the node has it, and a client that connects later still receives the latest value of every
/// account (the engine keeps what NautilusTrader reported, it computes nothing).
#[test]
fn account_balance_is_nautilus_account_state_and_is_replayed_to_a_later_connection() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = config_engine(TWO_INSTRUMENTS, &[], &[]);
    let balances = |msgs: &[EngineMessage]| -> Vec<(String, String, String)> {
        let mut found: Vec<_> = msgs
            .iter()
            .filter_map(|m| match m {
                EngineMessage::AccountBalance {
                    account,
                    currency,
                    balance,
                    ..
                } => Some((account.clone(), currency.clone(), balance.clone())),
                _ => None,
            })
            .collect();
        found.sort();
        found.dedup();
        found
    };
    let expected = |id: &str| (id.to_owned(), "USD".to_owned(), "500000.00".to_owned());
    let mut first = engine.client();
    let msgs = first.read_until(Duration::from_secs(60), |m| balances(m).len() >= 3);
    assert!(
        matches!(msgs.first(), Some(EngineMessage::Hello { .. })),
        "hello stays the first message"
    );
    assert_eq!(
        balances(&msgs),
        [
            expected("DEFAULT-1"),
            expected("HEDGE-1"),
            expected("NET-1")
        ]
    );
    drop(first);
    std::thread::sleep(Duration::from_millis(300));
    let mut second = engine.client();
    let msgs = second.read_until(Duration::from_secs(60), |m| balances(m).len() >= 3);
    assert!(matches!(msgs.first(), Some(EngineMessage::Hello { .. })));
    assert_eq!(
        balances(&msgs),
        [
            expected("DEFAULT-1"),
            expected("HEDGE-1"),
            expected("NET-1")
        ],
        "a later connection gets the last reported balance of every account"
    );
}

// ---- local custody: the OrderEmulator holds the order (phase 1, T5: S6) ----

/// The same submit with local custody.
fn local(mut msg: GatewayMessage) -> GatewayMessage {
    if let GatewayMessage::SubmitOrder { custody, .. } = &mut msg {
        *custody = Custody::Local;
    }
    msg
}

/// `(event, status, custody)` of every order event, in order.
fn with_custody(msgs: &[EngineMessage]) -> Vec<(OrderEventKind, OrderStatus, Custody)> {
    order_events(msgs)
        .into_iter()
        .map(|m| match m {
            EngineMessage::OrderEvent {
                event,
                status,
                custody,
                ..
            } => (*event, *status, *custody),
            _ => unreachable!(),
        })
        .collect()
}

/// How many order events of `kind` went out.
fn count_of(msgs: &[EngineMessage], kind: OrderEventKind) -> usize {
    kinds(msgs).iter().filter(|k| **k == kind).count()
}

/// A quote after which the script rose: a buy stop at 100.75 is touched by the ask.
fn local_rising_script() -> String {
    script_text(&[("100.00", 40), ("100.50", 4000)])
}

#[test]
fn a_local_stop_is_emulated_while_the_ask_is_below_the_trigger_then_released_and_filled_once_each()
{
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&local_rising_script());
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&local(typed(ID1, "buy", "2", "stop", None, Some("100.75"))));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Filled)
    });
    assert!(error_codes(&msgs).is_empty(), "{msgs:?}");
    assert!(received_for(&msgs, ID1).is_some(), "{msgs:?}");
    assert_eq!(
        with_custody(&msgs),
        vec![
            (
                OrderEventKind::Emulated,
                OrderStatus::Emulated,
                Custody::Local
            ),
            (
                OrderEventKind::Released,
                OrderStatus::Released,
                Custody::Venue
            ),
            (
                OrderEventKind::Submitted,
                OrderStatus::Submitted,
                Custody::Venue
            ),
            (OrderEventKind::Filled, OrderStatus::Filled, Custody::Venue),
        ],
        "a released stop is a market order: the sandbox fills it without `accepted`: {msgs:?}"
    );
    // It was held, not at the venue, while the quotes stayed below the trigger.
    let at = |kind| {
        msgs.iter()
            .position(|m| matches!(m, EngineMessage::OrderEvent { event, .. } if *event == kind))
            .unwrap()
    };
    assert!(
        msgs[at(OrderEventKind::Emulated)..at(OrderEventKind::Released)]
            .iter()
            .any(|m| matches!(m, EngineMessage::Quote { .. })),
        "released only after a later quote"
    );
    let evs = order_events(&msgs);
    assert_eq!(fill_of(evs[3]), (Some("100.75"), Some("2")));
    // Every event is about the same client order and none repeats.
    for kind in [
        OrderEventKind::Emulated,
        OrderEventKind::Released,
        OrderEventKind::Submitted,
        OrderEventKind::Filled,
    ] {
        assert_eq!(count_of(&msgs, kind), 1, "{kind:?}");
    }
    // Nothing more is said about the order (the position and balance that follow the fill are not order events).
    let later = c.read_until(Duration::from_secs(1), |_| false);
    assert!(order_events(&later).is_empty(), "{later:?}");
}

#[test]
fn a_local_limit_is_held_then_released_at_market_when_the_ask_touches_its_price() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 40), ("99.50", 4000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&local(typed(ID1, "buy", "3", "limit", Some("99.75"), None)));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Filled)
    });
    assert!(error_codes(&msgs).is_empty(), "{msgs:?}");
    let seen = with_custody(&msgs);
    assert_eq!(
        seen[..2],
        [
            (
                OrderEventKind::Emulated,
                OrderStatus::Emulated,
                Custody::Local
            ),
            (
                OrderEventKind::Released,
                OrderStatus::Released,
                Custody::Venue
            ),
        ],
        "{msgs:?}"
    );
    assert_eq!(
        seen[2..].iter().map(|(k, _, _)| *k).collect::<Vec<_>>(),
        vec![OrderEventKind::Submitted, OrderEventKind::Filled],
        "{msgs:?}"
    );
    assert!(seen[2..].iter().all(|(_, _, c)| *c == Custody::Venue));
    for kind in [OrderEventKind::Emulated, OrderEventKind::Released] {
        assert_eq!(count_of(&msgs, kind), 1, "{kind:?}");
    }
    // 0.69 releases a touched limit at market: it fills at the ask, here 99.75.
    let filled = *order_events(&msgs).last().unwrap();
    assert_eq!(fill_of(filled), (Some("99.75"), Some("3")));
}

#[test]
fn a_local_stop_limit_is_released_as_a_limit_order_and_follows_the_venue() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&local_rising_script());
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    // The limit (100.00) is below the ask (100.75) the trigger sees: the released limit order rests at the venue.
    c.send(&local(typed(
        ID1,
        "buy",
        "2",
        "stop_limit",
        Some("100.00"),
        Some("100.75"),
    )));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Accepted)
    });
    assert!(error_codes(&msgs).is_empty(), "{msgs:?}");
    assert_eq!(
        with_custody(&msgs),
        vec![
            (
                OrderEventKind::Emulated,
                OrderStatus::Emulated,
                Custody::Local
            ),
            (
                OrderEventKind::Released,
                OrderStatus::Released,
                Custody::Venue
            ),
            (
                OrderEventKind::Submitted,
                OrderStatus::Submitted,
                Custody::Venue
            ),
            (
                OrderEventKind::Accepted,
                OrderStatus::Accepted,
                Custody::Venue
            ),
        ],
        "{msgs:?}"
    );
    // A cancel after the release goes to the venue and is answered like any venue order's.
    c.send(&cancel_msg(ID2, ID1));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Canceled)
    });
    assert!(received_for(&msgs, ID2).is_some(), "{msgs:?}");
    assert_eq!(
        with_custody(&msgs),
        vec![(
            OrderEventKind::Canceled,
            OrderStatus::Canceled,
            Custody::Venue
        )],
        "{msgs:?}"
    );
    assert_eq!(
        cause_status_reason(first_event(&msgs, OrderEventKind::Canceled)).0,
        Some(ID2)
    );
}

#[test]
fn cancel_and_modify_of_a_held_local_order_are_applied_by_the_emulator_and_it_never_reaches_the_venue()
 {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 4000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&local(typed(
        ID1,
        "buy",
        "10",
        "limit",
        Some("99.00"),
        None,
    )));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Emulated)
    });
    assert_eq!(
        with_custody(&msgs),
        vec![(
            OrderEventKind::Emulated,
            OrderStatus::Emulated,
            Custody::Local
        )],
        "{msgs:?}"
    );
    c.send(&modify_msg(ID2, ID1, Some("5"), Some("98.50"), None));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Updated)
    });
    let order = received_for(&msgs, ID2).expect("the modify was received").0;
    assert!(!order.is_empty());
    assert_eq!(
        with_custody(&msgs),
        vec![(
            OrderEventKind::Updated,
            OrderStatus::Emulated,
            Custody::Local
        )],
        "{msgs:?}"
    );
    let updated = first_event(&msgs, OrderEventKind::Updated);
    assert_eq!(cause_status_reason(updated).0, Some(ID2));
    let EngineMessage::OrderEvent {
        quantity, price, ..
    } = updated
    else {
        unreachable!()
    };
    assert_eq!(
        (quantity.as_deref(), price.as_deref()),
        (Some("5"), Some("98.50"))
    );
    c.send(&cancel_msg(ID3, ID1));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Canceled)
    });
    assert!(received_for(&msgs, ID3).is_some(), "{msgs:?}");
    assert_eq!(
        with_custody(&msgs),
        vec![(
            OrderEventKind::Canceled,
            OrderStatus::Canceled,
            Custody::Local
        )],
        "{msgs:?}"
    );
    assert_eq!(
        cause_status_reason(first_event(&msgs, OrderEventKind::Canceled)).0,
        Some(ID3)
    );
    // Nothing follows: the order never went to the venue.
    assert_quiet(&mut c, Duration::from_secs(2));
}

#[test]
fn a_modified_local_trigger_releases_at_the_new_price_and_a_canceled_one_never_does() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&local_rising_script());
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    // Two local buy stops far above the market; the second is canceled, the first is moved into reach.
    c.send(&local(typed(ID1, "buy", "1", "stop", None, Some("120.00"))));
    c.send(&local(typed(ID2, "buy", "1", "stop", None, Some("121.00"))));
    c.read_until(Duration::from_secs(30), |m| {
        count_of(m, OrderEventKind::Emulated) == 2
    });
    c.send(&cancel_msg(ID3, ID2));
    c.send(&modify_msg(ID4, ID1, None, None, Some("100.75")));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Filled)
    });
    let seen = with_custody(&msgs);
    assert!(
        seen.contains(&(
            OrderEventKind::Canceled,
            OrderStatus::Canceled,
            Custody::Local
        )),
        "{msgs:?}"
    );
    assert!(
        seen.contains(&(
            OrderEventKind::Updated,
            OrderStatus::Emulated,
            Custody::Local
        )),
        "{msgs:?}"
    );
    assert_eq!(count_of(&msgs, OrderEventKind::Released), 1, "{msgs:?}");
    assert_eq!(count_of(&msgs, OrderEventKind::Filled), 1, "{msgs:?}");
}

#[test]
fn a_local_stop_already_crossed_when_submitted_is_pinned_to_what_nautilus_trader_does() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 4000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    // The ask is 100.25: a buy trigger at 100.25 is already crossed. The choice `market` is not applied to a
    // local order: nothing is converted.
    let mut msg = local(typed(ID1, "buy", "1", "stop", None, Some("100.25")));
    if let GatewayMessage::SubmitOrder { stop_in_market, .. } = &mut msg {
        *stop_in_market = StopInMarket::Market;
    }
    c.send(&msg);
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Filled)
    });
    assert!(error_codes(&msgs).is_empty(), "{msgs:?}");
    assert!(conversions(&msgs).is_empty(), "{msgs:?}");
    // NautilusTrader 0.69 releases it at once, from the quote already in the cache, and never reports `emulated`
    // for it: the first event is `released` (custody `venue`), then the market order's own events.
    assert_eq!(
        with_custody(&msgs),
        vec![
            (
                OrderEventKind::Released,
                OrderStatus::Released,
                Custody::Venue
            ),
            (
                OrderEventKind::Submitted,
                OrderStatus::Submitted,
                Custody::Venue
            ),
            (OrderEventKind::Filled, OrderStatus::Filled, Custody::Venue),
        ],
        "{msgs:?}"
    );
}

#[test]
fn venue_custody_events_carry_custody_venue_and_never_emulated_or_released() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (_engine, mut c, _order) = resting_limit();
    c.send(&modify_msg(ID2, ID1, Some("5"), Some("99.50"), None));
    let mut msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Updated)
    });
    c.send(&cancel_msg(ID3, ID1));
    msgs.extend(c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Canceled)
    }));
    assert_eq!(
        with_custody(&msgs),
        vec![
            (
                OrderEventKind::Updated,
                OrderStatus::Accepted,
                Custody::Venue
            ),
            (
                OrderEventKind::Canceled,
                OrderStatus::Canceled,
                Custody::Venue
            ),
        ],
        "{msgs:?}"
    );
}

#[test]
fn a_local_market_order_and_an_unknown_custody_are_invalid_value_and_reach_nothing() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 4000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&local(typed(ID1, "buy", "1", "market", None, None)));
    let line = encode_gateway(&local(typed(ID2, "buy", "1", "limit", Some("99.00"), None)))
        .unwrap()
        .replace("\"local\"", "\"emulated\"");
    c.send_raw(&line);
    let msgs = c.read_until(Duration::from_secs(5), |m| error_codes(m).len() == 2);
    assert_eq!(
        error_codes(&msgs),
        vec![
            (Some(ID1.to_string()), ErrorCode::InvalidValue),
            (Some(ID2.to_string()), ErrorCode::InvalidValue)
        ],
        "{msgs:?}"
    );
    assert!(order_events(&msgs).is_empty(), "{msgs:?}");
}

// ---- close_position (phase1-emulator T8b: S13) ----------------------------------------------------

const CLOSE_ID1: &str = "3c7a0000-5d4a-4e1b-9c7a-1f2e3d4c5b01";
const CLOSE_ID2: &str = "3c7a0000-5d4a-4e1b-9c7a-1f2e3d4c5b02";
const CLOSE_ID3: &str = "3c7a0000-5d4a-4e1b-9c7a-1f2e3d4c5b03";

fn close_msg(command_id: &str, position_id: &str) -> GatewayMessage {
    GatewayMessage::ClosePosition {
        expires_at: None,
        command_id: command_id.into(),
        account: "SIM-001".into(),
        position_id: position_id.into(),
    }
}

/// Opens a long position of `qty` with a market buy and returns its `position_id`.
fn open_long(c: &mut Client, qty: &str) -> String {
    open_long_as(c, ID1, qty)
}

fn open_long_as(c: &mut Client, command_id: &str, qty: &str) -> String {
    c.send(&typed(command_id, "buy", qty, "market", None, None));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Filled)
            && m.iter().any(|x| {
                matches!(
                    x,
                    EngineMessage::PositionEvent {
                        event: PositionEventKind::Opened,
                        ..
                    }
                )
            })
    });
    msgs.iter()
        .find_map(|m| match m {
            EngineMessage::PositionEvent {
                event: PositionEventKind::Opened,
                position_id,
                ..
            } => Some(position_id.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no position opened: {msgs:?}"))
}

#[test]
fn close_position_sends_a_reduce_only_market_order_that_closes_the_position() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 2000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    let position_id = open_long(&mut c, "3");
    c.send(&close_msg(CLOSE_ID1, &position_id));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        m.iter().any(|x| {
            matches!(
                x,
                EngineMessage::PositionEvent {
                    event: PositionEventKind::Closed,
                    ..
                }
            )
        })
    });
    assert!(
        msgs.iter().any(|m| matches!(
            m,
            EngineMessage::CommandReceived { command_id, duplicate: false, .. } if command_id == CLOSE_ID1
        )),
        "{msgs:?}"
    );
    assert_eq!(
        statuses(&msgs).last(),
        Some(&(OrderEventKind::Filled, OrderStatus::Filled)),
        "{msgs:?}"
    );
    for m in order_events(&msgs) {
        let EngineMessage::OrderEvent { command_id, .. } = m else {
            unreachable!()
        };
        assert_eq!(command_id, CLOSE_ID1, "events carry the close's command_id");
    }
    let filled = order_events(&msgs).into_iter().last().unwrap();
    assert_eq!(
        fill_of(filled),
        (Some("100.00"), Some("3")),
        "sold at the bid: the opposite side, the open quantity"
    );
    let closed = msgs
        .iter()
        .find_map(|m| match m {
            EngineMessage::PositionEvent {
                event: PositionEventKind::Closed,
                position_id: p,
                quantity,
                side,
                ..
            } => Some((p.clone(), quantity.clone(), *side)),
            _ => None,
        })
        .unwrap();
    assert_eq!(closed, (position_id, "0".to_string(), PositionSide::Flat));
}

#[test]
fn a_repeated_close_command_id_is_a_duplicate_and_sends_no_second_order() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 2000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    let position_id = open_long(&mut c, "2");
    c.send(&close_msg(CLOSE_ID1, &position_id));
    let first = read_settled(
        &mut c,
        Duration::from_secs(30),
        |m| kinds(m).contains(&OrderEventKind::Filled),
        Duration::from_secs(1),
    );
    assert_eq!(kinds(&first).len(), 2, "{first:?}");
    c.send(&close_msg(CLOSE_ID1, &position_id));
    let second = c.read_until(Duration::from_secs(2), |_| false);
    assert!(
        second.iter().any(|m| matches!(
            m,
            EngineMessage::CommandReceived { command_id, duplicate: true, .. } if command_id == CLOSE_ID1
        )),
        "{second:?}"
    );
    assert!(order_events(&second).is_empty(), "{second:?}");
}

#[test]
fn a_close_command_id_cannot_be_reused_for_another_position_or_account() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = config_engine(
        TWO_INSTRUMENTS,
        &[("AAA", "50.00\n"), ("EUR", "1.0850\n")],
        &[],
    );
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    let mut opened = Vec::new();
    for (id, symbol, qty, price) in [(ID1, "AAA", "5", "50.50"), (ID2, "EUR", "1000", "1.0860")] {
        c.send(&submit_for(id, "NET-1", symbol, "buy", qty, price));
        let msgs = c.read_until(Duration::from_secs(30), |m| {
            kinds(m).contains(&OrderEventKind::Filled)
                && positions(m)
                    .iter()
                    .any(|p| p.event == PositionEventKind::Opened)
        });
        let ps = positions(&msgs);
        assert_eq!(ps.len(), 1, "{msgs:?}");
        opened.push(ps[0].position_id.clone());
    }
    let close = |id: &str, account: &str, position_id: &str| GatewayMessage::ClosePosition {
        expires_at: None,
        command_id: id.into(),
        account: account.into(),
        position_id: position_id.into(),
    };
    c.send(&close(CLOSE_ID1, "NET-1", &opened[0]));
    let first = read_settled(
        &mut c,
        Duration::from_secs(30),
        |m| {
            positions(m)
                .iter()
                .any(|p| p.event == PositionEventKind::Closed)
        },
        Duration::from_secs(1),
    );
    assert_eq!(
        kinds(&first).last(),
        Some(&OrderEventKind::Filled),
        "{first:?}"
    );
    let client_order_id = first
        .iter()
        .find_map(|m| match m {
            EngineMessage::CommandReceived {
                command_id,
                client_order_id,
                duplicate: false,
            } if command_id == CLOSE_ID1 => Some(client_order_id.clone()),
            _ => None,
        })
        .unwrap();
    c.send(&close(&CLOSE_ID1.to_uppercase(), "NET-1", &opened[0]));
    c.send(&close(CLOSE_ID1, "NET-1", &opened[1]));
    c.send(&close(CLOSE_ID1, "HEDGE-1", &opened[0]));
    let replies = c.read_until(Duration::from_secs(2), |_| false);
    assert_eq!(
        error_codes(&replies),
        vec![(Some(CLOSE_ID1.into()), ErrorCode::InvalidValue); 2],
        "{replies:?}"
    );
    let received: Vec<_> = replies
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
    assert_eq!(received, vec![(client_order_id, true)], "{replies:?}");
    assert!(order_events(&replies).is_empty(), "{replies:?}");
    assert!(positions(&replies).is_empty(), "{replies:?}");
}

#[test]
fn close_and_submit_command_ids_conflict_in_both_directions() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 2000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    let position_id = open_long(&mut c, "2");
    c.send(&close_msg(ID1, &position_id));
    let refused = c.read_until(Duration::from_secs(2), |_| false);
    assert_eq!(
        error_codes(&refused),
        vec![(Some(ID1.into()), ErrorCode::InvalidValue)],
        "{refused:?}"
    );
    assert!(order_events(&refused).is_empty());
    c.send(&close_msg(CLOSE_ID1, &position_id));
    let filled = read_settled(
        &mut c,
        Duration::from_secs(30),
        |m| kinds(m).contains(&OrderEventKind::Filled),
        Duration::from_secs(1),
    );
    assert_eq!(
        kinds(&filled).last(),
        Some(&OrderEventKind::Filled),
        "{filled:?}"
    );
    c.send(&typed(CLOSE_ID1, "buy", "1", "market", None, None));
    // A closing order is still a known order for cancel, including once terminal.
    c.send(&cancel_msg(CLOSE_ID2, CLOSE_ID1));
    let refused = c.read_until(Duration::from_secs(2), |_| false);
    assert_eq!(
        error_codes(&refused),
        vec![
            (Some(CLOSE_ID1.into()), ErrorCode::InvalidValue),
            (Some(CLOSE_ID2.into()), ErrorCode::InvalidState)
        ],
        "{refused:?}"
    );
    assert!(
        !refused
            .iter()
            .any(|m| matches!(m, EngineMessage::CommandReceived { .. }))
    );
    assert!(order_events(&refused).is_empty());
}

#[test]
fn a_blank_close_position_id_is_refused_and_the_engine_stays_alive() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 2000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    for position_id in ["   ", "\t\n", "\u{2003}"] {
        c.send(&close_msg(CLOSE_ID1, position_id));
        let reply = c.read_until(Duration::from_secs(5), |m| !error_codes(m).is_empty());
        assert_eq!(
            error_codes(&reply),
            vec![(Some(CLOSE_ID1.into()), ErrorCode::InvalidValue)],
            "{reply:?}"
        );
        assert!(order_events(&reply).is_empty());
    }
    c.send(&GatewayMessage::Ping { nonce: 42 });
    let reply = c.read_until(Duration::from_secs(5), |m| {
        m.contains(&EngineMessage::Pong { nonce: 42 })
    });
    assert!(
        reply.contains(&EngineMessage::Pong { nonce: 42 }),
        "{reply:?}"
    );
    assert!(!open_long(&mut c, "1").is_empty());
}

#[test]
fn close_position_refuses_an_unknown_closed_or_in_flight_position_and_a_malformed_command() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 2000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    // Unknown position id, and an unknown account.
    c.send(&close_msg(CLOSE_ID3, "NOPE.SIM1-TICKBREW-001"));
    let unknown = c.read_until(Duration::from_secs(5), |m| !error_codes(m).is_empty());
    assert_eq!(
        error_codes(&unknown),
        vec![(Some(CLOSE_ID3.to_string()), ErrorCode::UnknownPosition)],
        "{unknown:?}"
    );
    c.send(&GatewayMessage::ClosePosition {
        expires_at: None,
        command_id: CLOSE_ID3.into(),
        account: "SIM-009".into(),
        position_id: "X".into(),
    });
    let account = c.read_until(Duration::from_secs(5), |m| !error_codes(m).is_empty());
    assert_eq!(
        error_codes(&account),
        vec![(Some(CLOSE_ID3.to_string()), ErrorCode::UnknownAccount)],
        "{account:?}"
    );
    // Two closes back to back: exactly one order is sent, the other is `invalid_state` (in flight or already
    // closed, depending on how fast the first fills).
    let position_id = open_long(&mut c, "3");
    c.send(&close_msg(CLOSE_ID1, &position_id));
    c.send(&close_msg(CLOSE_ID2, &position_id));
    let both = read_settled(
        &mut c,
        Duration::from_secs(30),
        |m| kinds(m).contains(&OrderEventKind::Filled),
        Duration::from_secs(1),
    );
    assert_eq!(
        error_codes(&both),
        vec![(Some(CLOSE_ID2.to_string()), ErrorCode::InvalidState)],
        "{both:?}"
    );
    assert_eq!(kinds(&both).len(), 2, "one order only: {both:?}");
    // The position is closed now: another close is `invalid_state`.
    c.send(&close_msg(CLOSE_ID3, &position_id));
    let closed = c.read_until(Duration::from_secs(5), |m| !error_codes(m).is_empty());
    assert_eq!(
        error_codes(&closed),
        vec![(Some(CLOSE_ID3.to_string()), ErrorCode::InvalidState)],
        "{closed:?}"
    );
    assert!(order_events(&closed).is_empty(), "{closed:?}");
    // Malformed: no position_id, and a command_id that is not a UUID.
    c.send_raw(&format!(
        r#"{{"v":1,"type":"close_position","command_id":"{CLOSE_ID1}","account":"SIM-001"}}"#
    ));
    c.send_raw(
        r#"{"v":1,"type":"close_position","command_id":"nope","account":"SIM-001","position_id":"P"}"#,
    );
    let bad = c.read_until(Duration::from_secs(5), |m| error_codes(m).len() >= 2);
    assert_eq!(
        error_codes(&bad),
        vec![
            (Some(CLOSE_ID1.to_string()), ErrorCode::Malformed),
            (Some("nope".to_string()), ErrorCode::InvalidValue)
        ],
        "{bad:?}"
    );
}

#[test]
fn submit_order_still_carries_no_position_id_to_the_risk_engine() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // The position of an ordinary submit is the engine's own (netting id), not one the client names: a submit
    // opens one position and a second submit joins it, exactly as before close_position existed.
    let engine = engine_with_script(&script_text(&[("100.00", 2000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    let first = open_long(&mut c, "1");
    c.send(&typed(ID2, "buy", "1", "market", None, None));
    let msgs = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Filled)
    });
    let EngineMessage::OrderEvent { position_id, .. } =
        order_events(&msgs).into_iter().last().unwrap()
    else {
        unreachable!()
    };
    assert_eq!(position_id.as_deref(), Some(first.as_str()), "{msgs:?}");
}

// ---- panic_close (phase 2, T3: S4) ----------------------------------------------------------------

const CLX_ID1: &str = "c1c10000-5d4a-4e1b-9c7a-1f2e3d4c5b01";
const CLX_ID2: &str = "c1c10000-5d4a-4e1b-9c7a-1f2e3d4c5b02";
const CLX_ID3: &str = "c1c10000-5d4a-4e1b-9c7a-1f2e3d4c5b03";

/// The same submit for another account.
fn on_account(mut msg: GatewayMessage, name: &str) -> GatewayMessage {
    if let GatewayMessage::SubmitOrder { account, .. } = &mut msg {
        *account = name.into();
    }
    msg
}

fn clx_msg(command_id: &str, accounts: &[&str]) -> GatewayMessage {
    GatewayMessage::PanicClose {
        expires_at: None,
        command_id: command_id.into(),
        accounts: accounts.iter().map(|a| (*a).to_owned()).collect(),
    }
}

/// Every action of every `clx_plan` of `command_id`, in the order sent.
fn clx_actions(msgs: &[EngineMessage], command_id: &str) -> Vec<ClxAction> {
    msgs.iter()
        .filter_map(|m| match m {
            EngineMessage::ClxPlan {
                command_id: id,
                actions,
            } if id == command_id => Some(actions.clone()),
            _ => None,
        })
        .flatten()
        .collect()
}

fn clx_summaries(msgs: &[EngineMessage], command_id: &str) -> Vec<Vec<ClxResult>> {
    msgs.iter()
        .filter_map(|m| match m {
            EngineMessage::ClxSummary {
                command_id: id,
                results,
                ..
            } if id == command_id => Some(results.clone()),
            _ => None,
        })
        .collect()
}

/// Whether the final `clx_summary` of `command_id` arrived.
fn has_clx_summary(msgs: &[EngineMessage], command_id: &str) -> bool {
    msgs.iter().any(|m| {
        matches!(m, EngineMessage::ClxSummary { command_id: id, last: true, .. } if id == command_id)
    })
}

/// The `(event, command_id, cause_command_id)` of every order event, in order.
fn event_causes(msgs: &[EngineMessage]) -> Vec<(OrderEventKind, String, Option<String>)> {
    order_events(msgs)
        .into_iter()
        .map(|m| match m {
            EngineMessage::OrderEvent {
                event,
                command_id,
                cause_command_id,
                ..
            } => (*event, command_id.clone(), cause_command_id.clone()),
            _ => unreachable!(),
        })
        .collect()
}

fn index_of(msgs: &[EngineMessage], find: impl Fn(&EngineMessage) -> bool) -> usize {
    msgs.iter()
        .position(find)
        .unwrap_or_else(|| panic!("message not found in {msgs:?}"))
}

#[test]
fn panic_close_cancels_every_working_order_then_closes_every_position_and_reports_each_outcome() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 4000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    let position_id = open_long(&mut c, "2");
    // A resting venue limit and a stop the OrderEmulator holds (the ask stays below its trigger).
    c.send(&typed(ID2, "buy", "1", "limit", Some("99.00"), None));
    c.send(&local(typed(ID3, "buy", "1", "stop", None, Some("101.00"))));
    let resting = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Accepted) && kinds(m).contains(&OrderEventKind::Emulated)
    });
    assert!(error_codes(&resting).is_empty(), "{resting:?}");

    c.send(&clx_msg(CLX_ID1, &["SIM-001"]));
    let msgs = c.read_until(Duration::from_secs(30), |m| has_clx_summary(m, CLX_ID1));
    assert!(error_codes(&msgs).is_empty(), "{msgs:?}");
    // Acknowledged first, then the plan, then the orders' own events.
    let received = index_of(&msgs, |m| {
        matches!(m, EngineMessage::CommandReceived { command_id, client_order_id, duplicate: false }
            if command_id == CLX_ID1 && client_order_id.is_empty())
    });
    let plan_at = index_of(&msgs, |m| matches!(m, EngineMessage::ClxPlan { .. }));
    let first_event = index_of(&msgs, |m| matches!(m, EngineMessage::OrderEvent { .. }));
    assert!(received < plan_at && plan_at < first_event, "{msgs:?}");

    let actions = clx_actions(&msgs, CLX_ID1);
    assert_eq!(actions.len(), 3, "{actions:?}");
    let orders: Vec<&ClxAction> = actions
        .iter()
        .filter(|a| a.target == ClxTarget::Order)
        .collect();
    let positions: Vec<&ClxAction> = actions
        .iter()
        .filter(|a| a.target == ClxTarget::Position)
        .collect();
    assert_eq!(orders.len(), 2, "{actions:?}");
    assert_eq!(positions.len(), 1, "{actions:?}");
    assert_eq!(positions[0].target_id, position_id);
    assert!(
        actions
            .iter()
            .all(|a| a.account == "SIM-001" && a.symbol == "SYN")
    );
    let mut order_commands: Vec<_> = orders
        .iter()
        .map(|a| a.order_command_id.clone().unwrap())
        .collect();
    order_commands.sort();
    assert_eq!(order_commands, vec![ID2.to_string(), ID3.to_string()]);
    let mut children: Vec<_> = actions.iter().map(|a| a.child_command_id.clone()).collect();
    children.sort();
    children.dedup();
    assert_eq!(children.len(), 3, "one command id per action: {actions:?}");

    // Each cancel's events carry its child command id; both orders end canceled.
    let causes = event_causes(&msgs);
    for order in &orders {
        let canceled: Vec<_> = causes
            .iter()
            .filter(|(kind, command, cause)| {
                *kind == OrderEventKind::Canceled
                    && Some(command) == order.order_command_id.as_ref()
                    && cause.as_deref() == Some(order.child_command_id.as_str())
            })
            .collect();
        assert_eq!(canceled.len(), 1, "{order:?}: {causes:?}");
    }
    // Nothing is closed before both orders are canceled.
    let last_canceled = msgs
        .iter()
        .rposition(|m| {
            matches!(
                m,
                EngineMessage::OrderEvent {
                    event: OrderEventKind::Canceled,
                    ..
                }
            )
        })
        .unwrap();
    let close_child = &positions[0].child_command_id;
    let first_close_event = index_of(
        &msgs,
        |m| matches!(m, EngineMessage::OrderEvent { command_id, .. } if command_id == close_child),
    );
    assert!(last_canceled < first_close_event, "{msgs:?}");
    // The close is a TickBrew close: its fill and the position's closing carry the child command id.
    let close_kinds: Vec<_> = causes
        .iter()
        .filter(|(_, command, _)| command == close_child)
        .map(|(kind, _, _)| *kind)
        .collect();
    assert_eq!(
        close_kinds.last(),
        Some(&OrderEventKind::Filled),
        "{close_kinds:?}"
    );
    assert!(
        msgs.iter().any(|m| matches!(
            m,
            EngineMessage::PositionEvent { event: PositionEventKind::Closed, position_id: p, .. }
                if *p == position_id
        )),
        "{msgs:?}"
    );

    let summaries = clx_summaries(&msgs, CLX_ID1);
    assert_eq!(summaries.len(), 1, "{summaries:?}");
    let by_target: Vec<_> = summaries[0]
        .iter()
        .map(|r| (r.action.target, r.outcome, r.reason.clone()))
        .collect();
    assert_eq!(
        by_target,
        vec![
            (ClxTarget::Order, ClxOutcome::Canceled, None),
            (ClxTarget::Order, ClxOutcome::Canceled, None),
            (ClxTarget::Position, ClxOutcome::Closed, None),
        ],
        "{summaries:?}"
    );
    let summarized: Vec<_> = summaries[0].iter().map(|r| r.action.clone()).collect();
    assert_eq!(summarized, actions, "the summary lists the planned actions");

    // Afterwards the account holds nothing: a second panic close has nothing to do.
    c.send(&clx_msg(CLX_ID2, &["SIM-001"]));
    let again = c.read_until(Duration::from_secs(30), |m| has_clx_summary(m, CLX_ID2));
    assert!(clx_actions(&again, CLX_ID2).is_empty(), "{again:?}");
    assert_eq!(
        clx_summaries(&again, CLX_ID2),
        vec![Vec::<ClxResult>::new()]
    );
    assert!(order_events(&again).is_empty(), "{again:?}");
}

#[test]
fn panic_close_for_two_accounts_empties_both_and_an_unknown_account_refuses_the_whole_command() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 4000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    let first = open_long(&mut c, "1");
    c.send(&on_account(
        typed(ID2, "buy", "1", "market", None, None),
        "SIM-002",
    ));
    c.send(&submit(ID3, "SIM-002", "buy", "1", "99.00"));
    let opened = c.read_until(Duration::from_secs(30), |m| {
        m.iter()
            .filter(|x| {
                matches!(
                    x,
                    EngineMessage::PositionEvent {
                        event: PositionEventKind::Opened,
                        ..
                    }
                )
            })
            .count()
            == 1
            && kinds(m).contains(&OrderEventKind::Accepted)
    });
    assert!(error_codes(&opened).is_empty(), "{opened:?}");

    // One unknown account refuses the whole command before anything is sent.
    c.send(&clx_msg(CLX_ID1, &["SIM-001", "SIM-009"]));
    let refused = read_settled(
        &mut c,
        Duration::from_secs(5),
        |m| !error_codes(m).is_empty(),
        Duration::from_secs(1),
    );
    assert_eq!(
        error_codes(&refused),
        vec![(Some(CLX_ID1.to_string()), ErrorCode::UnknownAccount)],
        "{refused:?}"
    );
    assert!(order_events(&refused).is_empty(), "{refused:?}");
    assert!(
        !refused.iter().any(|m| matches!(
            m,
            EngineMessage::CommandReceived { .. }
                | EngineMessage::ClxPlan { .. }
                | EngineMessage::ClxSummary { .. }
        )),
        "{refused:?}"
    );

    c.send(&clx_msg(CLX_ID2, &["SIM-001", "SIM-002"]));
    let msgs = c.read_until(Duration::from_secs(30), |m| has_clx_summary(m, CLX_ID2));
    assert!(error_codes(&msgs).is_empty(), "{msgs:?}");
    let actions = clx_actions(&msgs, CLX_ID2);
    assert_eq!(actions.len(), 3, "{actions:?}");
    let mut by_account: Vec<(String, ClxTarget)> = actions
        .iter()
        .map(|a| (a.account.clone(), a.target))
        .collect();
    by_account.sort_by_key(|(a, t)| (a.clone(), *t as u8));
    assert_eq!(
        by_account,
        vec![
            ("SIM-001".to_string(), ClxTarget::Position),
            ("SIM-002".to_string(), ClxTarget::Order),
            ("SIM-002".to_string(), ClxTarget::Position),
        ]
    );
    assert!(actions.iter().any(|a| a.target == ClxTarget::Position
        && a.target_id == first
        && a.account == "SIM-001"));
    let results = &clx_summaries(&msgs, CLX_ID2)[0];
    let outcomes: Vec<_> = results
        .iter()
        .map(|r| (r.action.account.as_str(), r.action.target, r.outcome))
        .collect();
    assert_eq!(
        outcomes,
        vec![
            ("SIM-001", ClxTarget::Position, ClxOutcome::Closed),
            ("SIM-002", ClxTarget::Order, ClxOutcome::Canceled),
            ("SIM-002", ClxTarget::Position, ClxOutcome::Closed),
        ],
        "{results:?}"
    );
}

#[test]
fn a_repeated_panic_close_command_id_is_a_duplicate_with_no_second_round() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 4000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&typed(ID2, "buy", "1", "limit", Some("99.00"), None));
    let rested = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Accepted)
    });
    assert!(error_codes(&rested).is_empty(), "{rested:?}");
    c.send(&clx_msg(CLX_ID1, &["SIM-001"]));
    let first = read_settled(
        &mut c,
        Duration::from_secs(30),
        |m| has_clx_summary(m, CLX_ID1),
        Duration::from_secs(1),
    );
    assert_eq!(clx_actions(&first, CLX_ID1).len(), 1, "{first:?}");
    assert_eq!(count_of(&first, OrderEventKind::Canceled), 1, "{first:?}");
    // The same id again.
    c.send(&clx_msg(CLX_ID1, &["SIM-001"]));
    let second = c.read_until(Duration::from_secs(2), |_| false);
    assert!(
        second.iter().any(|m| matches!(
            m,
            EngineMessage::CommandReceived { command_id, duplicate: true, .. } if command_id == CLX_ID1
        )),
        "{second:?}"
    );
    assert!(order_events(&second).is_empty(), "{second:?}");
    assert!(clx_actions(&second, CLX_ID1).is_empty(), "{second:?}");
    assert!(clx_summaries(&second, CLX_ID1).is_empty(), "{second:?}");
    // Another account list under the same id is a reuse of the id.
    c.send(&clx_msg(CLX_ID1, &["SIM-001", "SIM-002"]));
    let reused = c.read_until(Duration::from_secs(5), |m| !error_codes(m).is_empty());
    assert_eq!(
        error_codes(&reused),
        vec![(Some(CLX_ID1.to_string()), ErrorCode::InvalidValue)],
        "{reused:?}"
    );
}

#[test]
fn a_repeated_panic_close_with_the_same_accounts_in_another_order_is_a_duplicate_and_its_id_is_not_reusable()
 {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 4000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&clx_msg(CLX_ID1, &["SIM-001", "SIM-002"]));
    let first = c.read_until(Duration::from_secs(30), |m| has_clx_summary(m, CLX_ID1));
    assert!(error_codes(&first).is_empty(), "{first:?}");
    c.send(&clx_msg(CLX_ID1, &["SIM-002", "SIM-001"]));
    let second = c.read_until(Duration::from_secs(2), |_| false);
    assert!(
        second.iter().any(|m| matches!(
            m,
            EngineMessage::CommandReceived { command_id, duplicate: true, .. } if command_id == CLX_ID1
        )),
        "{second:?}"
    );
    assert!(error_codes(&second).is_empty(), "{second:?}");
    assert!(clx_summaries(&second, CLX_ID1).is_empty(), "{second:?}");
    // The id of a panic close is not reusable by another command, and the reverse.
    c.send(&typed(CLX_ID1, "buy", "1", "limit", Some("99.00"), None));
    let reused = c.read_until(Duration::from_secs(5), |m| !error_codes(m).is_empty());
    assert_eq!(
        error_codes(&reused),
        vec![(Some(CLX_ID1.to_string()), ErrorCode::InvalidValue)],
        "{reused:?}"
    );
    c.send(&typed(ID2, "buy", "1", "limit", Some("99.00"), None));
    let rested = c.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Accepted)
    });
    assert!(error_codes(&rested).is_empty(), "{rested:?}");
    c.send(&clx_msg(ID2, &["SIM-001"]));
    let clash = c.read_until(Duration::from_secs(5), |m| !error_codes(m).is_empty());
    assert_eq!(
        error_codes(&clash),
        vec![(Some(ID2.to_string()), ErrorCode::InvalidValue)],
        "{clash:?}"
    );
}

#[test]
fn a_panic_close_of_many_orders_is_split_into_lines_that_fit_and_loses_no_action_or_result() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 4000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    const ORDERS: usize = 600;
    // NautilusTrader's risk engine throttles submits (100 a second), so they go in batches.
    for batch in 0..ORDERS / 80 + 1 {
        let ids = (batch * 80..ORDERS.min(batch * 80 + 80)).collect::<Vec<_>>();
        for n in &ids {
            c.send(&typed(
                &format!("c1c10000-5d4a-4e1b-9c7a-{:012}", 1000 + n),
                "buy",
                "1",
                "limit",
                Some("99.00"),
                None,
            ));
        }
        let rested = c.read_until(Duration::from_secs(60), |m| {
            count_of(m, OrderEventKind::Accepted) == ids.len() || !error_codes(m).is_empty()
        });
        assert!(
            error_codes(&rested).is_empty(),
            "{:?}",
            error_codes(&rested)
        );
        assert_eq!(count_of(&rested, OrderEventKind::Accepted), ids.len());
        std::thread::sleep(Duration::from_millis(1100));
    }
    c.send(&clx_msg(CLX_ID1, &["SIM-001"]));
    let msgs = c.read_until(Duration::from_secs(120), |m| has_clx_summary(m, CLX_ID1));
    assert!(error_codes(&msgs).is_empty(), "{:?}", error_codes(&msgs));
    // The client decodes every line with the protocol's own limit: a line over it would have been dropped.
    let plans = msgs
        .iter()
        .filter(|m| matches!(m, EngineMessage::ClxPlan { command_id, .. } if command_id == CLX_ID1))
        .count();
    assert!(plans > 1, "{plans} plan lines for {ORDERS} actions");
    assert_eq!(clx_actions(&msgs, CLX_ID1).len(), ORDERS);
    let summaries: Vec<bool> = msgs
        .iter()
        .filter_map(|m| match m {
            EngineMessage::ClxSummary {
                command_id, last, ..
            } if command_id == CLX_ID1 => Some(*last),
            _ => None,
        })
        .collect();
    assert!(summaries.len() > 1, "{summaries:?}");
    assert_eq!(
        summaries.iter().filter(|last| **last).count(),
        1,
        "only the final summary line is last: {summaries:?}"
    );
    assert_eq!(summaries.last(), Some(&true));
    let results: Vec<ClxResult> = clx_summaries(&msgs, CLX_ID1)
        .into_iter()
        .flatten()
        .collect();
    assert_eq!(results.len(), ORDERS);
    assert!(
        results.iter().all(|r| r.outcome == ClxOutcome::Canceled),
        "{results:?}"
    );
}

#[test]
fn panic_close_with_a_close_in_flight_never_sends_a_second_close_of_the_position() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 4000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    let position_id = open_long(&mut c, "3");
    // Back to back: the single close may still be in flight when the panic close looks, or already filled. Either
    // way it is the only closing order. The adoption itself is proved where the venue holds the close:
    // `clx_adopts_a_single_close_in_flight_and_never_sends_a_second_one` in tests/ctrader.rs.
    c.send(&close_msg(CLOSE_ID1, &position_id));
    c.send(&clx_msg(CLX_ID1, &["SIM-001"]));
    let msgs = read_settled(
        &mut c,
        Duration::from_secs(30),
        |m| has_clx_summary(m, CLX_ID1),
        Duration::from_secs(1),
    );
    assert!(error_codes(&msgs).is_empty(), "{msgs:?}");
    let closing_orders: std::collections::HashSet<String> = order_events(&msgs)
        .into_iter()
        .filter_map(|m| match m {
            EngineMessage::OrderEvent {
                event: OrderEventKind::Submitted,
                client_order_id,
                ..
            } => Some(client_order_id.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        closing_orders.len(),
        1,
        "exactly one closing order: {msgs:?}"
    );
    assert_eq!(count_of(&msgs, OrderEventKind::Filled), 1, "{msgs:?}");
    // The position is closed once, by the single close.
    assert_eq!(
        msgs.iter()
            .filter(|m| matches!(
                m,
                EngineMessage::PositionEvent {
                    event: PositionEventKind::Closed,
                    ..
                }
            ))
            .count(),
        1,
        "{msgs:?}"
    );
    // An action, if there is one, is the adopted single close: never a close of the panic close's own.
    let actions = clx_actions(&msgs, CLX_ID1);
    assert!(actions.len() <= 1, "{actions:?}");
    assert!(
        actions
            .iter()
            .all(|a| a.target == ClxTarget::Position && a.child_command_id == CLOSE_ID1),
        "{actions:?}"
    );
    let results: Vec<ClxResult> = clx_summaries(&msgs, CLX_ID1)
        .into_iter()
        .flatten()
        .collect();
    assert_eq!(results.len(), actions.len(), "{results:?}");
    assert!(
        results.iter().all(|r| r.outcome == ClxOutcome::Closed),
        "{results:?}"
    );
}

#[test]
fn panic_close_after_a_single_close_filled_sends_no_close_and_reports_an_empty_result() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine_with_script(&script_text(&[("100.00", 4000)]));
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    let position_id = open_long(&mut c, "3");
    c.send(&close_msg(CLOSE_ID1, &position_id));
    let closed = c.read_until(Duration::from_secs(30), |m| {
        m.iter().any(|m| {
            matches!(
                m,
                EngineMessage::PositionEvent {
                    event: PositionEventKind::Closed,
                    ..
                }
            )
        })
    });
    assert!(error_codes(&closed).is_empty(), "{closed:?}");
    assert_eq!(count_of(&closed, OrderEventKind::Filled), 1, "{closed:?}");
    // The close has filled: the panic close finds nothing to cancel, close or adopt.
    c.send(&clx_msg(CLX_ID1, &["SIM-001"]));
    let msgs = read_settled(
        &mut c,
        Duration::from_secs(30),
        |m| has_clx_summary(m, CLX_ID1),
        Duration::from_secs(1),
    );
    assert!(error_codes(&msgs).is_empty(), "{msgs:?}");
    assert!(order_events(&msgs).is_empty(), "{msgs:?}");
    assert!(clx_actions(&msgs, CLX_ID1).is_empty(), "{msgs:?}");
    assert!(
        matches!(clx_summaries(&msgs, CLX_ID1).as_slice(), [r] if r.is_empty()),
        "{msgs:?}"
    );
}

#[test]
fn the_panic_close_deadline_is_an_engine_setting() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = config_engine(
        r#"{"accounts":[{"id":"ONE","currency":"USD","starting_balance":"1000000"}],
 "instruments":[{"symbol":"SYN","tick_size":"0.25","size_increment":"1","quote_currency":"USD","start_price":"100.00","top_size":"10"}],
 "clx_deadline_ms":250}"#,
        &[("SYN", &script_text(&[("100.00", 4000)]))],
        &[],
    );
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    c.send(&clx_msg(CLX_ID3, &["ONE"]));
    let msgs = c.read_until(Duration::from_secs(30), |m| has_clx_summary(m, CLX_ID3));
    assert_eq!(clx_summaries(&msgs, CLX_ID3), vec![Vec::<ClxResult>::new()]);
}

#[test]
fn order_snapshot_round_trips_with_decimal_strings() {
    let json = r#"{"v":1,"type":"order_snapshot","command_id":"cmd","account":"SIM-001","symbol":"SYN","client_order_id":"O-1","venue_order_id":null,"side":"buy","order_type":"limit","quantity":"10","price":"99.75","trigger_price":null,"status":"partially_filled","filled_qty":"4","avg_px":"99.75","custody":"venue","stop_in_market":null,"reduce_only":false,"closes_position":null,"ts_event":1,"ts_init":2}"#;
    let msg = decode_engine(json).expect("order_snapshot decodes");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&tickbrew_proto::encode_engine(&msg).unwrap())
            .unwrap(),
        serde_json::from_str::<serde_json::Value>(json).unwrap()
    );
    assert!(matches!(msg, EngineMessage::OrderSnapshot { .. }));
}

#[test]
fn corrupt_settings_exit_2_before_binding() {
    let dir = tempfile::tempdir().unwrap();
    let settings = dir.path().join("settings.json");
    let socket = dir.path().join("engine.sock");
    std::fs::write(&settings, "{").unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
        .arg("--socket")
        .arg(&socket)
        .arg("--settings-file")
        .arg(&settings)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(!socket.exists());
    assert!(String::from_utf8_lossy(&output.stderr).contains(&settings.display().to_string()));
}

#[test]
fn settings_command_log_and_fault_switch() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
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
    let mut client = engine.client();
    client.send_raw(&serde_json::json!({"v":1,"type":"set_account_settings","command_id":ID1,"account":"SIM-001","settings":{"warnings_confirm":"off"}}).to_string());
    assert_eq!(engine.wait_exit(Duration::from_secs(20)), Some(70));
    let lines = std::fs::read_to_string(log).unwrap();
    let lines: Vec<_> = lines.lines().collect();
    assert_eq!(lines.len(), 1);
    let value: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(value["type"], "set_account_settings");
    assert_eq!(value["command_id"], ID1);
    let messages = client.read_until(Duration::from_millis(300), |_| false);
    assert!(!messages.iter().any(|m| matches!(
        m,
        EngineMessage::AccountSettings {
            command_id: Some(_),
            ..
        } | EngineMessage::Error { .. }
    )));
}

#[test]
fn settings_success_is_logged_and_replayed_after_reconnect() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("commands.ndjson");
    let engine = Engine::spawn_in(dir, &["--command-log", log.to_str().unwrap()]);
    let mut client = engine.client();
    client.send(&GatewayMessage::Ping { nonce: 81 });
    let replay = client.read_until(Duration::from_secs(10), |m| {
        m.contains(&EngineMessage::Pong { nonce: 81 })
    });
    let settings: Vec<_> = replay
        .iter()
        .filter(|m| matches!(m, EngineMessage::AccountSettings { .. }))
        .collect();
    let Some(EngineMessage::Hello { accounts, .. }) = replay.first() else {
        panic!("{replay:?}")
    };
    assert_eq!(settings.len(), accounts.len());
    for m in settings {
        assert!(
            matches!(m, EngineMessage::AccountSettings {command_id:None,persisted:false,settings,..} if *settings == tickbrew_proto::AccountSettings::default())
        );
    }
    client.send_raw(&serde_json::json!({"v":1,"type":"set_account_settings","command_id":ID1,"account":"SIM-001","settings":{"warnings_confirm":"off"}}).to_string());
    client.send(&GatewayMessage::Ping { nonce: 82 });
    let answers = client.read_until(Duration::from_secs(10), |m| {
        m.contains(&EngineMessage::Pong { nonce: 82 })
    });
    let replies: Vec<_> = answers
        .iter()
        .filter(|m| {
            matches!(
                m,
                EngineMessage::AccountSettings {
                    command_id: Some(_),
                    ..
                } | EngineMessage::Error { .. }
                    | EngineMessage::CommandReceived { .. }
            )
        })
        .collect();
    assert_eq!(replies.len(), 1);
    assert!(
        matches!(replies[0], EngineMessage::AccountSettings {command_id:Some(id),settings,..} if id == ID1 && settings.warnings_confirm == tickbrew_proto::settings::Warnings::Off)
    );
    drop(client);
    std::thread::sleep(Duration::from_millis(250));
    let mut client = engine.client();
    client.send(&GatewayMessage::Ping { nonce: 83 });
    let replay = client.read_until(Duration::from_secs(10), |m| {
        m.contains(&EngineMessage::Pong { nonce: 83 })
    });
    assert!(matches!(replay.first(), Some(EngineMessage::Hello { .. })));
    assert!(replay.iter().any(|m| matches!(m, EngineMessage::AccountSettings {account,command_id:None,settings,..} if account == "SIM-001" && settings.warnings_confirm == tickbrew_proto::settings::Warnings::Off)));
    let lines = std::fs::read_to_string(log).unwrap();
    assert_eq!(lines.lines().count(), 1);
}

#[test]
fn settings_near_limit_errors_answer_once_and_fit() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = Engine::spawn_in(tempfile::tempdir().unwrap(), &[]);
    let mut client = engine.client();
    for (account, key, value, code) in [
        (
            "SIM-001".to_owned(),
            "warnings_confirm".to_owned(),
            "\"".repeat(32600),
            ErrorCode::InvalidValue,
        ),
        (
            "SIM-001".to_owned(),
            "\"".repeat(32600),
            "off".to_owned(),
            ErrorCode::InvalidValue,
        ),
        (
            "\"".repeat(32600),
            "warnings_confirm".to_owned(),
            "off".to_owned(),
            ErrorCode::UnknownAccount,
        ),
        (
            "SIM-001".to_owned(),
            "warnings_confirm".to_owned(),
            "🦀".repeat(16300),
            ErrorCode::InvalidValue,
        ),
    ] {
        let request = serde_json::json!({"v":1,"type":"set_account_settings","command_id":ID1,"account":account,"settings":{key.clone():value}}).to_string();
        assert!(request.len() < tickbrew_proto::MAX_LINE_BYTES);
        assert!(request.len() > 65000);
        client.send_raw(&request);
        client.send(&GatewayMessage::Ping { nonce: 901 });
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut replies = Vec::new();
        loop {
            assert!(Instant::now() < deadline, "no pong after settings");
            let mut line = String::new();
            client.reader.read_line(&mut line).unwrap();
            assert!(line.len() <= tickbrew_proto::MAX_LINE_BYTES);
            let message = decode_engine(&line).expect("valid reply line");
            if message == (EngineMessage::Pong { nonce: 901 }) {
                break;
            }
            if matches!(
                message,
                EngineMessage::Error { .. }
                    | EngineMessage::AccountSettings {
                        command_id: Some(_),
                        ..
                    }
                    | EngineMessage::CommandReceived { .. }
            ) {
                replies.push(message);
            }
        }
        assert_eq!(replies.len(), 1, "exactly one settings answer");
        assert!(
            matches!(&replies[0], EngineMessage::Error {command_id:Some(id),code:c,message} if id == ID1 && *c == code && (code == ErrorCode::UnknownAccount || message.starts_with(&key.chars().take(64).collect::<String>())))
        );
    }
}

#[test]
fn settings_empty_or_nameless_path_exits_2_without_files() {
    for path in ["", "."] {
        let dir = tempfile::tempdir().unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
            .current_dir(dir.path())
            .args([
                "--socket",
                "engine.sock",
                "--settings-file",
                path,
                "--exit-on-stdin-eof",
            ])
            .stdin(Stdio::null())
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2), "path {path:?}");
        assert!(String::from_utf8_lossy(&output.stderr).contains("settings"));
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}

#[test]
fn settings_invalid_configuration_creates_no_lock() {
    for unknown_script in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("config.json");
        let mut config = serde_json::to_value(tickbrew_proto::config::EngineConfig::dev()).unwrap();
        if !unknown_script {
            config["accounts"][0]["currency"] = serde_json::json!("NO_SUCH_CURRENCY");
        }
        std::fs::write(&config_path, config.to_string()).unwrap();
        let path = dir.path().join("settings.json");
        let socket = dir.path().join("engine.sock");
        let mut command = Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"));
        command
            .arg("--socket")
            .arg(&socket)
            .arg("--config")
            .arg(config_path)
            .arg("--settings-file")
            .arg(&path);
        if unknown_script {
            command.args(["--script", "UNKNOWN=/nonexistent/script"]);
        }
        let output = command.output().unwrap();
        assert_eq!(output.status.code(), Some(2));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains(if unknown_script {
                "unknown symbol"
            } else {
                "currency"
            }),
            "{stderr}"
        );
        assert!(!socket.exists());
        assert!(!path.exists());
        assert!(!dir.path().join("settings.json.lock").exists());
    }
}

#[test]
fn settings_netting_acceptance_refusal_order_and_restart() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    for (oms, expected) in [
        ("hedging", None),
        ("netting", Some(ErrorCode::UnsupportedSetting)),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("config.json");
        let settings = dir.path().join("settings.json");
        let mut config = tickbrew_proto::config::EngineConfig::dev();
        config.accounts[0].oms = if oms == "hedging" {
            tickbrew_proto::config::Oms::Hedging
        } else {
            tickbrew_proto::config::Oms::Netting
        };
        std::fs::write(&cfg, serde_json::to_vec(&config).unwrap()).unwrap();
        let mut engine = Engine::spawn_in(
            dir,
            &[
                "--config",
                cfg.to_str().unwrap(),
                "--settings-file",
                settings.to_str().unwrap(),
            ],
        );
        let mut client = engine.client();
        for (account, patch, code) in [
            (
                "missing",
                serde_json::json!({"position_mode":"netting","bad":"bad"}),
                Some(ErrorCode::UnknownAccount),
            ),
            (
                "SIM-001",
                serde_json::json!({"position_mode":"netting","warnings_confirm":"bad","virtual_stops":"venue"}),
                Some(ErrorCode::InvalidValue),
            ),
            (
                "SIM-001",
                serde_json::json!({"position_mode":"netting","virtual_stops":"venue"}),
                Some(ErrorCode::UnsupportedSetting),
            ),
            (
                "SIM-001",
                serde_json::json!({"position_mode":"netting"}),
                expected,
            ),
        ] {
            client.send_raw(&serde_json::json!({"v":1,"type":"set_account_settings","command_id":ID1,"account":account,"settings":patch}).to_string());
            client.send(&GatewayMessage::Ping { nonce: 929 });
            let messages = client.read_until(Duration::from_secs(10), |m| {
                m.contains(&EngineMessage::Pong { nonce: 929 })
            });
            let replies: Vec<_> = messages
                .iter()
                .filter(|m| {
                    matches!(
                        m,
                        EngineMessage::Error { .. }
                            | EngineMessage::AccountSettings {
                                command_id: Some(_),
                                ..
                            }
                    )
                })
                .collect();
            assert_eq!(replies.len(), 1, "{messages:?}");
            match code {
                Some(code) => {
                    assert!(
                        matches!(replies[0], EngineMessage::Error {command_id:Some(id),code:c,message} if id == ID1 && *c == code && (!patch.get("virtual_stops").is_some_and(|v| v == "venue") || code != ErrorCode::UnsupportedSetting || message.starts_with("virtual_stops:"))),
                        "{replies:?}"
                    );
                }
                None => assert!(
                    matches!(replies[0], EngineMessage::AccountSettings {command_id:Some(id),settings,persisted:true,..} if id == ID1 && settings.position_mode == tickbrew_proto::settings::PositionMode::Netting)
                ),
            }
        }
        drop(client);
        engine.child.kill().unwrap();
        engine.child.wait().unwrap();
        if expected.is_some() {
            std::fs::write(
                &settings,
                r#"{"v":1,"accounts":{"SIM-001":{"position_mode":"netting","authority":"full"}}}"#,
            )
            .unwrap();
        }
        let _ = std::fs::remove_file(&engine.socket);
        engine.child = Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
            .args([
                "--config",
                cfg.to_str().unwrap(),
                "--settings-file",
                settings.to_str().unwrap(),
                "--socket",
                engine.socket.to_str().unwrap(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        if expected.is_some() {
            assert_eq!(engine.wait_exit(Duration::from_secs(20)), Some(2));
            assert!(!engine.socket.exists());
            let mut error = String::new();
            std::io::Read::read_to_string(engine.child.stderr.as_mut().unwrap(), &mut error)
                .unwrap();
            assert!(
                error.contains("SIM-001") && error.contains("netting natively"),
                "{error}"
            );
        } else {
            let mut client = engine.client();
            client.send(&GatewayMessage::Ping { nonce: 930 });
            let messages = client.read_until(Duration::from_secs(10), |m| {
                m.contains(&EngineMessage::Pong { nonce: 930 })
            });
            assert!(messages.iter().any(|m| matches!(m, EngineMessage::AccountSettings {command_id:None,settings,persisted:true,..} if settings.position_mode == tickbrew_proto::settings::PositionMode::Netting)));
        }
    }
}

#[test]
fn virtual_membership_settings_order_and_replay() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("config.json");
    let mut config = tickbrew_proto::config::EngineConfig::dev();
    config.accounts[0].oms = tickbrew_proto::config::Oms::Hedging;
    std::fs::write(&cfg, serde_json::to_vec(&config).unwrap()).unwrap();
    let engine = Engine::spawn_in(dir, &["--config", cfg.to_str().unwrap()]);
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    let market = |id: &str, side: &str| {
        serde_json::json!({"v":1,"type":"submit_order",
        "command_id":id,"account":"SIM-001","symbol":"SYN","side":side,"quantity":"1","order_type":"market","stop_in_market":"reject"})
    };
    c.send_raw(&market(ID1, "buy").to_string());
    let raw = c.read_until(Duration::from_secs(10), |m| {
        m.iter()
            .any(|m| matches!(m, EngineMessage::PositionEvent { .. }))
    });
    assert!(
        raw.iter()
            .any(|m| matches!(m, EngineMessage::PositionEvent { .. })),
        "{raw:?}"
    );
    assert!(
        !raw.iter()
            .any(|m| matches!(m, EngineMessage::VirtualPosition { .. }))
    );
    assert!(
        raw.iter()
            .filter_map(
                |m| if let EngineMessage::PositionEvent { virtual_id, .. } = m {
                    Some(virtual_id)
                } else {
                    None
                }
            )
            .all(Option::is_none)
    );
    let set = |id: &str, mode: &str| {
        serde_json::json!({"v":1,"type":"set_account_settings",
        "command_id":id,"account":"SIM-001","settings":{"position_mode":mode}})
    };
    // Build both sides through raw hedging; netting market sells now reduce the long.
    c.send_raw(&market(ID3, "sell").to_string());
    c.read_until(Duration::from_secs(10), |m| {
        m.iter().any(|m| {
            matches!(
                m,
                EngineMessage::PositionEvent {
                    side: PositionSide::Short,
                    ..
                }
            )
        })
    });
    c.send_raw(&set(ID2, "netting").to_string());
    let switched = c.read_until(Duration::from_secs(10), |m| {
        m.iter()
            .any(|m| matches!(m,EngineMessage::AccountSettings {command_id:Some(id),..} if id==ID2))
    });
    let v = switched
        .iter()
        .position(|m| matches!(m, EngineMessage::VirtualPosition { .. }))
        .expect("switch emits virtual position");
    let reply = switched
        .iter()
        .position(|m| {
            matches!(
                m,
                EngineMessage::AccountSettings {
                    command_id: Some(_),
                    ..
                }
            )
        })
        .unwrap();
    assert!(v < reply);
    assert!(switched.iter().any(|m| matches!(
        m,
        EngineMessage::VirtualPosition {
            state: tickbrew_proto::VirtualState::Mixed,
            ..
        }
    )));
    drop(c);
    std::thread::sleep(Duration::from_millis(300));
    let mut c = engine.client();
    let replay = c.read_until(Duration::from_secs(5), |m| {
        m.iter()
            .any(|m| matches!(m, EngineMessage::AccountSettings { .. }))
    });
    let v = replay
        .iter()
        .position(|m| matches!(m, EngineMessage::VirtualPosition { .. }))
        .expect("retained virtual position");
    let s = replay
        .iter()
        .position(|m| matches!(m, EngineMessage::AccountSettings { .. }))
        .unwrap();
    assert!(v < s);
    c.send_raw(&set(ID2, "raw").to_string());
    c.read_until(Duration::from_secs(5), |m| {
        m.iter().any(|m| {
            matches!(
                m,
                EngineMessage::AccountSettings {
                    command_id: Some(_),
                    ..
                }
            )
        })
    });
    drop(c);
    std::thread::sleep(Duration::from_millis(300));
    let mut c = engine.client();
    let replay = c.read_until(Duration::from_secs(5), |m| {
        m.iter()
            .any(|m| matches!(m, EngineMessage::AccountSettings { .. }))
    });
    assert!(
        !replay
            .iter()
            .any(|m| matches!(m, EngineMessage::VirtualPosition { .. }))
    );
    let id = raw
        .iter()
        .find_map(|m| {
            if let EngineMessage::PositionEvent { position_id, .. } = m {
                Some(position_id.clone())
            } else {
                None
            }
        })
        .unwrap();
    c.send(&GatewayMessage::ClosePosition {
        expires_at: None,
        command_id: "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b04".into(),
        account: "SIM-001".into(),
        position_id: id.clone(),
    });
    let closed = c.read_until(Duration::from_secs(10), |m| {
        m.iter().any(|m| {
            matches!(
                m,
                EngineMessage::PositionEvent {
                    event: PositionEventKind::Closed,
                    ..
                }
            )
        })
    });
    assert!(closed.iter().any(|m| matches!(
        m,
        EngineMessage::PositionEvent {
            event: PositionEventKind::Closed,
            virtual_id: None,
            ..
        }
    )));
    c.send_raw(&set(ID2, "netting").to_string());
    let switched = c.read_until(Duration::from_secs(5), |m| {
        m.iter().any(|m| {
            matches!(
                m,
                EngineMessage::AccountSettings {
                    command_id: Some(_),
                    ..
                }
            )
        })
    });
    assert!(switched.iter().any(|m|matches!(m,EngineMessage::VirtualPosition {state:tickbrew_proto::VirtualState::Open,side:PositionSide::Short,position_ids,..} if position_ids.len()==1 && !position_ids.contains(&id))));
}

#[test]
fn netting_market_add_reduction_and_cut_follow_announced_plans() {
    let _serial = SERIAL.lock().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("config.json");
    std::fs::write(&config, r#"{"accounts":[{"id":"SIM-001","oms":"hedging","currency":"USD","starting_balance":"1000000"}],"instruments":[{"symbol":"SYN","tick_size":"0.25","size_increment":"1","quote_currency":"USD","start_price":"50.00","top_size":"100"}]}"#).unwrap();
    let engine = Engine::spawn_in(
        dir,
        &["--config", config.to_str().unwrap(), "--interval-ms", "30"],
    );
    let mut c = engine.client();
    c.send_raw(&serde_json::json!({"v":1,"type":"set_account_settings","command_id":ID3,"account":"SIM-001","settings":{"position_mode":"netting"}}).to_string());
    let set = c.read_until(Duration::from_secs(10), |ms| {
        ms.iter().any(|m| {
            matches!(
                m,
                EngineMessage::AccountSettings {
                    command_id: Some(_),
                    ..
                }
            )
        })
    });
    assert!(
        !set.iter().any(|m| matches!(m, EngineMessage::Error { .. })),
        "{set:?}"
    );
    for (n, side, quantity, expected, cut) in [
        (11, "buy", "3", "3", None),
        (12, "buy", "2", "5", None),
        (13, "sell", "2", "3", None),
        (14, "sell", "4", "0", Some("1")),
    ] {
        let id = format!("0b9c3f2e-5d4a-4e1b-9c7a-{n:012}");
        c.send_raw(&serde_json::json!({"v":1,"type":"submit_order","command_id":id,"account":"SIM-001","symbol":"SYN","side":side,"quantity":quantity,"order_type":"market","stop_in_market":"reject"}).to_string());
        let ms = c.read_until(Duration::from_secs(10), |ms| ms.iter().any(|m| matches!(m, EngineMessage::VirtualPosition {quantity,..} if quantity == expected)));
        let ack = ms.iter().position(|m| matches!(m, EngineMessage::CommandReceived { command_id, client_order_id, duplicate:false } if command_id==&id && client_order_id.is_empty())).unwrap_or_else(|| panic!("intent acknowledgement: {ms:?}"));
        let plan = ms
            .iter()
            .position(
                |m| matches!(m, EngineMessage::NettingPlan {command_id,..} if command_id==&id),
            )
            .expect("announced plan");
        let event = ms
            .iter()
            .position(|m| matches!(m, EngineMessage::OrderEvent {command_id,..} if command_id==&id))
            .expect("order event");
        assert!(ack < plan && plan < event);
        let position = ms
            .iter()
            .position(|m| {
                matches!(m,
            EngineMessage::PositionEvent {virtual_id: Some(id), ..} if id == "virtual-SYN")
            })
            .expect("live member position event carries virtual_id");
        let virtual_position = ms
            .iter()
            .position(|m| {
                matches!(m,
            EngineMessage::VirtualPosition {quantity, ..} if quantity == expected)
            })
            .unwrap();
        assert!(position < virtual_position, "{ms:?}");
        assert!(matches!(&ms[plan], EngineMessage::NettingPlan {cut:c,..} if c.as_deref()==cut));
        assert!(ms.iter().any(|m| matches!(m, EngineMessage::VirtualPosition {quantity,position_ids,..} if quantity==expected && position_ids.len()==1)), "{ms:?}");
    }
}

fn netting_fixture(entries: &str, reversal: &str) -> (Engine, Client) {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("config.json");
    let mut config = tickbrew_proto::config::EngineConfig::dev();
    config.accounts[0].oms = tickbrew_proto::config::Oms::Hedging;
    std::fs::write(&cfg, serde_json::to_vec(&config).unwrap()).unwrap();
    let engine = Engine::spawn_in(
        dir,
        &["--config", cfg.to_str().unwrap(), "--interval-ms", "30"],
    );
    let mut c = engine.client();
    c.send_raw(&serde_json::json!({"v":1,"type":"set_account_settings","command_id":ID3,"account":"SIM-001","settings":{"position_mode":"netting","netting_entries":entries,"reversal":reversal}}).to_string());
    let ms = c.read_until(Duration::from_secs(10), |ms| {
        ms.iter().any(|m| {
            matches!(
                m,
                EngineMessage::AccountSettings {
                    command_id: Some(_),
                    ..
                }
            )
        })
    });
    assert!(
        !ms.iter().any(|m| matches!(m, EngineMessage::Error { .. })),
        "{ms:?}"
    );
    (engine, c)
}
fn netting_market(c: &mut Client, id: &str, side: &str, quantity: &str) {
    c.send_raw(&serde_json::json!({"v":1,"type":"submit_order","command_id":id,"account":"SIM-001","symbol":"SYN","side":side,"quantity":quantity,"order_type":"market","stop_in_market":"reject"}).to_string());
}

#[test]
fn netting_reversal_closes_before_opening_the_excess() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (_engine, mut c) = netting_fixture("add_to_first", "on");
    netting_market(&mut c, ID1, "buy", "2");
    c.read_until(Duration::from_secs(10), |ms| {
        ms.iter()
            .any(|m| matches!(m, EngineMessage::VirtualPosition {quantity,..} if quantity=="2"))
    });
    netting_market(&mut c, ID2, "sell", "3");
    let ms = c.read_until(Duration::from_secs(10), |ms| ms.iter().any(|m| matches!(m, EngineMessage::VirtualPosition {quantity,side:PositionSide::Short,..} if quantity=="1")));
    let legs = ms
        .iter()
        .find_map(|m| {
            if let EngineMessage::NettingPlan { legs, .. } = m {
                Some(legs)
            } else {
                None
            }
        })
        .expect("plan");
    assert_eq!(legs.len(), 2);
    assert_eq!(legs[0].quantity, "2");
    assert_eq!(legs[1].quantity, "1");
    assert!(legs[1].after_closes && legs[1].position_id.is_none());
    let closed = ms
        .iter()
        .position(|m| {
            matches!(
                m,
                EngineMessage::VirtualPosition {
                    state: tickbrew_proto::VirtualState::Closed,
                    ..
                }
            )
        })
        .expect("flat before entry");
    let entry = ms.iter().position(|m| matches!(m, EngineMessage::OrderEvent {client_order_id,..} if client_order_id==&legs[1].client_order_id)).expect("entry event");
    assert!(closed < entry, "{ms:?}");
    assert!(ms.iter().any(|m| matches!(m, EngineMessage::OrderEvent {event:OrderEventKind::Filled,client_order_id,command_id,..} if client_order_id==&legs[0].client_order_id && command_id==ID2)));
}

#[test]
fn netting_reduces_across_two_real_positions() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (_engine, mut c) = netting_fixture("one_per_entry", "off");
    for (id, qty, total) in [(ID1, "2", "2"), (ID2, "3", "5")] {
        netting_market(&mut c, id, "buy", qty);
        c.read_until(Duration::from_secs(10), |ms| {
            ms.iter().any(
                |m| matches!(m, EngineMessage::VirtualPosition {quantity,..} if quantity==total),
            )
        });
    }
    let reduce = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b04";
    netting_market(&mut c, reduce, "sell", "4");
    let ms = c.read_until(Duration::from_secs(10), |ms| {
        ms.iter()
            .any(|m| matches!(m, EngineMessage::VirtualPosition {quantity,..} if quantity=="1"))
    });
    let legs = ms
        .iter()
        .find_map(|m| {
            if let EngineMessage::NettingPlan { legs, .. } = m {
                Some(legs)
            } else {
                None
            }
        })
        .unwrap();
    assert_eq!(legs.len(), 2);
    assert_eq!(legs[0].quantity, "2");
    assert_eq!(legs[1].quantity, "2");
    assert_ne!(legs[0].position_id, legs[1].position_id);
    for leg in legs {
        assert!(ms.iter().any(|m| matches!(m, EngineMessage::OrderEvent {event:OrderEventKind::Filled,client_order_id,command_id,..} if client_order_id==&leg.client_order_id && command_id==reduce)));
    }
}

#[test]
fn netting_repeat_sends_no_second_plan_and_cancel_of_intent_is_invalid_state() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (_engine, mut c) = netting_fixture("add_to_first", "off");
    netting_market(&mut c, ID1, "buy", "2");
    c.read_until(Duration::from_secs(10), |ms| {
        ms.iter()
            .any(|m| matches!(m, EngineMessage::VirtualPosition {quantity,..} if quantity=="2"))
    });
    netting_market(&mut c, ID1, "buy", "2");
    c.send(&GatewayMessage::CancelOrder {
        command_id: ID2.into(),
        account: "SIM-001".into(),
        order_command_id: ID1.into(),
    });
    let ms = c.read_until(Duration::from_secs(5), |ms| {
        ms.iter()
            .any(|m| matches!(m, EngineMessage::Error {command_id:Some(id),..} if id==ID2))
    });
    assert!(ms.iter().any(|m| matches!(m, EngineMessage::CommandReceived {duplicate:true,client_order_id,..} if client_order_id.is_empty())));
    assert!(ms.iter().any(|m| matches!(
        m,
        EngineMessage::Error {
            code: ErrorCode::InvalidState,
            ..
        }
    )));
    assert!(!ms.iter().any(|m| matches!(
        m,
        EngineMessage::NettingPlan { .. } | EngineMessage::OrderEvent { .. }
    )));
}

#[test]
fn netting_mixed_position_refuses_market_before_any_order() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("config.json");
    let mut config = tickbrew_proto::config::EngineConfig::dev();
    config.accounts[0].oms = tickbrew_proto::config::Oms::Hedging;
    std::fs::write(&cfg, serde_json::to_vec(&config).unwrap()).unwrap();
    let engine = Engine::spawn_in(dir, &["--config", cfg.to_str().unwrap()]);
    let mut c = engine.client();
    for (id, side, qty) in [(ID1, "buy", "2"), (ID2, "sell", "3")] {
        netting_market(&mut c, id, side, qty);
        let raw = c.read_until(Duration::from_secs(10), |ms| {
            ms.iter()
                .any(|m| matches!(m, EngineMessage::PositionEvent { .. }))
        });
        assert!(!raw.iter().any(|m| matches!(
            m,
            EngineMessage::NettingPlan { .. }
                | EngineMessage::NettingStatus { .. }
                | EngineMessage::VirtualPosition { .. }
        )));
        assert!(raw.iter().any(|m| matches!(m, EngineMessage::CommandReceived {client_order_id,..} if !client_order_id.is_empty())));
    }
    c.send_raw(&serde_json::json!({"v":1,"type":"set_account_settings","command_id":ID3,"account":"SIM-001","settings":{"position_mode":"netting"}}).to_string());
    c.read_until(Duration::from_secs(10), |ms| {
        ms.iter().any(|m| {
            matches!(
                m,
                EngineMessage::AccountSettings {
                    command_id: Some(_),
                    ..
                }
            )
        })
    });
    let id = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b04";
    netting_market(&mut c, id, "buy", "1");
    let ms = c.read_until(Duration::from_secs(5), |ms| {
        ms.iter()
            .any(|m| matches!(m, EngineMessage::Error {command_id:Some(c),..} if c==id))
    });
    assert!(ms.iter().any(|m| matches!(m,EngineMessage::Error {code:ErrorCode::MixedPosition,message,..} if message.contains("long 2") && message.contains("short 3"))));
    assert!(!ms.iter().any(|m| matches!(
        m,
        EngineMessage::CommandReceived { .. }
            | EngineMessage::NettingPlan { .. }
            | EngineMessage::OrderEvent { .. }
    )));
}

#[test]
fn virtual_quote_follows_its_source_quote_and_has_real_pnl() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (_engine, mut c) = netting_fixture("one_per_entry", "off");
    netting_market(&mut c, ID1, "buy", "1");
    c.read_until(Duration::from_secs(10), |ms| {
        ms.iter()
            .any(|m| matches!(m, EngineMessage::VirtualPosition { .. }))
    });
    let lines = c.read_until(Duration::from_secs(5), |ms| {
        ms.iter().any(|m| {
            matches!(
                m,
                EngineMessage::VirtualPosition {
                    unrealized_pnl: Some(_),
                    ..
                }
            )
        })
    });
    let (index, ts) = lines
        .iter()
        .enumerate()
        .find_map(|(i, m)| match m {
            EngineMessage::VirtualPosition {
                unrealized_pnl: Some(pnl),
                ts_event,
                ..
            } => {
                let _: rust_decimal::Decimal = pnl.parse().unwrap();
                Some((i, *ts_event))
            }
            _ => None,
        })
        .expect("NautilusTrader provides live PnL");
    assert!(
        lines[..index]
            .iter()
            .any(|m| matches!(m,EngineMessage::Quote{ts_event,..} if *ts_event==ts)),
        "source quote precedes projection: {lines:?}"
    );
}

#[test]
fn finite_quote_script_flushes_its_last_pnl_change() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("config.json");
    let mut config = tickbrew_proto::config::EngineConfig::dev();
    config.accounts[0].oms = tickbrew_proto::config::Oms::Hedging;
    std::fs::write(&cfg, serde_json::to_vec(&config).unwrap()).unwrap();
    let script = dir.path().join("quotes.txt");
    std::fs::write(
        &script,
        format!("{}100.50\n101.00\n101.50\n", "100.00\n".repeat(40)),
    )
    .unwrap();
    let engine = Engine::spawn_in(
        dir,
        &[
            "--config",
            cfg.to_str().unwrap(),
            "--interval-ms",
            "30",
            "--script",
            &format!("SYN={}", script.display()),
        ],
    );
    let mut c = engine.client();
    c.send_raw(&serde_json::json!({"v":1,"type":"set_account_settings","command_id":ID3,"account":"SIM-001","settings":{"position_mode":"netting"}}).to_string());
    c.read_until(Duration::from_secs(10), |ms| {
        ms.iter().any(|m| {
            matches!(
                m,
                EngineMessage::AccountSettings {
                    command_id: Some(_),
                    ..
                }
            )
        })
    });
    netting_market(&mut c, ID1, "buy", "1");
    let opened = c.read_until(Duration::from_secs(10), |ms| {
        ms.iter()
            .any(|m| matches!(m, EngineMessage::PositionEvent { .. }))
    });
    let avg: rust_decimal::Decimal = opened
        .iter()
        .find_map(|m| match m {
            EngineMessage::PositionEvent { avg_px_open, .. } => Some(avg_px_open.parse().unwrap()),
            _ => None,
        })
        .unwrap();
    let expected = (rust_decimal::Decimal::from_str_exact("101.50").unwrap() - avg)
        .normalize()
        .to_string();
    let lines=c.read_until(Duration::from_secs(5), |ms|ms.iter().any(|m|matches!(m,EngineMessage::VirtualPosition{unrealized_pnl:Some(pnl),..} if *pnl==expected)));
    let last = lines
        .iter()
        .position(|m| matches!(m,EngineMessage::Quote{bid,..} if bid=="101.50"))
        .expect("finite script reached its last price");
    let emitted=lines.iter().position(|m|matches!(m,EngineMessage::VirtualPosition{unrealized_pnl:Some(pnl),..} if *pnl==expected)).expect("timer emits final authoritative PnL without another price change");
    assert!(emitted > last);
    assert!(
        lines[last..emitted]
            .iter()
            .all(|m| !matches!(m,EngineMessage::Quote{bid,..} if bid!="101.50"))
    );
}

#[test]
fn raw_account_position_json_omits_virtual_id() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = script_engine(1000, &[]);
    let mut c = engine.client();
    netting_market(&mut c, ID1, "buy", "1");
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut found = false;
    while Instant::now() < deadline {
        let mut line = String::new();
        match c.reader.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => {
                assert!(
                    !line.contains("\"virtual_id\""),
                    "raw JSON contains a virtual field: {line}"
                );
                let value: serde_json::Value = serde_json::from_str(&line).unwrap();
                if value["type"] == "position_event" {
                    found = true;
                    break;
                }
            }
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(e) => panic!("read raw JSON: {e}"),
        }
    }
    assert!(found, "raw position event arrived");
}

#[test]
fn netting_terminal_event_immediately_allows_submit_and_raw() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (_engine, mut c) = netting_fixture("one_per_entry", "off");
    netting_market(&mut c, ID1, "buy", "1");
    let first = c.read_until(Duration::from_secs(10), |ms| ms.iter().any(|m|
        matches!(m, EngineMessage::OrderEvent {command_id, event: OrderEventKind::Filled, ..} if command_id == ID1)));
    assert!(
        !first
            .iter()
            .any(|m| matches!(m, EngineMessage::Error { .. })),
        "{first:?}"
    );
    netting_market(&mut c, ID2, "buy", "1");
    let second = c.read_until(Duration::from_secs(10), |ms| ms.iter().any(|m|
        matches!(m, EngineMessage::OrderEvent {command_id, event: OrderEventKind::Filled, ..} if command_id == ID2)
        || matches!(m, EngineMessage::Error {command_id: Some(id), ..} if id == ID2)));
    assert!(
        second
            .iter()
            .any(|m| matches!(m, EngineMessage::OrderEvent {
        command_id, event: OrderEventKind::Filled, ..} if command_id == ID2)),
        "{second:?}"
    );
    c.send_raw(&serde_json::json!({"v":1,"type":"set_account_settings","command_id":
        "44444444-4444-4444-8444-444444444444","account":"SIM-001","settings":{"position_mode":"raw"}}).to_string());
    let raw = c.read_until(Duration::from_secs(10), |ms| ms.iter().any(|m|
        matches!(m, EngineMessage::AccountSettings {command_id: Some(id), ..} if id == "44444444-4444-4444-8444-444444444444")
        || matches!(m, EngineMessage::Error {..})));
    assert!(raw.iter().any(|m| matches!(m, EngineMessage::AccountSettings {
        settings, command_id: Some(_), ..} if settings.position_mode == tickbrew_proto::settings::PositionMode::Raw)), "{raw:?}");
}

fn virtual_action_fixture(sides: &[(&str, &str)], netting: bool) -> (Engine, Client, Vec<String>) {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("config.json");
    let mut config = tickbrew_proto::config::EngineConfig::dev();
    config.accounts[0].oms = tickbrew_proto::config::Oms::Hedging;
    std::fs::write(&cfg, serde_json::to_vec(&config).unwrap()).unwrap();
    let engine = Engine::spawn_in(
        dir,
        &["--config", cfg.to_str().unwrap(), "--interval-ms", "30"],
    );
    let mut c = engine.client();
    let mut members = vec![];
    for (n, (side, quantity)) in sides.iter().enumerate() {
        netting_market(&mut c, if n == 0 { ID1 } else { ID2 }, side, quantity);
        let ms = c.read_until(Duration::from_secs(10), |ms| {
            ms.iter()
                .any(|m| matches!(m, EngineMessage::PositionEvent { .. }))
        });
        members.extend(ms.iter().filter_map(|m| match m {
            EngineMessage::PositionEvent { position_id, .. } => Some(position_id.clone()),
            _ => None,
        }));
    }
    if netting {
        c.send_raw(&serde_json::json!({"v":1,"type":"set_account_settings","command_id":ID3,"account":"SIM-001","settings":{"position_mode":"netting"}}).to_string());
        c.read_until(Duration::from_secs(10), |ms| {
            ms.iter().any(|m| {
                matches!(
                    m,
                    EngineMessage::AccountSettings {
                        command_id: Some(_),
                        ..
                    }
                )
            })
        });
    }
    (engine, c, members)
}
const ACTION: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b10";
fn virtual_action(c: &mut Client, id: &str, keep: Option<&str>, position: &str) {
    let msg = if let Some(side) = keep {
        serde_json::json!({"v":1,"type":"keep_side","command_id":id,"account":"SIM-001","virtual_id":position,"side":side})
    } else {
        serde_json::json!({"v":1,"type":"close_position","command_id":id,"account":"SIM-001","position_id":position})
    };
    c.send_raw(&msg.to_string());
}
fn check_virtual_close(sides: &[(&str, &str)], keep: Option<&str>) {
    let (_engine, mut c, members) = virtual_action_fixture(sides, true);
    virtual_action(&mut c, ACTION, keep, "virtual-SYN");
    let expected: Vec<_> = sides
        .iter()
        .enumerate()
        .filter(|(_, (side, _))| keep.is_none_or(|k| (*side == "buy") != (k == "long")))
        .collect();
    let ms = c.read_until(Duration::from_secs(10), |ms| {
        ms.iter()
            .filter(|m| {
                matches!(
                    m,
                    EngineMessage::PositionEvent {
                        event: PositionEventKind::Closed,
                        ..
                    }
                )
            })
            .count()
            == expected.len()
            || ms.iter().any(|m| matches!(m, EngineMessage::Error { .. }))
    });
    assert!(
        !ms.iter().any(|m| matches!(m, EngineMessage::Error { .. })),
        "{ms:?}"
    );
    let plan = ms
        .iter()
        .find_map(|m| match m {
            EngineMessage::NettingPlan { .. } => Some(serde_json::to_value(m).unwrap()),
            _ => None,
        })
        .expect("plan");
    assert_eq!(
        plan["origin"],
        if keep.is_some() { "keep" } else { "close" }
    );
    assert_eq!(plan["legs"].as_array().unwrap().len(), expected.len());
    let mut gross = 0;
    for (leg, (n, (side, qty))) in plan["legs"].as_array().unwrap().iter().zip(&expected) {
        assert_eq!(leg["kind"], "close");
        assert_eq!(leg["position_id"], members[*n]);
        assert_eq!(leg["side"], if *side == "buy" { "sell" } else { "buy" });
        assert_eq!(leg["quantity"], *qty);
        assert_eq!(leg["after_closes"], false);
        gross += qty.parse::<u64>().unwrap();
    }
    assert_eq!(plan["quantity"], gross.to_string());
    if keep.is_none() && sides.len() == 2 && sides[0].0 != sides[1].0 {
        assert!(plan["side"].is_null());
    }
    assert!(ms.iter().any(|m| matches!(m,EngineMessage::CommandReceived{client_order_id,duplicate:false,..} if client_order_id.is_empty())));
    assert_eq!(ms.iter().filter(|m| matches!(m,EngineMessage::OrderEvent{command_id,status:OrderStatus::Filled,..} if command_id==ACTION)).count(), expected.len());
}
#[test]
fn virtual_close_one_member() {
    let _s = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    check_virtual_close(&[("buy", "2")], None);
}
#[test]
fn virtual_close_two_members() {
    let _s = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    check_virtual_close(&[("buy", "2"), ("buy", "3")], None);
}
#[test]
fn virtual_close_mixed_gross_and_null_side() {
    let _s = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    check_virtual_close(&[("buy", "2"), ("sell", "3")], None);
}
#[test]
fn virtual_close_balanced() {
    let _s = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    check_virtual_close(&[("buy", "2"), ("sell", "2")], None);
}
#[test]
fn virtual_keep_long() {
    let _s = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    check_virtual_close(&[("buy", "2"), ("sell", "3")], Some("long"));
}
#[test]
fn virtual_keep_short() {
    let _s = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    check_virtual_close(&[("buy", "2"), ("sell", "3")], Some("short"));
}
fn check_virtual_refusal(
    netting: bool,
    sides: &[(&str, &str)],
    keep: Option<&str>,
    member: bool,
    code: ErrorCode,
) {
    let (_engine, mut c, members) = virtual_action_fixture(sides, netting);
    let target = if member { &members[0] } else { "virtual-SYN" };
    virtual_action(&mut c, ACTION, keep, target);
    let ms = c.read_until(Duration::from_secs(5), |ms| !error_codes(ms).is_empty());
    assert_eq!(
        error_codes(&ms),
        vec![(Some(ACTION.into()), code)],
        "{ms:?}"
    );
    if member {
        assert!(ms.iter().any(|m| matches!(m,EngineMessage::Error{message,..} if message==&format!("position {target} belongs to virtual-SYN; close or reduce the virtual position"))));
    }
    assert!(!ms.iter().any(|m| matches!(
        m,
        EngineMessage::CommandReceived { .. }
            | EngineMessage::NettingPlan { .. }
            | EngineMessage::OrderEvent { .. }
    )));
}
#[test]
fn virtual_close_no_open_members() {
    let _s = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    check_virtual_refusal(true, &[], None, false, ErrorCode::InvalidState);
}
#[test]
fn virtual_close_raw_unknown() {
    let _s = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    check_virtual_refusal(
        false,
        &[("buy", "2")],
        None,
        false,
        ErrorCode::UnknownPosition,
    );
}
#[test]
fn virtual_member_close_refused() {
    let _s = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    check_virtual_refusal(true, &[("buy", "2")], None, true, ErrorCode::InvalidState);
}
#[test]
fn virtual_keep_requires_mixed() {
    let _s = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    check_virtual_refusal(
        true,
        &[("buy", "2")],
        Some("long"),
        false,
        ErrorCode::InvalidState,
    );
}

#[test]
fn virtual_close_and_keep_command_keys_are_exact() {
    let _s = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    for keep in [None, Some("long")] {
        let (_engine, mut c, _) = virtual_action_fixture(&[("buy", "2"), ("sell", "3")], true);
        virtual_action(&mut c, ACTION, keep, "virtual-SYN");
        let first = c.read_until(Duration::from_secs(10), |ms| {
            ms.iter()
                .filter(|m| {
                    matches!(
                        m,
                        EngineMessage::PositionEvent {
                            event: PositionEventKind::Closed,
                            ..
                        }
                    )
                })
                .count()
                == if keep.is_some() { 1 } else { 2 }
        });
        assert!(error_codes(&first).is_empty());
        virtual_action(&mut c, ACTION, keep, "virtual-SYN");
        c.send(&GatewayMessage::Ping { nonce: 987 });
        let repeat = c.read_until(Duration::from_secs(5), |ms| {
            ms.iter()
                .any(|m| matches!(m, EngineMessage::Pong { nonce: 987 }))
        });
        assert!(repeat.iter().any(|m|matches!(m,EngineMessage::CommandReceived{duplicate:true,client_order_id,..} if client_order_id.is_empty())),"{repeat:?}");
        assert!(!repeat.iter().any(|m|matches!(m,EngineMessage::NettingPlan{command_id,..}|EngineMessage::OrderEvent{command_id,..} if command_id==ACTION)));
        for (other_keep, target) in [
            (keep, "virtual-OTHER"),
            (Some("short"), "virtual-SYN"),
            (
                if keep.is_some() { None } else { Some("long") },
                "virtual-SYN",
            ),
        ] {
            virtual_action(&mut c, ACTION, other_keep, target);
            let conflict = c.read_until(Duration::from_secs(5), |ms| !error_codes(ms).is_empty());
            assert_eq!(
                error_codes(&conflict),
                vec![(Some(ACTION.into()), ErrorCode::InvalidValue)]
            );
        }
    }
}

#[test]
fn virtual_keep_rejects_invalid_sides_and_blank_ids() {
    let _s = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (_engine, mut c, _) = virtual_action_fixture(&[], true);
    for (side, id) in [
        ("buy", "virtual-SYN"),
        ("flat", "virtual-SYN"),
        ("long", " "),
    ] {
        virtual_action(&mut c, ACTION, Some(side), id);
        let ms = c.read_until(Duration::from_secs(5), |ms| !error_codes(ms).is_empty());
        assert_eq!(
            error_codes(&ms),
            vec![(Some(ACTION.into()), ErrorCode::InvalidValue)],
            "{ms:?}"
        );
    }
}

#[test]
fn member_close_during_virtual_close_keeps_the_membership_refusal() {
    let _s = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (_engine, mut c, members) = virtual_action_fixture(&[("buy", "2")], true);
    virtual_action(&mut c, ACTION, None, "virtual-SYN");
    let mut ms = c.read_until(Duration::from_secs(10), |ms| {
        ms.iter().any(|m| {
            matches!(
                m,
                EngineMessage::NettingPlan { .. } | EngineMessage::Error { .. }
            )
        })
    });
    assert!(error_codes(&ms).is_empty(), "{ms:?}");
    // Wait for the plan to reserve its legs before submitting the refused member close.
    // Sending both commands together would reserve the real close before the virtual plan.
    virtual_action(&mut c, CLOSE_ID1, None, &members[0]);
    ms.extend(c.read_until(Duration::from_secs(10), |ms| {
        ms.iter().any(|m| {
            matches!(
                m,
                EngineMessage::PositionEvent {
                    event: PositionEventKind::Closed,
                    ..
                }
            )
        }) && ms
            .iter()
            .any(|m| matches!(m, EngineMessage::Error {command_id:Some(id),..} if id == CLOSE_ID1))
    }));
    assert!(ms.iter().any(|m| matches!(m, EngineMessage::Error {command_id:Some(id),code:ErrorCode::InvalidState,message}
        if id == CLOSE_ID1 && message == &format!("position {} belongs to virtual-SYN; close or reduce the virtual position", members[0]))));
    assert!(!ms.iter().any(
        |m| matches!(m, EngineMessage::OrderEvent {command_id,..} if command_id == CLOSE_ID1)
    ));
    assert_eq!(
        ms.iter()
            .filter(|m| matches!(m, EngineMessage::NettingPlan { .. }))
            .count(),
        1
    );
}

#[test]
fn pending_netting_stop_limit_is_refused() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (_engine, mut c) = netting_fixture("add_to_first", "off");
    c.send_raw(&serde_json::json!({"v":1,"type":"submit_order","command_id":ID1,"account":"SIM-001","symbol":"SYN","side":"sell","quantity":"1","order_type":"stop_limit","price":"1.00","trigger_price":"1.25","custody":"venue","stop_in_market":"reject"}).to_string());
    let ms = c.read_until(Duration::from_secs(3), |ms| {
        ms.iter().any(|m| {
            matches!(
                m,
                EngineMessage::Error { .. } | EngineMessage::CommandReceived { .. }
            )
        })
    });
    assert!(ms.iter().any(|m| matches!(m, EngineMessage::Error{code: tickbrew_proto::ErrorCode::UnsupportedOrder,message,..} if message == "stop_limit is not supported with position_mode = netting")), "{ms:?}");
}

fn pending_execution_case(
    kind: &str,
    initial: &[&str],
    quantity: &str,
    reversal: &str,
    remaining: &str,
) {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("config.json");
    let script = dir.path().join("quotes.txt");
    let mut config = tickbrew_proto::config::EngineConfig::dev();
    config.accounts[0].oms = tickbrew_proto::config::Oms::Hedging;
    std::fs::write(&cfg, serde_json::to_vec(&config).unwrap()).unwrap();
    std::fs::write(&script, format!("{}48.00\n", "50.00\n".repeat(80))).unwrap();
    let _engine = Engine::spawn_in(
        dir,
        &[
            "--config",
            cfg.to_str().unwrap(),
            "--interval-ms",
            "30",
            "--script",
            &format!("SYN={}", script.display()),
        ],
    );
    let mut c = _engine.client();
    c.send_raw(&serde_json::json!({"v":1,"type":"set_account_settings","command_id":ID3,"account":"SIM-001","settings":{"position_mode":"netting","netting_entries":"one_per_entry","reversal":reversal}}).to_string());
    c.read_until(Duration::from_secs(5), |ms| {
        ms.iter().any(|m| {
            matches!(
                m,
                EngineMessage::AccountSettings {
                    command_id: Some(_),
                    ..
                }
            )
        })
    });
    for (n, q) in initial.iter().enumerate() {
        let id = if n == 0 { ID1 } else { ID2 };
        netting_market(&mut c, id, "buy", q);
        let ms = c.read_until(Duration::from_secs(5), |ms| {
            ms.iter()
                .any(|m| matches!(m, EngineMessage::PositionEvent { .. }))
        });
        assert!(
            !ms.iter().any(|m| matches!(m, EngineMessage::Error { .. })),
            "{ms:?}"
        );
    }
    let order_kind = if matches!(kind, "queue" | "cancel" | "modify") {
        "stop"
    } else {
        kind
    };
    let id = "55555555-5555-4555-8555-555555555555";
    let mut order = serde_json::json!({"v":1,"type":"submit_order","command_id":id,"account":"SIM-001","symbol":"SYN","side":if order_kind == "limit" {"buy"} else {"sell"},"quantity":quantity,"order_type":order_kind,"custody":"venue","stop_in_market":"reject"});
    order[if order_kind == "limit" {
        "price"
    } else {
        "trigger_price"
    }] = "49.00".into();
    c.send_raw(&order.to_string());
    if matches!(kind, "queue" | "cancel" | "modify") {
        let held = c.read_until(Duration::from_secs(2), |ms| {
            ms.iter().any(|m| {
                matches!(
                    m,
                    EngineMessage::OrderEvent {
                        event: OrderEventKind::Emulated,
                        ..
                    }
                )
            })
        });
        assert!(
            held.iter().any(|m| matches!(
                m,
                EngineMessage::OrderEvent {
                    custody: Custody::Local,
                    event: OrderEventKind::Emulated,
                    ..
                }
            )),
            "{held:?}"
        );
        if kind == "queue" {
            order["command_id"] = "66666666-6666-4666-8666-666666666666".into();
            c.send_raw(&order.to_string());
        } else {
            let op = if kind == "cancel" {
                "cancel_order"
            } else {
                "modify_order"
            };
            let mut change = serde_json::json!({"v":1,"type":op,"command_id":"66666666-6666-4666-8666-666666666666","account":"SIM-001","order_command_id":id,"stop_in_market":"reject"});
            if kind == "modify" {
                change["quantity"] = "1".into();
            }
            c.send_raw(&change.to_string());
            let changed = c.read_until(Duration::from_secs(2), |ms| {
                ms.iter().any(|m| {
                    matches!(
                        m,
                        EngineMessage::OrderEvent {
                            event: OrderEventKind::Canceled | OrderEventKind::Updated,
                            ..
                        }
                    ) | matches!(m, EngineMessage::Error { .. })
                })
            });
            assert!(
                changed.iter().any(|m| matches!(
                    m,
                    EngineMessage::OrderEvent {
                        event: OrderEventKind::Canceled | OrderEventKind::Updated,
                        ..
                    }
                )),
                "{changed:?}"
            );
            if kind == "cancel" {
                let later = c.read_until(Duration::from_secs(4), |ms| {
                    ms.iter()
                        .any(|m| matches!(m,EngineMessage::Quote{bid,..} if bid.starts_with("47")))
                });
                assert!(
                    !later.iter().any(|m| matches!(
                        m,
                        EngineMessage::NettingPlan { .. } | EngineMessage::PositionEvent { .. }
                    )),
                    "{later:?}"
                );
                return;
            }
        }
    }
    let ms = c.read_until(Duration::from_secs(8), |ms| {
        ms.iter()
            .any(|m| matches!(m,EngineMessage::VirtualPosition{quantity:q,..} if q == remaining))
            && ms
                .iter()
                .any(|m| matches!(m,EngineMessage::NettingPlan{command_id,..} if command_id == id))
    });
    assert!(ms.iter().any(|m| matches!(m,EngineMessage::NettingPlan{command_id,origin,..} if command_id==id && origin=="trigger")), "{ms:?}");
    if !matches!(kind, "queue" | "modify") {
        assert!(ms.iter().any(|m| matches!(m,EngineMessage::OrderEvent{command_id,custody:Custody::Local,..} if command_id==id)), "{ms:?}");
    }
    if order_kind == "limit" {
        assert!(ms.iter().any(|m| matches!(m,EngineMessage::OrderEvent{command_id,event:OrderEventKind::Filled,last_px:Some(px),..} if command_id==id && px != "49.00")), "limit must fill at market: {ms:?}");
    }
    if kind == "queue" {
        let plans: Vec<_> = ms
            .iter()
            .filter_map(|m| match m {
                EngineMessage::NettingPlan {
                    command_id,
                    legs,
                    cut,
                    ..
                } => Some((command_id.as_str(), legs, cut)),
                _ => None,
            })
            .collect();
        assert_eq!(plans.len(), 2, "{ms:?}");
        assert_eq!(plans[0].0, id);
        assert_eq!(plans[1].0, "66666666-6666-4666-8666-666666666666");
        assert_eq!(plans[1].1[0].quantity, "1");
        assert_eq!(plans[1].2.as_deref(), Some("1"));
    }
    assert!(
        !ms.iter().any(|m| matches!(
            m,
            EngineMessage::VirtualPosition {
                state: tickbrew_proto::VirtualState::Mixed,
                ..
            }
        )),
        "{ms:?}"
    );
    assert!(
        ms.iter()
            .any(|m| matches!(m,EngineMessage::VirtualPosition{quantity:q,..} if q==remaining)),
        "{ms:?}"
    );
    assert!(
        !ms.iter().any(|m| matches!(m, EngineMessage::Error { .. })),
        "{ms:?}"
    );
    if matches!(kind, "limit" | "stop") {
        let primary = ms
            .iter()
            .find_map(|m| match m {
                EngineMessage::CommandReceived {
                    command_id,
                    client_order_id,
                    duplicate: false,
                } if command_id == id => Some(client_order_id.clone()),
                _ => None,
            })
            .expect("primary acknowledgment");
        c.send_raw(&order.to_string());
        let repeated = c.read_until(Duration::from_secs(2), |ms| {
            ms.iter().any(|m| {
                matches!(
                    m,
                    EngineMessage::CommandReceived {
                        duplicate: true,
                        ..
                    }
                )
            })
        });
        assert!(repeated.iter().any(|m| matches!(m, EngineMessage::CommandReceived { client_order_id, duplicate: true, .. } if client_order_id == &primary)), "{repeated:?}");
        assert!(
            !repeated
                .iter()
                .any(|m| matches!(m, EngineMessage::NettingPlan { .. })),
            "{repeated:?}"
        );
    }
}

#[test]
fn pending_netting_stop_closes_whole_position() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    pending_execution_case("stop", &["2"], "2", "off", "0");
}
#[test]
fn pending_netting_stop_partial() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    pending_execution_case("stop", &["3"], "1", "off", "2");
}
#[test]
fn pending_netting_stop_two_members() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    pending_execution_case("stop", &["2", "3"], "4", "off", "1");
}
#[test]
fn pending_netting_stop_cut() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    pending_execution_case("stop", &["2"], "3", "off", "0");
}
#[test]
fn pending_netting_stop_reversal() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    pending_execution_case("stop", &["2"], "3", "on", "1");
}
#[test]
fn pending_netting_limit_entry_at_market() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    pending_execution_case("limit", &[], "2", "off", "2");
}
#[test]
fn pending_netting_limit_add_at_market() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    pending_execution_case("limit", &["1"], "2", "off", "3");
}

#[test]
fn pending_netting_same_quote_triggers_plan_in_order() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    pending_execution_case("queue", &["3"], "2", "off", "0");
}
#[test]
fn pending_netting_cancel_before_trigger() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    pending_execution_case("cancel", &["3"], "2", "off", "3");
}
#[test]
fn pending_netting_modify_before_trigger() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    pending_execution_case("modify", &["3"], "2", "off", "2");
}

fn clx_submit_lifecycle(netting: bool, pending: bool) {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("config.json");
    let mut config = tickbrew_proto::config::EngineConfig::dev();
    config.accounts[0].oms = tickbrew_proto::config::Oms::Hedging;
    std::fs::write(&cfg, serde_json::to_vec(&config).unwrap()).unwrap();
    let engine = Engine::spawn_in(
        dir,
        &["--config", cfg.to_str().unwrap(), "--interval-ms", "100"],
    );
    let mut c = engine.client();
    c.expect_hello_and_first_quote();
    if netting {
        c.send_raw(&serde_json::json!({"v":1,"type":"set_account_settings","command_id":ACTION,"account":"SIM-001","settings":{"position_mode":"netting"}}).to_string());
        let messages = c.read_until(Duration::from_secs(10), |ms| ms.iter().any(|m| matches!(m, EngineMessage::AccountSettings{command_id:Some(id),..} if id==ACTION)));
        assert!(error_codes(&messages).is_empty(), "{messages:?}");
    }
    c.send(&typed(ID1, "buy", "1", "limit", Some("1.00"), None));
    c.read_until(Duration::from_secs(10), |ms| ms.iter().any(|m| matches!(m, EngineMessage::OrderEvent{event:OrderEventKind::Accepted|OrderEventKind::Emulated,command_id,..} if command_id==ID1)));
    let submit = typed(
        ID2,
        "buy",
        "1",
        if pending { "limit" } else { "market" },
        pending.then_some("1.00"),
        None,
    );
    let other = on_account(
        typed(ID3, "buy", "1", "limit", Some("1.00"), None),
        "SIM-002",
    );
    c.send_raw(
        &[clx_msg(CLX_ID1, &["SIM-001"]), submit.clone(), other]
            .iter()
            .map(|m| encode_gateway(m).unwrap())
            .collect::<Vec<_>>()
            .join("\n"),
    );
    let messages = c.read_until(Duration::from_secs(15), |ms| has_clx_summary(ms,CLX_ID1) && ms.iter().any(|m|matches!(m,EngineMessage::OrderEvent{event:OrderEventKind::Accepted,command_id,..} if command_id==ID3)));
    assert_eq!(
        error_codes(&messages),
        vec![(Some(ID2.into()), ErrorCode::InvalidState)],
        "{messages:?}"
    );
    assert!(messages.iter().any(|m|matches!(m,EngineMessage::Error{command_id:Some(id),message,..} if id==ID2 && message=="a panic close is in progress on SIM-001")));
    assert!(!messages.iter().any(|m|matches!(m,EngineMessage::OrderEvent{command_id,..}|EngineMessage::NettingPlan{command_id,..}|EngineMessage::CommandReceived{command_id,..} if command_id==ID2)), "{messages:?}");
    c.send(&submit);
    let after = c.read_until(Duration::from_secs(10), |ms| {
        ms.iter()
            .any(|m| matches!(m,EngineMessage::OrderEvent{command_id,..} if command_id==ID2))
    });
    assert!(error_codes(&after).is_empty(), "{after:?}");
    assert!(after.iter().any(|m| matches!(m,EngineMessage::CommandReceived{command_id,duplicate:false,..} if command_id==ID2)), "{after:?}");
}
#[test]
fn clx_refuses_raw_market_until_end() {
    clx_submit_lifecycle(false, false);
}
#[test]
fn clx_refuses_raw_pending_until_end() {
    clx_submit_lifecycle(false, true);
}
#[test]
fn clx_refuses_netting_market_until_end() {
    clx_submit_lifecycle(true, false);
}
#[test]
fn clx_refuses_netting_pending_until_end() {
    clx_submit_lifecycle(true, true);
}

/// Starts an engine on a settings file with one `SIM-001` entry. `Ok`: the settings it announced and its
/// standard error; `Err`: its exit status and standard error.
fn start_on_settings(
    values: &serde_json::Value,
    oms: tickbrew_proto::config::Oms,
) -> Result<(serde_json::Value, String), (Option<i32>, String)> {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("config.json");
    let settings = dir.path().join("settings.json");
    let socket = dir.path().join("engine.sock");
    let log = dir.path().join("engine.err");
    let mut config = tickbrew_proto::config::EngineConfig::dev();
    config.accounts[0].oms = oms;
    std::fs::write(&cfg, serde_json::to_vec(&config).unwrap()).unwrap();
    std::fs::write(
        &settings,
        serde_json::json!({"v":1,"accounts":{"SIM-001":values}}).to_string(),
    )
    .unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
        .arg("--socket")
        .arg(&socket)
        .arg("--config")
        .arg(&cfg)
        .arg("--settings-file")
        .arg(&settings)
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(&log).unwrap())
        .spawn()
        .unwrap();
    let mut engine = Engine { child, dir, socket };
    let deadline = Instant::now() + Duration::from_secs(60);
    while !engine.socket.exists() {
        if let Some(status) = engine.child.try_wait().unwrap() {
            let error = std::fs::read_to_string(&log).unwrap();
            assert!(!engine.socket.exists(), "{error}");
            return Err((status.code(), error));
        }
        assert!(
            Instant::now() < deadline,
            "the engine neither served nor exited"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    let mut client = engine.client();
    client.send(&GatewayMessage::Ping { nonce: 931 });
    let announced = client
        .read_until(Duration::from_secs(10), |m| {
            m.contains(&EngineMessage::Pong { nonce: 931 })
        })
        .iter()
        .find_map(|m| match m {
            EngineMessage::AccountSettings { settings, .. } => {
                Some(serde_json::to_value(settings).unwrap())
            }
            _ => None,
        })
        .expect("announced settings");
    Ok((announced, std::fs::read_to_string(&log).unwrap()))
}

#[test]
fn settings_files_written_before_authority_migrate_or_stop_the_engine() {
    use tickbrew_proto::config::Oms::Hedging;
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    for values in [
        serde_json::json!({"position_mode":"netting"}),
        serde_json::json!({"position_mode":"netting","external_positions":"apart"}),
    ] {
        let (status, error) = start_on_settings(&values, Hedging).unwrap_err();
        assert_eq!(status, Some(2), "{error}");
        for part in [
            "settings.json",
            "SIM-001",
            r#""authority": "full""#,
            r#""authority": "own""#,
        ] {
            assert!(error.contains(part), "{part}: {error}");
        }
    }
    for (values, lines) in [
        (
            serde_json::json!({"position_mode":"netting","external_positions":"join"}),
            1,
        ),
        (serde_json::json!({"external_positions":"apart"}), 1),
        (serde_json::json!({"external_positions":"join"}), 1),
        (serde_json::json!({"warnings_popup":"off"}), 0),
    ] {
        let (announced, error) = start_on_settings(&values, Hedging).unwrap();
        assert_eq!(announced["authority"], "full", "{values}");
        assert!(announced.get("external_positions").is_none());
        assert_eq!(
            error
                .lines()
                .filter(|l| l.contains("SIM-001") && l.contains("full authority"))
                .count(),
            lines,
            "{values}: {error}"
        );
    }
    let (announced, error) = start_on_settings(
        &serde_json::json!({"position_mode":"netting","authority":"own","external_positions":"join"}),
        Hedging,
    )
    .unwrap();
    assert_eq!(announced["authority"], "own");
    assert!(!error.contains("full authority"), "{error}");
    for values in [
        serde_json::json!({"external_positions":"bad"}),
        serde_json::json!({"authority":"own","external_positions":"bad"}),
    ] {
        let (status, error) = start_on_settings(&values, Hedging).unwrap_err();
        assert_eq!(status, Some(2), "{error}");
        assert!(error.contains("external_positions"), "{error}");
    }
    let (status, error) = start_on_settings(
        &serde_json::json!({"authority":"own"}),
        tickbrew_proto::config::Oms::Netting,
    )
    .unwrap_err();
    assert_eq!(status, Some(2), "{error}");
    assert!(
        error.contains("SIM-001") && error.contains("merges every order into one position"),
        "{error}"
    );
}

#[test]
fn authority_is_set_per_account_saved_and_refused_where_the_venue_nets() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    for own_refused in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("config.json");
        let settings = dir.path().join("settings.json");
        let mut config = tickbrew_proto::config::EngineConfig::dev();
        config.accounts[0].oms = if own_refused {
            tickbrew_proto::config::Oms::Netting
        } else {
            tickbrew_proto::config::Oms::Hedging
        };
        std::fs::write(&cfg, serde_json::to_vec(&config).unwrap()).unwrap();
        let engine = Engine::spawn_in(
            dir,
            &[
                "--config",
                cfg.to_str().unwrap(),
                "--settings-file",
                settings.to_str().unwrap(),
            ],
        );
        let mut client = engine.client();
        let mut set = |patch: serde_json::Value| {
            client.send_raw(&serde_json::json!({"v":1,"type":"set_account_settings","command_id":ID1,"account":"SIM-001","settings":patch}).to_string());
            client.send(&GatewayMessage::Ping { nonce: 932 });
            client
                .read_until(Duration::from_secs(10), |m| {
                    m.contains(&EngineMessage::Pong { nonce: 932 })
                })
                .into_iter()
                .find(|m| {
                    matches!(
                        m,
                        EngineMessage::Error { .. }
                            | EngineMessage::AccountSettings {
                                command_id: Some(_),
                                ..
                            }
                    )
                })
                .expect("an answer")
        };
        let answer = set(serde_json::json!({"external_positions":"join"}));
        assert!(
            matches!(&answer, EngineMessage::Error {code: ErrorCode::InvalidValue, message, ..} if message == "external_positions: unknown setting"),
            "{answer:?}"
        );
        let answer = set(serde_json::json!({"authority":"own"}));
        if own_refused {
            assert!(
                matches!(&answer, EngineMessage::Error {code: ErrorCode::UnsupportedSetting, message, ..} if message == "authority: the venue merges every order into one position"),
                "{answer:?}"
            );
            assert!(!settings.exists());
            continue;
        }
        assert!(
            matches!(&answer, EngineMessage::AccountSettings { .. }),
            "{answer:?}"
        );
        // `netting` with `full` writes the authority out, so the file is not mistaken for an old one.
        set(serde_json::json!({"position_mode":"netting","authority":"full"}));
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&std::fs::read_to_string(&settings).unwrap())
                .unwrap(),
            serde_json::json!({"v":1,"accounts":{"SIM-001":{"authority":"full","position_mode":"netting"}}})
        );
    }
}

#[test]
fn external_cancel_refuses_unknown_account_unknown_order_and_tickbrew_flow() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (_engine, mut c, order) = resting_limit();
    for (account, order_id, code) in [
        ("absent", order.as_str(), ErrorCode::UnknownAccount),
        ("SIM-001", "absent", ErrorCode::UnknownOrder),
        ("SIM-001", order.as_str(), ErrorCode::UnknownOrder),
    ] {
        c.send(&GatewayMessage::CancelExternalOrder {
            command_id: ID2.into(),
            account: account.into(),
            order_id: order_id.into(),
        });
        let messages = c.read_until(Duration::from_secs(10), |m| {
            m.iter().any(|m| matches!(m, EngineMessage::Error { .. }))
        });
        assert!(
            messages
                .iter()
                .any(|m| matches!(m, EngineMessage::Error {code:c,..} if *c == code)),
            "{messages:?}"
        );
        assert!(!messages.iter().any(|m| matches!(
            m,
            EngineMessage::CommandReceived { .. }
                | EngineMessage::OrderEvent { .. }
                | EngineMessage::ExternalOrder { .. }
        )));
        if account == "SIM-001" && order_id == order {
            assert!(messages.iter().any(|m| matches!(m, EngineMessage::Error {message,..} if message.contains("use cancel_order"))));
        }
    }
    c.send(&cancel_msg(ID3, ID1));
    let messages = c.read_until(Duration::from_secs(10), |m| {
        kinds(m).contains(&OrderEventKind::Canceled)
    });
    assert!(
        kinds(&messages).contains(&OrderEventKind::Canceled),
        "{messages:?}"
    );
}

#[test]
fn external_cancel_reused_command_precedes_unknown_account() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (_engine, mut c, order) = resting_limit();
    c.send(&GatewayMessage::CancelExternalOrder {
        command_id: ID1.into(),
        account: "absent".into(),
        order_id: order,
    });
    let messages = c.read_until(Duration::from_secs(10), |ms| {
        ms.iter().any(|m| matches!(m, EngineMessage::Error { .. }))
    });
    assert_eq!(messages.len(), 1, "{messages:?}");
    assert!(
        matches!(&messages[0], EngineMessage::Error { code: ErrorCode::InvalidValue, command_id: Some(id), .. } if id == ID1),
        "{messages:?}"
    );
    c.send(&cancel_msg(ID2, ID1));
    let messages = c.read_until(Duration::from_secs(10), |ms| {
        kinds(ms).contains(&OrderEventKind::Canceled)
    });
    assert!(kinds(&messages).contains(&OrderEventKind::Canceled));
}

#[test]
fn hello_carries_a_uuid_run_id_stable_across_connections_and_fresh_after_restart() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let read_hello_run_id = |engine: &Engine| -> String {
        let mut c = engine.client();
        let mut line = String::new();
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            match c.reader.read_line(&mut line) {
                Ok(n) if n > 0 && line.ends_with('\n') => break,
                _ => {}
            }
        }
        let v: serde_json::Value = serde_json::from_str(&line).expect("valid hello JSON");
        assert_eq!(v["type"], "hello", "{v}");
        let run_id = v["run_id"]
            .as_str()
            .unwrap_or_else(|| panic!("hello missing string run_id: {v}"));
        assert!(tickbrew_proto::is_uuid(run_id), "not a UUID: {run_id:?}");
        run_id.to_owned()
    };

    let engine1 = Engine::spawn_in(tempfile::tempdir().unwrap(), &["--interval-ms", "50"]);
    let first = read_hello_run_id(&engine1);
    std::thread::sleep(Duration::from_millis(100));
    let second = read_hello_run_id(&engine1);
    assert_eq!(
        first, second,
        "run_id must stay the same within one engine process"
    );
    drop(engine1);

    let engine2 = Engine::spawn_in(tempfile::tempdir().unwrap(), &["--interval-ms", "50"]);
    let after_restart = read_hello_run_id(&engine2);
    assert_ne!(
        first, after_restart,
        "a new engine process must produce a fresh run_id"
    );
}

#[test]
fn simulated_positions_opened_and_closed_while_disconnected_are_in_replay() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("syn.txt");
    // Hold 100.00 (ask 100.25) long enough to place resting orders, then drop to 99.50 (ask 99.75) to fill
    // SIM-002's buy limit, then rise to 100.50 (bid 100.50) to fill SIM-001's sell limit while disconnected.
    let mut text = "100.00\n".repeat(12);
    text.push_str(&"99.50\n".repeat(4));
    text.push_str(&"100.50\n".repeat(20));
    std::fs::write(&script, text).unwrap();
    let arg = format!("SYN={}", script.display());
    let engine = Engine::spawn_in(dir, &["--interval-ms", "150", "--script", &arg]);

    let mut c = engine.client();
    c.expect_hello_and_first_quote();

    // Open SIM-001 long 1 at market.
    let open_sim1 = GatewayMessage::SubmitOrder {
        expires_at: None,
        command_id: ID1.into(),
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        side: "buy".into(),
        order_type: "market".into(),
        quantity: "1".into(),
        price: None,
        trigger_price: None,
        stop_in_market: StopInMarket::Reject,
        custody: Custody::Venue,
    };
    c.send(&open_sim1);
    let opened = c.read_until(Duration::from_secs(10), |m| {
        m.iter().any(|x| {
            matches!(
                x,
                EngineMessage::PositionEvent {
                    account,
                    event: PositionEventKind::Opened,
                    ..
                } if account == "SIM-001"
            )
        })
    });
    assert!(
        opened.iter().any(|x| matches!(
            x,
            EngineMessage::PositionEvent {
                account,
                event: PositionEventKind::Opened,
                ..
            } if account == "SIM-001"
        )),
        "SIM-001 did not open: {opened:?}"
    );

    // Place resting limit sell on SIM-001 at 100.50 (will close SIM-001 once bid reaches 100.50)
    // and resting limit buy on SIM-002 at 99.75 (will open SIM-002 once ask reaches 99.75).
    c.send(&submit(ID2, "SIM-001", "sell", "1", "100.50"));
    c.send(&submit(ID3, "SIM-002", "buy", "1", "99.75"));
    let accepted = c.read_until(Duration::from_secs(10), |m| {
        let ok2 = m.iter().any(|x| {
            matches!(
                x,
                EngineMessage::OrderEvent {
                    command_id,
                    event: OrderEventKind::Accepted,
                    ..
                } if command_id == ID2
            )
        });
        let ok3 = m.iter().any(|x| {
            matches!(
                x,
                EngineMessage::OrderEvent {
                    command_id,
                    event: OrderEventKind::Accepted,
                    ..
                } if command_id == ID3
            )
        });
        ok2 && ok3
    });
    assert_eq!(
        accepted
            .iter()
            .filter(|x| matches!(
                x,
                EngineMessage::OrderEvent {
                    event: OrderEventKind::Accepted,
                    ..
                }
            ))
            .count(),
        2,
        "resting orders not accepted before disconnect: {accepted:?}"
    );

    // Disconnect while both resting orders trigger and fill on the scripted quotes.
    drop(c);
    std::thread::sleep(Duration::from_millis(3000));

    let mut c2 = engine.client();
    let replay = c2.read_until(Duration::from_secs(10), |m| {
        m.contains(&EngineMessage::ReplayDone)
    });
    assert_eq!(
        replay
            .iter()
            .filter(|m| matches!(m, EngineMessage::ReplayDone))
            .count(),
        1,
        "replay_done must appear once: {replay:?}"
    );
    assert_eq!(
        replay.last(),
        Some(&EngineMessage::ReplayDone),
        "replay_done must end the replay: {replay:?}"
    );
    let sim1_closed = replay.iter().any(|m| {
        matches!(
            m,
            EngineMessage::PositionEvent {
                account,
                event: PositionEventKind::Closed,
                side: PositionSide::Flat,
                ..
            } if account == "SIM-001"
        )
    });
    let sim2_open = replay.iter().any(|m| {
        matches!(
            m,
            EngineMessage::PositionEvent {
                account,
                event: PositionEventKind::Opened,
                side: PositionSide::Long,
                quantity,
                ..
            } if account == "SIM-002" && quantity == "1"
        )
    });
    assert!(
        sim1_closed,
        "closed SIM-001 position missing from replay: {replay:?}"
    );
    assert!(
        sim2_open,
        "opened SIM-002 position missing from replay: {replay:?}"
    );
}

#[test]
fn submit_from_closing_connection_is_known_to_query_command_and_order_is_seen_without_command_received()
 {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = Engine::spawn_in(tempfile::tempdir().unwrap(), &["--interval-ms", "100"]);

    // Wait until the engine is quoting.
    let mut c1 = engine.client();
    c1.expect_hello_and_first_quote();

    for i in 0..20usize {
        let cmd_id = format!("0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b{:02x}", i + 1);
        // Send a resting submit and close immediately.
        c1.send(&submit(&cmd_id, "SIM-001", "buy", "1", "50.00"));
        drop(c1);

        // Reconnect right away (retrying busy while the engine cleans up c1).
        let mut c2 = loop {
            let mut candidate = engine.client();
            let first = candidate.next(Duration::from_secs(5)).expect("first line");
            match first {
                EngineMessage::Error {
                    code: ErrorCode::Busy,
                    ..
                } => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                EngineMessage::Hello { .. } => break candidate,
                other => panic!("iter {i} ({cmd_id}): unexpected first line: {other:?}"),
            }
        };
        c2.send(&GatewayMessage::QueryCommand {
            command_id: cmd_id.clone(),
            account: "SIM-001".into(),
        });
        let mut msgs = c2.read_until(Duration::from_secs(10), |m| {
            m.iter().any(|x| {
                matches!(
                    x,
                    EngineMessage::CommandStatus { command_id, .. } if command_id == &cmd_id
                ) || matches!(
                    x,
                    EngineMessage::Error { command_id: Some(id), .. } if id == &cmd_id
                )
            })
        });
        let done_pos = msgs
            .iter()
            .position(|m| matches!(m, EngineMessage::ReplayDone))
            .unwrap_or_else(|| panic!("iter {i} ({cmd_id}): missing replay_done: {msgs:?}"));
        let status_pos = msgs
            .iter()
            .position(|m| {
                matches!(
                    m,
                    EngineMessage::CommandStatus {
                        command_id,
                        account,
                        ..
                    } if command_id == &cmd_id && account == "SIM-001"
                )
            })
            .unwrap_or_else(|| panic!("iter {i} ({cmd_id}): missing command_status: {msgs:?}"));
        assert!(
            done_pos < status_pos,
            "iter {i} ({cmd_id}): replay_done must precede command_status: {msgs:?}"
        );
        let EngineMessage::CommandStatus { state, .. } = &msgs[status_pos] else {
            unreachable!();
        };
        assert_ne!(
            *state,
            CommandState::NotReceived,
            "iter {i} ({cmd_id}): query_command answered not_received: {msgs:?}"
        );

        let order_seen = |list: &[EngineMessage]| {
            list.iter().any(|m| {
                matches!(
                    m,
                    EngineMessage::OrderSnapshot { command_id, .. }
                        | EngineMessage::OrderEvent { command_id, .. }
                        if command_id == &cmd_id
                )
            })
        };
        if !order_seen(&msgs) {
            let extra = c2.read_until(Duration::from_secs(10), order_seen);
            msgs.extend(extra);
        }
        assert!(
            order_seen(&msgs),
            "iter {i} ({cmd_id}): order did not appear in replay, query_command answer, or live within 10s: {msgs:?}"
        );
        assert!(
            !msgs.iter().any(|m| matches!(
                m,
                EngineMessage::CommandReceived { command_id, .. } if command_id == &cmd_id
            )),
            "iter {i} ({cmd_id}): command_id from closing connection must not get command_received again: {msgs:?}"
        );

        c1 = c2;
    }
}

fn reconnect_after_replay(engine: &Engine) -> Client {
    let mut c = loop {
        let mut candidate = engine.client();
        let first = candidate.next(Duration::from_secs(5)).expect("first line");
        match first {
            EngineMessage::Error {
                code: ErrorCode::Busy,
                ..
            } => {
                std::thread::sleep(Duration::from_millis(10));
            }
            EngineMessage::Hello { .. } => break candidate,
            other => panic!("unexpected first line: {other:?}"),
        }
    };
    let replay = c.read_until(Duration::from_secs(10), |m| {
        m.contains(&EngineMessage::ReplayDone)
    });
    assert!(
        replay.contains(&EngineMessage::ReplayDone),
        "missing replay_done: {replay:?}"
    );
    c
}

fn query_cmd(c: &mut Client, command_id: &str, account: &str) -> Vec<EngineMessage> {
    c.send(&GatewayMessage::QueryCommand {
        command_id: command_id.into(),
        account: account.into(),
    });
    let msgs = c.read_until(Duration::from_secs(5), |m| {
        m.iter().any(|x| {
            matches!(
                x,
                EngineMessage::CommandStatus { command_id: id, .. } if id.eq_ignore_ascii_case(command_id)
            ) || matches!(
                x,
                EngineMessage::Error { command_id: Some(id), .. } if id.eq_ignore_ascii_case(command_id)
            )
        })
    });
    msgs.into_iter()
        .filter(|m| {
            !matches!(
                m,
                EngineMessage::Quote { .. }
                    | EngineMessage::AccountBalance { .. }
                    | EngineMessage::VirtualPosition { .. }
                    | EngineMessage::PositionEvent { .. }
            )
        })
        .collect()
}

#[test]
fn query_command_reports_filled_canceled_denied_and_rejected_orders_while_disconnected() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("syn.txt");
    // Hold at 100.00 (ask 100.25) so limit buy at 99.75 rests, then drop to 99.50 (ask 99.75) to fill it.
    std::fs::write(
        &script,
        "100.00\n100.00\n100.00\n100.00\n100.00\n100.00\n100.00\n100.00\n99.50\n",
    )
    .unwrap();
    let script_arg = format!("SYN={}", script.display());
    let engine = Engine::spawn_in(dir, &["--interval-ms", "50", "--script", &script_arg]);

    const FILL_ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b11";
    const CANCEL_ORDER_ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b12";
    const CANCEL_CMD_ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b13";
    const DENY_ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b14";
    const REJECT_ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b15";

    let mut c1 = engine.client();
    c1.expect_hello_and_first_quote();
    // 1. Resting limit buy that will fill while nobody is connected.
    c1.send(&submit(FILL_ID, "SIM-001", "buy", "1", "99.75"));
    // 2. Resting limit buy that we immediately cancel before disconnecting.
    c1.send(&submit(CANCEL_ORDER_ID, "SIM-001", "buy", "1", "50.00"));
    c1.read_until(Duration::from_secs(10), |m| {
        m.iter().any(|x| {
            matches!(
                x,
                EngineMessage::OrderEvent {
                    command_id,
                    event: OrderEventKind::Accepted,
                    ..
                } if command_id == CANCEL_ORDER_ID
            )
        })
    });
    // Send cancel, denied submit (exceeds balance), and rejected stop-in-market, then disconnect immediately.
    c1.send(&GatewayMessage::CancelOrder {
        command_id: CANCEL_CMD_ID.into(),
        account: "SIM-001".into(),
        order_command_id: CANCEL_ORDER_ID.into(),
    });
    c1.send(&submit(DENY_ID, "SIM-001", "buy", "20000", "99.00"));
    c1.send(&GatewayMessage::SubmitOrder {
        expires_at: None,
        command_id: REJECT_ID.into(),
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        side: "buy".into(),
        order_type: "stop".into(),
        quantity: "1".into(),
        price: None,
        trigger_price: Some("100.25".into()),
        stop_in_market: StopInMarket::Reject,
        custody: Custody::Venue,
    });
    drop(c1);

    // Wait for the scripted price drop to fill FILL_ID while nobody is connected.
    std::thread::sleep(Duration::from_millis(700));

    let mut c2 = reconnect_after_replay(&engine);

    // Filled order: snapshot with status=filled, reason=None, command_status=done.
    let filled = query_cmd(&mut c2, FILL_ID, "SIM-001");
    assert!(
        matches!(
            filled.as_slice(),
            [
                EngineMessage::OrderSnapshot {
                    command_id,
                    status: OrderStatus::Filled,
                    reason: None,
                    ..
                },
                EngineMessage::CommandStatus {
                    command_id: status_id,
                    account,
                    state: CommandState::Done,
                    code: None,
                    message: None,
                }
            ] if command_id == FILL_ID && status_id == FILL_ID && account == "SIM-001"
        ),
        "filled query: {filled:?}"
    );

    // Canceled order: snapshot with status=canceled, reason=None, command_status=done.
    let canceled = query_cmd(&mut c2, CANCEL_ORDER_ID, "SIM-001");
    assert!(
        matches!(
            canceled.as_slice(),
            [
                EngineMessage::OrderSnapshot {
                    command_id,
                    status: OrderStatus::Canceled,
                    reason: None,
                    ..
                },
                EngineMessage::CommandStatus {
                    command_id: status_id,
                    account,
                    state: CommandState::Done,
                    code: None,
                    message: None,
                }
            ] if command_id == CANCEL_ORDER_ID && status_id == CANCEL_ORDER_ID && account == "SIM-001"
        ),
        "canceled query: {canceled:?}"
    );

    // Denied order: snapshot with status=denied, reason=Some(non-empty), command_status=done.
    let denied = query_cmd(&mut c2, DENY_ID, "SIM-001");
    assert!(
        matches!(
            denied.as_slice(),
            [
                EngineMessage::OrderSnapshot {
                    command_id,
                    status: OrderStatus::Denied,
                    reason: Some(reason),
                    ..
                },
                EngineMessage::CommandStatus {
                    command_id: status_id,
                    account,
                    state: CommandState::Done,
                    code: None,
                    message: None,
                }
            ] if command_id == DENY_ID && !reason.is_empty() && status_id == DENY_ID && account == "SIM-001"
        ),
        "denied query: {denied:?}"
    );

    // Rejected order: snapshot with status=rejected, reason=Some(non-empty), command_status=done.
    let rejected = query_cmd(&mut c2, REJECT_ID, "SIM-001");
    assert!(
        matches!(
            rejected.as_slice(),
            [
                EngineMessage::OrderSnapshot {
                    command_id,
                    status: OrderStatus::Rejected,
                    reason: Some(reason),
                    ..
                },
                EngineMessage::CommandStatus {
                    command_id: status_id,
                    account,
                    state: CommandState::Done,
                    code: None,
                    message: None,
                }
            ] if command_id == REJECT_ID && reason.contains("in the market") && status_id == REJECT_ID && account == "SIM-001"
        ),
        "rejected query: {rejected:?}"
    );
}

#[test]
fn query_command_reports_server_and_node_refusals_and_replaces_refusal_on_acceptance() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("engine.json");
    std::fs::write(
        &cfg,
        r#"{"accounts":[
            {"id":"SIM-001","oms":"hedging","currency":"USD","starting_balance":"1000000"},
            {"id":"SIM-002","oms":"netting","currency":"USD","starting_balance":"1000000"}
        ],"instruments":[
            {"symbol":"SYN","tick_size":"0.25","size_increment":"1","quote_currency":"USD","start_price":"100.00","top_size":"10"}
        ]}"#,
    )
    .unwrap();
    let engine = Engine::spawn_in(
        dir,
        &["--interval-ms", "100", "--config", cfg.to_str().unwrap()],
    );
    let mut c = engine.client();
    c.expect_hello_and_first_quote();

    const SRV_MALFORMED: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b21";
    const SRV_DECODE_VAL: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b22";
    const SRV_ACCOUNT: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b23";
    const SRV_SYMBOL: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b24";
    const SRV_GRID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b25";
    const NODE_POS: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b26";
    const NODE_UNSUP: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b27";
    const NODE_MIXED: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b28";
    const REUSED_ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b29";
    const OPEN_LONG: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b2a";
    const OPEN_SHORT: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b2b";
    const SET_NETTING: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b2c";

    // Server refusals: malformed, decode invalid_value, unknown_account, unknown_symbol, grid invalid_value.
    c.send_raw(&format!(
        r#"{{"v":1,"type":"submit_order","command_id":"{SRV_MALFORMED}","account":"SIM-001","symbol":"SYN","side":"buy","order_type":"limit","quantity":"1","price":"99.75"}}"#
    ));
    c.send_raw(&format!(
        r#"{{"v":1,"type":"submit_order","command_id":"{SRV_DECODE_VAL}","account":"SIM-001","symbol":"SYN","side":"buy","order_type":"limit","quantity":"0","price":"99.75","stop_in_market":"reject"}}"#
    ));
    c.send(&submit(SRV_ACCOUNT, "NO-SUCH", "buy", "1", "99.75"));
    c.send(&GatewayMessage::SubmitOrder {
        expires_at: None,
        command_id: SRV_SYMBOL.into(),
        account: "SIM-001".into(),
        symbol: "NOPE".into(),
        side: "buy".into(),
        order_type: "limit".into(),
        quantity: "1".into(),
        price: Some("99.75".into()),
        trigger_price: None,
        stop_in_market: StopInMarket::Reject,
        custody: Custody::Venue,
    });
    c.send(&submit(SRV_GRID, "SIM-001", "buy", "1", "99.10"));
    // Node refusal: unknown_position.
    c.send(&GatewayMessage::ClosePosition {
        expires_at: None,
        command_id: NODE_POS.into(),
        account: "SIM-001".into(),
        position_id: "P-MISSING".into(),
    });
    // Open a mixed position on hedging SIM-001, then switch SIM-001 to netting to test unsupported_order & mixed_position.
    for (id, side) in [(OPEN_LONG, "buy"), (OPEN_SHORT, "sell")] {
        c.send(&GatewayMessage::SubmitOrder {
            expires_at: None,
            command_id: id.into(),
            account: "SIM-001".into(),
            symbol: "SYN".into(),
            side: side.into(),
            order_type: "market".into(),
            quantity: "1".into(),
            price: None,
            trigger_price: None,
            stop_in_market: StopInMarket::Reject,
            custody: Custody::Venue,
        });
    }
    c.read_until(Duration::from_secs(10), |m| {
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
            >= 2
    });
    c.send(&GatewayMessage::SetAccountSettings {
        expires_at: None,
        command_id: SET_NETTING.into(),
        account: "SIM-001".into(),
        settings: [("position_mode".into(), "netting".into())].into(),
    });
    c.read_until(Duration::from_secs(10), |m| {
        m.iter().any(|x| {
            matches!(
                x,
                EngineMessage::AccountSettings {
                    command_id: Some(id),
                    ..
                } if id == SET_NETTING
            )
        })
    });
    // Node refusal: unsupported_order (stop_limit in netting).
    c.send(&GatewayMessage::SubmitOrder {
        expires_at: None,
        command_id: NODE_UNSUP.into(),
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        side: "buy".into(),
        order_type: "stop_limit".into(),
        quantity: "1".into(),
        price: Some("101.25".into()),
        trigger_price: Some("101.00".into()),
        stop_in_market: StopInMarket::Reject,
        custody: Custody::Venue,
    });
    // Node refusal: mixed_position (market submit on mixed virtual position).
    c.send(&GatewayMessage::SubmitOrder {
        expires_at: None,
        command_id: NODE_MIXED.into(),
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        side: "buy".into(),
        order_type: "market".into(),
        quantity: "1".into(),
        price: None,
        trigger_price: None,
        stop_in_market: StopInMarket::Reject,
        custody: Custody::Venue,
    });
    // Drain the node errors before querying.
    c.read_until(Duration::from_secs(10), |m| {
        m.iter().any(|x| {
            matches!(
                x,
                EngineMessage::Error {
                    command_id: Some(id),
                    ..
                } if id == NODE_MIXED
            )
        })
    });

    for (id, acc, expected) in [
        (SRV_MALFORMED, "SIM-001", ErrorCode::Malformed),
        (SRV_DECODE_VAL, "SIM-001", ErrorCode::InvalidValue),
        (SRV_ACCOUNT, "NO-SUCH", ErrorCode::UnknownAccount),
        (SRV_SYMBOL, "SIM-001", ErrorCode::UnknownSymbol),
        (SRV_GRID, "SIM-001", ErrorCode::InvalidValue),
        (NODE_POS, "SIM-001", ErrorCode::UnknownPosition),
        (NODE_UNSUP, "SIM-001", ErrorCode::UnsupportedOrder),
        (NODE_MIXED, "SIM-001", ErrorCode::MixedPosition),
    ] {
        let ans = query_cmd(&mut c, id, acc);
        assert!(
            matches!(
                ans.as_slice(),
                [EngineMessage::CommandStatus {
                    command_id,
                    account,
                    state: CommandState::Refused,
                    code: Some(code),
                    message: Some(msg),
                }] if command_id == id && account == acc && *code == expected && !msg.is_empty()
            ),
            "refusal query for {id}: {ans:?}"
        );
        // Wrong account gets not_received and leaks nothing.
        let wrong = query_cmd(&mut c, id, "SIM-002");
        assert_eq!(
            wrong,
            vec![EngineMessage::CommandStatus {
                command_id: id.into(),
                account: "SIM-002".into(),
                state: CommandState::NotReceived,
                code: None,
                message: None,
            }],
            "wrong account for refused {id}: {wrong:?}"
        );
    }

    // Refused command id can be reused and accepted; later acceptance replaces the refusal,
    // and a repeat or conflicting reuse never overwrites the accepted command.
    c.send(&GatewayMessage::SubmitOrder {
        expires_at: None,
        command_id: REUSED_ID.into(),
        account: "SIM-002".into(),
        symbol: "NOPE".into(),
        side: "buy".into(),
        order_type: "limit".into(),
        quantity: "1".into(),
        price: Some("50.00".into()),
        trigger_price: None,
        stop_in_market: StopInMarket::Reject,
        custody: Custody::Venue,
    });
    c.read_until(Duration::from_secs(5), |m| {
        m.iter().any(|x| {
            matches!(
                x,
                EngineMessage::Error {
                    command_id: Some(id),
                    ..
                } if id == REUSED_ID
            )
        })
    });
    let refused = query_cmd(&mut c, REUSED_ID, "SIM-002");
    assert!(
        matches!(
            refused.as_slice(),
            [EngineMessage::CommandStatus {
                state: CommandState::Refused,
                code: Some(ErrorCode::UnknownSymbol),
                ..
            }]
        ),
        "{refused:?}"
    );
    // Now accept REUSED_ID on SIM-002.
    c.send(&submit(REUSED_ID, "SIM-002", "buy", "1", "50.00"));
    c.read_until(Duration::from_secs(10), |m| {
        m.iter().any(|x| {
            matches!(
                x,
                EngineMessage::OrderEvent {
                    command_id,
                    event: OrderEventKind::Accepted,
                    ..
                } if command_id == REUSED_ID
            )
        })
    });
    // Send a duplicate and a conflicting reuse (different account) — neither may overwrite REUSED_ID.
    c.send(&submit(REUSED_ID, "SIM-002", "buy", "1", "50.00"));
    c.send(&submit(REUSED_ID, "SIM-001", "buy", "1", "50.00"));
    c.read_until(Duration::from_secs(5), |m| {
        m.iter().any(|x| {
            matches!(
                x,
                EngineMessage::Error {
                    command_id: Some(id),
                    code: ErrorCode::InvalidValue,
                    ..
                } if id == REUSED_ID
            )
        })
    });
    let accepted = query_cmd(&mut c, REUSED_ID, "SIM-002");
    assert!(
        matches!(
            accepted.as_slice(),
            [
                EngineMessage::OrderSnapshot {
                    command_id,
                    status: OrderStatus::Accepted,
                    ..
                },
                EngineMessage::CommandStatus {
                    command_id: sid,
                    account,
                    state: CommandState::InProgress,
                    code: None,
                    message: None,
                }
            ] if command_id == REUSED_ID && sid == REUSED_ID && account == "SIM-002"
        ),
        "accepted query after reuse + conflicts: {accepted:?}"
    );
}

#[test]
fn query_command_handles_never_sent_wrong_account_wrong_kind_and_behind_submit() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = Engine::spawn_in(tempfile::tempdir().unwrap(), &["--interval-ms", "100"]);
    let mut c = engine.client();
    c.expect_hello_and_first_quote();

    const NEVER: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b31";
    const BEHIND: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b32";
    const CANCEL: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b33";
    const CLX: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b34";
    const SETTINGS: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b35";

    // Never sent -> not_received.
    assert_eq!(
        query_cmd(&mut c, NEVER, "SIM-001"),
        vec![EngineMessage::CommandStatus {
            command_id: NEVER.into(),
            account: "SIM-001".into(),
            state: CommandState::NotReceived,
            code: None,
            message: None,
        }]
    );

    // Query sent right behind its submit on the same connection sees the command as in_progress
    // (never not_received), ordered after command_received.
    c.send(&submit(BEHIND, "SIM-001", "buy", "1", "50.00"));
    c.send(&GatewayMessage::QueryCommand {
        command_id: BEHIND.into(),
        account: "SIM-001".into(),
    });
    let after = c.read_until(Duration::from_secs(10), |m| {
        m.iter().any(|x| {
            matches!(
                x,
                EngineMessage::CommandStatus { command_id, .. } if command_id == BEHIND
            )
        })
    });
    assert!(
        after.iter().any(|m| matches!(
            m,
            EngineMessage::CommandReceived { command_id, duplicate: false, .. } if command_id == BEHIND
        )),
        "command_received must precede query answer: {after:?}"
    );
    assert!(
        after.iter().any(|m| matches!(
            m,
            EngineMessage::CommandStatus {
                command_id,
                account,
                state: CommandState::InProgress,
                code: None,
                message: None,
            } if command_id == BEHIND && account == "SIM-001"
        )),
        "query behind submit must be in_progress (never not_received): {after:?}"
    );
    // Once NautilusTrader accepts the resting order, a follow-up query returns its snapshot + in_progress.
    if !after.iter().any(|m| {
        matches!(
            m,
            EngineMessage::OrderEvent {
                command_id,
                event: OrderEventKind::Accepted,
                ..
            } if command_id == BEHIND
        )
    }) {
        c.read_until(Duration::from_secs(10), |m| {
            m.iter().any(|x| {
                matches!(
                    x,
                    EngineMessage::OrderEvent {
                        command_id,
                        event: OrderEventKind::Accepted,
                        ..
                    } if command_id == BEHIND
                )
            })
        });
    }
    let after_accept = query_cmd(&mut c, BEHIND, "SIM-001");
    assert!(
        matches!(
            after_accept.as_slice(),
            [
                EngineMessage::OrderSnapshot {
                    command_id,
                    status: OrderStatus::Accepted,
                    ..
                },
                EngineMessage::CommandStatus {
                    command_id: sid,
                    account,
                    state: CommandState::InProgress,
                    code: None,
                    message: None,
                }
            ] if command_id == BEHIND && sid == BEHIND && account == "SIM-001"
        ),
        "accepted resting order query: {after_accept:?}"
    );

    // Wrong account for live order -> not_received, no snapshot leaked.
    assert_eq!(
        query_cmd(&mut c, BEHIND, "SIM-002"),
        vec![EngineMessage::CommandStatus {
            command_id: BEHIND.into(),
            account: "SIM-002".into(),
            state: CommandState::NotReceived,
            code: None,
            message: None,
        }]
    );

    // Non-submit/close/keep commands: cancel_order, panic_close, set_account_settings -> error invalid_state.
    c.send(&GatewayMessage::CancelOrder {
        command_id: CANCEL.into(),
        account: "SIM-001".into(),
        order_command_id: BEHIND.into(),
    });
    c.send(&GatewayMessage::PanicClose {
        expires_at: None,
        command_id: CLX.into(),
        accounts: vec!["SIM-001".into()],
    });
    c.send(&GatewayMessage::SetAccountSettings {
        expires_at: None,
        command_id: SETTINGS.into(),
        account: "SIM-001".into(),
        settings: [("warnings_confirm".into(), "off".into())].into(),
    });
    c.read_until(Duration::from_secs(10), |m| {
        let canceled = m.iter().any(|x| {
            matches!(
                x,
                EngineMessage::OrderEvent {
                    command_id,
                    event: OrderEventKind::Canceled,
                    ..
                } if command_id == BEHIND
            )
        });
        let clx_done = m.iter().any(|x| {
            matches!(
                x,
                EngineMessage::ClxSummary {
                    command_id,
                    last: true,
                    ..
                } if command_id == CLX
            )
        });
        let settings_done = m.iter().any(|x| {
            matches!(
                x,
                EngineMessage::AccountSettings {
                    command_id: Some(id),
                    ..
                } if id == SETTINGS
            )
        });
        canceled && clx_done && settings_done
    });

    for id in [CANCEL, CLX, SETTINGS] {
        let ans = query_cmd(&mut c, id, "SIM-001");
        assert!(
            matches!(
                ans.as_slice(),
                [EngineMessage::Error {
                    command_id: Some(err_id),
                    code: ErrorCode::InvalidState,
                    ..
                }] if err_id == id
            ),
            "non-queryable {id} must answer error invalid_state: {ans:?}"
        );
        // On another account, still not_received (never reveals the other account's command).
        assert_eq!(
            query_cmd(&mut c, id, "SIM-002"),
            vec![EngineMessage::CommandStatus {
                command_id: id.into(),
                account: "SIM-002".into(),
                state: CommandState::NotReceived,
                code: None,
                message: None,
            }]
        );
    }
}

#[test]
fn query_command_reports_converted_stop_and_market_order_while_disconnected() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = Engine::spawn_in(tempfile::tempdir().unwrap(), &["--interval-ms", "50"]);
    const STOP_ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b41";
    let market_id = format!("{STOP_ID}{MARKET_ORDER_SUFFIX}");

    let mut c1 = engine.client();
    c1.expect_hello_and_first_quote();
    // Submit a stop already in the market with stop_in_market=market and disconnect immediately.
    c1.send(&GatewayMessage::SubmitOrder {
        expires_at: None,
        command_id: STOP_ID.into(),
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        side: "buy".into(),
        order_type: "stop".into(),
        quantity: "1".into(),
        price: None,
        trigger_price: Some("100.25".into()),
        stop_in_market: StopInMarket::Market,
        custody: Custody::Venue,
    });
    drop(c1);

    std::thread::sleep(Duration::from_millis(300));
    let mut c2 = reconnect_after_replay(&engine);

    // Querying the stop returns: conversion line(s), stop snapshot (rejected + reason), .m snapshot (filled), command_status done.
    let ans = query_cmd(&mut c2, STOP_ID, "SIM-001");
    assert!(
        matches!(
            ans.as_slice(),
            [
                EngineMessage::Conversion {
                    stage: ConversionStage::Started,
                    route: ConversionRoute::Direct,
                    order_command_id,
                    market_command_id,
                    ..
                },
                EngineMessage::OrderSnapshot {
                    command_id: stop_cid,
                    status: OrderStatus::Rejected,
                    reason: Some(_),
                    ..
                },
                EngineMessage::OrderSnapshot {
                    command_id: mkt_cid,
                    status: OrderStatus::Filled,
                    reason: None,
                    ..
                },
                EngineMessage::CommandStatus {
                    command_id: status_id,
                    account,
                    state: CommandState::Done,
                    code: None,
                    message: None,
                }
            ] if order_command_id == STOP_ID
                && market_command_id == &market_id
                && stop_cid == STOP_ID
                && mkt_cid == &market_id
                && status_id == STOP_ID
                && account == "SIM-001"
        ),
        "converted stop query: {ans:?}"
    );

    // Querying <command_id>.m by itself returns its snapshot and command_status done.
    let mkt = query_cmd(&mut c2, &market_id, "SIM-001");
    assert!(
        matches!(
            mkt.as_slice(),
            [
                EngineMessage::OrderSnapshot {
                    command_id,
                    status: OrderStatus::Filled,
                    reason: None,
                    ..
                },
                EngineMessage::CommandStatus {
                    command_id: sid,
                    account,
                    state: CommandState::Done,
                    code: None,
                    message: None,
                }
            ] if command_id == &market_id && sid == &market_id && account == "SIM-001"
        ),
        "market conversion query: {mkt:?}"
    );
}

#[test]
fn query_command_logs_command_skips_exit_after_receive_fault_and_stays_whole_during_live_fills() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // Part A: query_command is written to --command-log and does NOT fire --fault exit-after-receive.
    {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("commands.ndjson");
        let engine = Engine::spawn_in(
            dir,
            &[
                "--interval-ms",
                "100",
                "--command-log",
                log.to_str().unwrap(),
                "--fault",
                "exit-after-receive",
            ],
        );
        let mut c = engine.client();
        c.expect_hello_and_first_quote();
        let ans = query_cmd(&mut c, ID1, "SIM-001");
        assert_eq!(
            ans,
            vec![EngineMessage::CommandStatus {
                command_id: ID1.into(),
                account: "SIM-001".into(),
                state: CommandState::NotReceived,
                code: None,
                message: None,
            }]
        );
        // Engine is still alive (ping succeeds) and the query was logged.
        c.send(&GatewayMessage::Ping { nonce: 7 });
        let pong = c.read_until(Duration::from_secs(5), |m| {
            m.contains(&EngineMessage::Pong { nonce: 7 })
        });
        assert!(pong.contains(&EngineMessage::Pong { nonce: 7 }));
        let logged = std::fs::read_to_string(&log).unwrap();
        assert!(logged.contains("\"type\":\"query_command\""), "{logged}");
        assert!(logged.contains(ID1), "{logged}");
    }

    // Part B: while live partial fills and final fill of an order arrive across ticks,
    // query_command observes a partially_filled snapshot with its exact filled_qty, then the
    // final filled snapshot, and every answer arrives whole (no OrderEvent of ID2 between its parts).
    {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("syn.txt");
        // Marketable limit larger than top_size (2) fills 2 per tick across 5 ticks.
        std::fs::write(
            &script,
            "100.00 2\n100.00 2\n100.00 2\n100.00 2\n100.00 2\n100.00 2\n100.00 2\n",
        )
        .unwrap();
        let script_arg = format!("SYN={}", script.display());
        let engine = Engine::spawn_in(dir, &["--interval-ms", "120", "--script", &script_arg]);
        let mut c = engine.client();
        c.expect_hello_and_first_quote();
        c.send(&submit(ID2, "SIM-001", "buy", "10", "100.25"));
        let mut all = c.read_until(Duration::from_secs(5), |m| {
            m.iter().any(|x| {
                matches!(
                    x,
                    EngineMessage::OrderEvent {
                        command_id,
                        event: OrderEventKind::PartiallyFilled,
                        ..
                    } if command_id == ID2
                )
            })
        });
        assert!(
            all.iter().any(|x| matches!(
                x,
                EngineMessage::OrderEvent {
                    command_id,
                    event: OrderEventKind::PartiallyFilled,
                    ..
                } if command_id == ID2
            )),
            "expected initial partial fill before querying: {all:?}"
        );
        // Query immediately while partially filled, then again across remaining ticks until filled.
        for _ in 0..6 {
            c.send(&GatewayMessage::QueryCommand {
                command_id: ID2.into(),
                account: "SIM-001".into(),
            });
            std::thread::sleep(Duration::from_millis(60));
        }
        all.extend(c.read_until(Duration::from_secs(10), |m| {
            m.iter().any(|x| {
                matches!(
                    x,
                    EngineMessage::OrderEvent {
                        command_id,
                        event: OrderEventKind::Filled,
                        ..
                    } if command_id == ID2
                )
            })
        }));
        c.send(&GatewayMessage::QueryCommand {
            command_id: ID2.into(),
            account: "SIM-001".into(),
        });
        let total_queries = 7;
        let already_statuses = all
            .iter()
            .filter(|x| {
                matches!(
                    x,
                    EngineMessage::CommandStatus { command_id, .. } if command_id == ID2
                )
            })
            .count();
        if already_statuses < total_queries {
            all.extend(c.read_until(Duration::from_secs(10), |m| {
                let extra = m
                    .iter()
                    .filter(|x| {
                        matches!(
                            x,
                            EngineMessage::CommandStatus { command_id, .. } if command_id == ID2
                        )
                    })
                    .count();
                already_statuses + extra >= total_queries
            }));
        }

        // Every OrderSnapshot of ID2 must be immediately followed by CommandStatus of ID2 (no live event of ID2 in between),
        // and we must have observed a PartiallyFilled snapshot with its exact partial filled_qty and InProgress state,
        // as well as the final Filled snapshot with filled_qty "10" and Done state.
        let id2_lines: Vec<&EngineMessage> = all
            .iter()
            .filter(|m| match m {
                EngineMessage::OrderSnapshot { command_id, .. }
                | EngineMessage::OrderEvent { command_id, .. }
                | EngineMessage::CommandStatus { command_id, .. }
                | EngineMessage::CommandReceived { command_id, .. } => command_id == ID2,
                _ => false,
            })
            .collect();
        let mut last_event_filled_qty: Option<&str> = None;
        let mut saw_partial_snapshot = false;
        let mut saw_filled_snapshot = false;
        for (i, msg) in id2_lines.iter().enumerate() {
            match msg {
                EngineMessage::OrderEvent {
                    filled_qty: Some(fq),
                    ..
                } => {
                    last_event_filled_qty = Some(fq.as_str());
                }
                EngineMessage::OrderSnapshot {
                    status, filled_qty, ..
                } => {
                    let next = id2_lines.get(i + 1);
                    assert!(
                        matches!(next, Some(EngineMessage::CommandStatus { .. })),
                        "live line interleaved inside query answer at {i}: {id2_lines:?}"
                    );
                    if let Some(expected_fq) = last_event_filled_qty {
                        assert_eq!(
                            filled_qty.as_str(),
                            expected_fq,
                            "snapshot filled_qty out of order with preceding live event at {i}: {id2_lines:?}"
                        );
                    }
                    if *status == OrderStatus::PartiallyFilled {
                        assert!(
                            matches!(filled_qty.as_str(), "2" | "4" | "6" | "8"),
                            "expected partial filled_qty in {{2,4,6,8}}, got {filled_qty:?}: {id2_lines:?}"
                        );
                        assert!(
                            matches!(
                                next,
                                Some(EngineMessage::CommandStatus {
                                    state: CommandState::InProgress,
                                    ..
                                })
                            ),
                            "partially_filled snapshot must end with in_progress: {id2_lines:?}"
                        );
                        saw_partial_snapshot = true;
                    } else if *status == OrderStatus::Filled {
                        assert_eq!(filled_qty, "10", "filled snapshot qty: {id2_lines:?}");
                        assert!(
                            matches!(
                                next,
                                Some(EngineMessage::CommandStatus {
                                    state: CommandState::Done,
                                    ..
                                })
                            ),
                            "filled snapshot must end with done: {id2_lines:?}"
                        );
                        saw_filled_snapshot = true;
                    }
                }
                _ => {}
            }
        }
        assert!(
            saw_partial_snapshot,
            "expected at least one partially_filled snapshot with its filled_qty: {id2_lines:?}"
        );
        assert!(
            saw_filled_snapshot,
            "expected final filled snapshot: {id2_lines:?}"
        );
    }
}

/// `msg` as one line carrying `expires_at`, also for a message that has no such field.
fn expiring(msg: &GatewayMessage, expires_at: u64) -> String {
    let mut line: serde_json::Value = serde_json::from_str(&encode_gateway(msg).unwrap()).unwrap();
    line["expires_at"] = expires_at.into();
    line.to_string()
}

/// Everything but the lines the market sends on its own.
fn read_answers(c: &mut Client, window: Duration) -> Vec<EngineMessage> {
    c.read_until(window, |_| false)
        .into_iter()
        .filter(|m| {
            !matches!(
                m,
                EngineMessage::Quote { .. }
                    | EngineMessage::AccountBalance { .. }
                    | EngineMessage::VirtualPosition { .. }
                    | EngineMessage::PositionEvent { .. }
            )
        })
        .collect()
}

#[test]
fn each_command_expired_in_the_node_queue_is_refused_and_starts_nothing() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (_engine, mut c, _) = resting_limit();
    let position = open_long_as(&mut c, ID2, "1");
    read_answers(&mut c, Duration::from_millis(500));

    const SUBMIT: &str = "e0000000-5d4a-4e1b-9c7a-1f2e3d4c5b01";
    const MODIFY: &str = "e0000000-5d4a-4e1b-9c7a-1f2e3d4c5b02";
    const CLOSE: &str = "e0000000-5d4a-4e1b-9c7a-1f2e3d4c5b03";
    const KEEP: &str = "e0000000-5d4a-4e1b-9c7a-1f2e3d4c5b04";
    const PANIC: &str = "e0000000-5d4a-4e1b-9c7a-1f2e3d4c5b05";
    const SETTINGS: &str = "e0000000-5d4a-4e1b-9c7a-1f2e3d4c5b06";

    let submit = submit(SUBMIT, "SIM-001", "buy", "1", "50.00");
    let modify = modify_msg(MODIFY, ID1, Some("9"), None, None);
    let close = close_msg(CLOSE, &position);
    let keep = GatewayMessage::KeepSide {
        expires_at: None,
        command_id: KEEP.into(),
        account: "SIM-001".into(),
        virtual_id: "virtual-SYN".into(),
        side: PositionSide::Long,
    };
    let panic = clx_msg(PANIC, &["SIM-001", "SIM-002"]);
    let settings = serde_json::json!({"v":1,"type":"set_account_settings","command_id":SETTINGS,"account":"SIM-001","settings":{"warnings_confirm":"off"}});

    for msg in [&submit, &modify, &close, &keep, &panic] {
        c.send_raw(&expiring(msg, 1));
    }
    let mut expired_settings = settings.clone();
    expired_settings["expires_at"] = 1.into();
    c.send_raw(&expired_settings.to_string());

    let answers = read_answers(&mut c, Duration::from_secs(2));
    let mut refused: Vec<_> = answers
        .iter()
        .map(|m| match m {
            EngineMessage::Error {
                command_id: Some(id),
                code: ErrorCode::Expired,
                ..
            } => id.as_str(),
            other => panic!("only refusals were expected: {other:?} in {answers:?}"),
        })
        .collect();
    refused.sort_unstable();
    assert_eq!(refused, [SUBMIT, MODIFY, CLOSE, KEEP, PANIC, SETTINGS]);

    for id in [SUBMIT, CLOSE, KEEP] {
        let answer = query_cmd(&mut c, id, "SIM-001");
        assert!(
            matches!(
                answer.as_slice(),
                [EngineMessage::CommandStatus {
                    state: CommandState::Refused,
                    code: Some(ErrorCode::Expired),
                    ..
                }]
            ),
            "{id}: {answer:?}"
        );
    }
    // The others are not queryable, for every account the command named.
    for (id, account) in [
        (MODIFY, "SIM-001"),
        (PANIC, "SIM-001"),
        (PANIC, "SIM-002"),
        (SETTINGS, "SIM-001"),
    ] {
        let answer = query_cmd(&mut c, id, account);
        assert!(
            matches!(
                answer.as_slice(),
                [EngineMessage::Error {
                    code: ErrorCode::InvalidState,
                    ..
                }]
            ),
            "{id} on {account}: {answer:?}"
        );
    }

    // Each reservation was released, and a time still ahead on the host clock starts the command.
    let ahead = tickbrew_proto::host_clock_ns() + 60_000_000_000;
    for (id, msg) in [(MODIFY, &modify), (CLOSE, &close), (SUBMIT, &submit)] {
        c.send_raw(&expiring(msg, ahead));
        let answers = c.read_until(Duration::from_secs(10), |m| received_for(m, id).is_some());
        assert_eq!(
            received_for(&answers, id).map(|r| r.1),
            Some(false),
            "{id}: {answers:?}"
        );
    }
    let mut live_settings = settings;
    live_settings["expires_at"] = ahead.into();
    c.send_raw(&live_settings.to_string());
    let answers = c.read_until(Duration::from_secs(10), |m| {
        m.iter()
            .any(|x| matches!(x, EngineMessage::AccountSettings { .. }))
    });
    assert!(
        answers.iter().any(|m| matches!(m, EngineMessage::AccountSettings { command_id: Some(id), .. } if id == SETTINGS)),
        "{answers:?}"
    );
    c.send_raw(&expiring(&panic, ahead));
    let answers = c.read_until(Duration::from_secs(10), |m| {
        received_for(m, PANIC).is_some()
    });
    assert_eq!(
        received_for(&answers, PANIC).map(|r| r.1),
        Some(false),
        "{answers:?}"
    );
}

#[test]
fn a_cancel_that_is_late_still_acts() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (_engine, mut c, _) = resting_limit();
    c.send_raw(&expiring(&cancel_msg(ID2, ID1), 1));
    let msgs = c.read_until(Duration::from_secs(10), |m| {
        kinds(m).contains(&OrderEventKind::Canceled)
    });
    assert!(kinds(&msgs).contains(&OrderEventKind::Canceled), "{msgs:?}");
    assert!(error_codes(&msgs).is_empty(), "{msgs:?}");
}

#[test]
fn a_repeat_of_a_started_command_that_arrives_expired_is_a_duplicate() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (_engine, mut c, client_order_id) = resting_limit();
    let modify = modify_msg(ID2, ID1, Some("9"), None, None);
    c.send(&modify);
    c.read_until(Duration::from_secs(10), |m| {
        kinds(m).contains(&OrderEventKind::Updated)
    });
    let panic = clx_msg(CLX_ID1, &["SIM-002"]);
    c.send(&panic);
    c.read_until(Duration::from_secs(10), |m| {
        !clx_summaries(m, CLX_ID1).is_empty()
    });
    read_answers(&mut c, Duration::from_millis(500));

    let submit = typed(ID1, "buy", "10", "limit", Some("99.75"), None);
    for (msg, id, order) in [
        (&submit, ID1, client_order_id.as_str()),
        (&modify, ID2, client_order_id.as_str()),
        (&panic, CLX_ID1, ""),
    ] {
        c.send_raw(&expiring(msg, 1));
        let answers = read_answers(&mut c, Duration::from_secs(1));
        assert_eq!(
            answers,
            [EngineMessage::CommandReceived {
                command_id: id.into(),
                client_order_id: order.into(),
                duplicate: true,
            }]
        );
    }
}

/// Runs an engine that must end by itself; returns its exit status and standard error.
fn exit_and_stderr_of(socket: &Path, settings: &Path) -> (Option<i32>, String) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
        .arg("--socket")
        .arg(socket)
        .arg("--settings-file")
        .arg(settings)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stderr = child.stderr.take().unwrap();
    let code = exit_code_of(child);
    let mut text = String::new();
    std::io::Read::read_to_string(&mut stderr, &mut text).unwrap();
    (code, text)
}

#[test]
fn a_settings_file_in_use_exits_1_and_a_broken_one_exits_2() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let settings = dir.path().join("settings.json");
    let first = Engine::spawn_in(dir, &["--settings-file", settings.to_str().unwrap()]);
    let mut client = first.client();
    let second_socket = first.path("second.sock");

    let (code, stderr) = exit_and_stderr_of(&second_socket, &settings);
    assert_eq!(code, Some(1), "{stderr}");
    assert!(stderr.contains("in use by another engine"), "{stderr}");
    assert!(stderr.contains(&settings.display().to_string()), "{stderr}");
    assert!(!second_socket.exists());
    client.expect_hello_and_first_quote();

    let broken = first.path("broken.json");
    std::fs::write(&broken, "{").unwrap();
    let (code, stderr) = exit_and_stderr_of(&second_socket, &broken);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("parsing"), "{stderr}");
    assert!(!second_socket.exists());

    // Opening a Unix socket as a file fails with ENXIO, a real error that is not one of the permanent ones.
    let unopenable = first.path("unopenable.json");
    let _listener =
        std::os::unix::net::UnixListener::bind(first.path("unopenable.json.lock")).unwrap();
    let (code, stderr) = exit_and_stderr_of(&second_socket, &unopenable);
    assert_eq!(code, Some(1), "{stderr}");
    assert!(stderr.contains("locking: "), "{stderr}");
    assert!(
        stderr.contains(&unopenable.display().to_string()),
        "{stderr}"
    );
    assert!(!second_socket.exists());

    // A directory there needs a person.
    let blocked = first.path("blocked.json");
    std::fs::create_dir(first.path("blocked.json.lock")).unwrap();
    let (code, stderr) = exit_and_stderr_of(&second_socket, &blocked);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("locking: "), "{stderr}");
    assert!(!second_socket.exists());
}

#[test]
fn closing_stdin_after_the_startup_stops_the_engine_with_status_0() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let child = Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
        .arg("--socket")
        .arg(&socket)
        .arg("--exit-on-stdin-eof")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut engine = Engine { child, dir, socket };
    engine.client().expect_hello_and_first_quote();
    drop(engine.child.stdin.take());
    assert_eq!(engine.wait_exit(Duration::from_secs(20)), Some(0));
}

fn unix_now_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

fn send_signal(pid: u32, signal: rustix::process::Signal) {
    let pid = rustix::process::Pid::from_raw(pid as i32).expect("valid pid");
    rustix::process::kill_process(pid, signal).expect("send signal");
}

fn lock_is_free(settings_path: &Path) -> bool {
    let mut lock_name = settings_path.as_os_str().to_owned();
    lock_name.push(".lock");
    let lock_path = PathBuf::from(lock_name);
    let Ok(file) = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&lock_path)
    else {
        return true;
    };
    matches!(
        rustix::fs::flock(&file, rustix::fs::FlockOperation::NonBlockingLockExclusive),
        Ok(())
    )
}

/// Checks `/proc/locks` for a held `FLOCK` on `<settings_path>.lock` owned by `pid` without
/// acquiring the lock itself (avoiding racing with the engine's single non-blocking `flock`).
fn settings_lock_held_by(settings_path: &Path, pid: u32) -> bool {
    use std::os::unix::fs::MetadataExt;

    let mut lock_name = settings_path.as_os_str().to_owned();
    lock_name.push(".lock");
    let lock_path = PathBuf::from(lock_name);
    let Ok(meta) = std::fs::metadata(&lock_path) else {
        return false;
    };
    let dev = meta.dev();
    let expected_maj = rustix::fs::major(dev);
    let expected_min = rustix::fs::minor(dev);
    let expected_ino = meta.ino();
    let Ok(locks) = std::fs::read_to_string("/proc/locks") else {
        return false;
    };
    let pid_str = pid.to_string();
    locks.lines().any(|line| {
        let mut parts = line.split_whitespace();
        let Some(_ordinal) = parts.next() else {
            return false;
        };
        let Some(kind) = parts.next() else {
            return false;
        };
        let Some(_mode) = parts.next() else {
            return false;
        };
        let Some(_access) = parts.next() else {
            return false;
        };
        let Some(holder_pid) = parts.next() else {
            return false;
        };
        let Some(dev_ino) = parts.next() else {
            return false;
        };
        if kind != "FLOCK" || holder_pid != pid_str {
            return false;
        }
        let mut id_parts = dev_ino.split(':');
        let (Some(maj_s), Some(min_s), Some(ino_s), None) = (
            id_parts.next(),
            id_parts.next(),
            id_parts.next(),
            id_parts.next(),
        ) else {
            return false;
        };
        let Ok(maj) = u32::from_str_radix(maj_s, 16) else {
            return false;
        };
        let Ok(min) = u32::from_str_radix(min_s, 16) else {
            return false;
        };
        let Ok(ino) = ino_s.parse::<u64>() else {
            return false;
        };
        maj == expected_maj && min == expected_min && ino == expected_ino
    })
}

#[test]
fn outlives_v1_flag_without_exit_on_stdin_eof_is_usage_error() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let output = Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
        .arg("--socket")
        .arg(&socket)
        .arg("--outlive-parent")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("--exit-on-stdin-eof"), "{stderr}");
    assert!(!socket.exists());
}

#[test]
fn outlives_v1_stdin_eof_after_hello_keeps_engine_and_order_alive() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let settings = dir.path().join("settings.json");
    let script = dir.path().join("script.txt");
    let stderr_path = dir.path().join("engine.stderr");
    std::fs::write(&script, "100.00\n").unwrap();
    let script_arg = format!("SYN={}", script.to_str().unwrap());

    let cli = [
        "--socket",
        socket.to_str().unwrap(),
        "--settings-file",
        settings.to_str().unwrap(),
        "--script",
        script_arg.as_str(),
        "--interval-ms",
        "100",
        "--exit-on-stdin-eof",
        "--outlive-parent",
    ];
    let expected_args =
        tickbrew_engine::args::Args::parse(cli.iter().map(std::ffi::OsString::from)).unwrap();
    let expected_digest = tickbrew_engine::identity::config_digest(
        &expected_args,
        &tickbrew_proto::config::EngineConfig::dev(),
    )
    .unwrap();

    let stderr_file = std::fs::File::create(&stderr_path).unwrap();
    let before = unix_now_ns();
    let child = Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
        .args(cli)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::from(stderr_file))
        .spawn()
        .unwrap();
    let pid = child.id();
    let mut engine = Engine { child, dir, socket };

    let mut c1 = engine.client();
    let msgs = c1.read_until(Duration::from_secs(30), |m| {
        m.iter().any(|x| matches!(x, EngineMessage::Quote { .. }))
    });
    let after = unix_now_ns();
    let EngineMessage::Hello {
        run_id,
        outlives,
        started_at,
        config_digest,
        ..
    } = msgs.first().expect("hello")
    else {
        panic!("expected hello first: {msgs:?}");
    };
    let run_id = run_id.clone();
    assert_eq!(*outlives, Some(true), "hello must advertise outlives: true");
    let started_at = started_at.expect("hello must carry started_at");
    assert!(
        before <= started_at && started_at <= after,
        "started_at {started_at} not in [{before}, {after}]"
    );
    assert_eq!(config_digest.as_deref(), Some(expected_digest.as_str()));

    // Place a resting order far below the market so it stays working.
    c1.send(&submit(ID1, "SIM-001", "buy", "1", "90.00"));
    let accepted = c1.read_until(Duration::from_secs(30), |m| {
        kinds(m).contains(&OrderEventKind::Accepted)
    });
    assert!(
        kinds(&accepted).contains(&OrderEventKind::Accepted),
        "{accepted:?}"
    );

    // Close stdin and disconnect the first client: the engine must remain alive.
    drop(engine.child.stdin.take());
    drop(c1);
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        engine.child.try_wait().unwrap().is_none(),
        "engine with --outlive-parent must survive stdin EOF after hello"
    );

    // A new connection sees the same run_id and the working order in replay.
    let mut c2 = engine.client();
    let replay = c2.read_until(Duration::from_secs(30), |m| {
        m.iter().any(|x| matches!(x, EngineMessage::ReplayDone))
    });
    let EngineMessage::Hello {
        run_id: run_id_2,
        outlives: outlives_2,
        started_at: started_at_2,
        config_digest: digest_2,
        ..
    } = replay.first().expect("second hello")
    else {
        panic!("expected hello on second connection: {replay:?}");
    };
    assert_eq!(run_id_2, &run_id);
    assert_eq!(*outlives_2, Some(true));
    assert_eq!(*started_at_2, Some(started_at));
    assert_eq!(digest_2.as_deref(), Some(expected_digest.as_str()));
    assert!(
        replay.iter().any(|m| matches!(
            m,
            EngineMessage::OrderSnapshot {
                command_id,
                status: OrderStatus::Accepted,
                ..
            } if command_id == ID1
        )),
        "working order must still be replayed after stdin EOF: {replay:?}"
    );
    drop(c2);

    // Stop cleanly with SIGTERM and inspect the stderr log.
    send_signal(pid, rustix::process::Signal::TERM);
    assert_eq!(engine.wait_exit(Duration::from_secs(20)), Some(0));
    assert!(!engine.socket.exists());
    assert!(lock_is_free(&settings));

    let log = std::fs::read_to_string(&stderr_path).unwrap();
    assert!(
        log.lines()
            .any(|l| l.contains(&pid.to_string()) && l.contains(&run_id)),
        "startup log line must include pid {pid} and run_id {run_id}: {log}"
    );
    assert_eq!(
        log.lines()
            .filter(|l| l.to_ascii_lowercase().contains("standard input"))
            .count(),
        1,
        "stdin EOF after bind must be logged once: {log}"
    );
    assert!(
        !log.contains(&expected_digest),
        "config_digest must never be logged: {log}"
    );

    // Without --outlive-parent: `outlives` is absent and stdin EOF still stops the engine with 0.
    let dir2 = tempfile::tempdir().unwrap();
    let socket2 = dir2.path().join("engine.sock");
    let cli2 = ["--socket", socket2.to_str().unwrap(), "--exit-on-stdin-eof"];
    let args2 =
        tickbrew_engine::args::Args::parse(cli2.iter().map(std::ffi::OsString::from)).unwrap();
    let digest2 = tickbrew_engine::identity::config_digest(
        &args2,
        &tickbrew_proto::config::EngineConfig::dev(),
    )
    .unwrap();
    let before2 = unix_now_ns();
    let child2 = Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
        .args(cli2)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut engine2 = Engine {
        child: child2,
        dir: dir2,
        socket: socket2,
    };
    let mut c3 = engine2.client();
    let msgs2 = c3.read_until(Duration::from_secs(30), |m| {
        m.iter().any(|x| matches!(x, EngineMessage::Quote { .. }))
    });
    let after2 = unix_now_ns();
    let EngineMessage::Hello {
        outlives: outlives_plain,
        started_at: started_at_plain,
        config_digest: digest_plain,
        ..
    } = msgs2.first().expect("plain hello")
    else {
        panic!("{msgs2:?}");
    };
    assert_eq!(
        *outlives_plain, None,
        "without --outlive-parent, outlives is absent"
    );
    let started_at_plain = started_at_plain.expect("plain engine sends started_at");
    assert!(before2 <= started_at_plain && started_at_plain <= after2);
    assert_eq!(digest_plain.as_deref(), Some(digest2.as_str()));
    drop(c3);
    drop(engine2.child.stdin.take());
    assert_eq!(engine2.wait_exit(Duration::from_secs(20)), Some(0));
    assert!(!engine2.socket.exists());
}

fn mkfifo(path: &Path) {
    rustix::fs::mknodat(
        rustix::fs::CWD,
        path,
        rustix::fs::FileType::Fifo,
        rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
        0,
    )
    .expect("create fifo");
}

#[test]
fn outlives_v1_stdin_eof_during_startup_exits_0_with_no_socket() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // Both cases pass `--script SYN=<fifo>` with nobody writing to the FIFO, so `setup` blocks
    // reading the script after taking the settings lock instead of racing with node startup.

    // 1. Stdin already closed at spawn.
    {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("engine.sock");
        let settings = dir.path().join("settings.json");
        let fifo = dir.path().join("script.fifo");
        mkfifo(&fifo);
        let script_arg = format!("SYN={}", fifo.to_str().unwrap());
        let child = Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
            .arg("--socket")
            .arg(&socket)
            .arg("--settings-file")
            .arg(&settings)
            .arg("--script")
            .arg(&script_arg)
            .arg("--exit-on-stdin-eof")
            .arg("--outlive-parent")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let mut engine = Engine { child, dir, socket };
        assert_eq!(engine.wait_exit(Duration::from_secs(5)), Some(0));
        assert!(
            !engine.socket.exists(),
            "no socket file must be left behind"
        );
        assert!(lock_is_free(&settings));
    }

    // 2. Stdin closed while `setup` is blocked reading the script FIFO (settings lock already held).
    {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("engine.sock");
        let settings = dir.path().join("settings.json");
        let fifo = dir.path().join("script.fifo");
        mkfifo(&fifo);
        let script_arg = format!("SYN={}", fifo.to_str().unwrap());
        let child = Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
            .arg("--socket")
            .arg(&socket)
            .arg("--settings-file")
            .arg(&settings)
            .arg("--script")
            .arg(&script_arg)
            .arg("--exit-on-stdin-eof")
            .arg("--outlive-parent")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let pid = child.id();
        let mut engine = Engine { child, dir, socket };
        let deadline = Instant::now() + Duration::from_secs(15);
        while !settings_lock_held_by(&settings, pid) {
            assert!(
                Instant::now() < deadline,
                "engine never acquired settings lock"
            );
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(!engine.socket.exists());
        drop(engine.child.stdin.take());
        assert_eq!(engine.wait_exit(Duration::from_secs(5)), Some(0));
        assert!(
            !engine.socket.exists(),
            "no socket file must be left behind"
        );
        assert!(lock_is_free(&settings));
    }
}

#[test]
fn outlives_v1_sigterm_and_sigint_orderly_stop_with_nonreading_client_and_alone() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    for signal in [rustix::process::Signal::TERM, rustix::process::Signal::INT] {
        for keep_nonreading_client in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let socket = dir.path().join("engine.sock");
            let settings = dir.path().join("settings.json");
            let cmd_log = dir.path().join("commands.jsonl");
            let script = dir.path().join("script.txt");
            std::fs::write(&script, "100.00\n").unwrap();
            let script_arg = format!("SYN={}", script.to_str().unwrap());

            let child = Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
                .arg("--socket")
                .arg(&socket)
                .arg("--settings-file")
                .arg(&settings)
                .arg("--command-log")
                .arg(&cmd_log)
                .arg("--script")
                .arg(&script_arg)
                .arg("--interval-ms")
                .arg("25")
                .arg("--exit-on-stdin-eof")
                .arg("--outlive-parent")
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            let pid = child.id();
            let mut engine = Engine { child, dir, socket };

            let mut client = engine.client();
            client.expect_hello_and_first_quote();
            client.send(&submit(ID1, "SIM-001", "buy", "1", "90.00"));
            let accepted = client.read_until(Duration::from_secs(30), |m| {
                kinds(m).contains(&OrderEventKind::Accepted)
            });
            assert!(kinds(&accepted).contains(&OrderEventKind::Accepted));

            // Either keep the client connected without reading, or disconnect before signaling.
            let _held_client = if keep_nonreading_client {
                Some(client)
            } else {
                drop(client);
                None
            };

            send_signal(pid, signal);
            // A second signal during shutdown must change nothing.
            std::thread::sleep(Duration::from_millis(20));
            let _ = rustix::process::kill_process(
                rustix::process::Pid::from_raw(pid as i32).unwrap(),
                signal,
            );

            assert_eq!(
                engine.wait_exit(Duration::from_secs(20)),
                Some(0),
                "signal={signal:?} nonreading={keep_nonreading_client}"
            );
            assert!(
                !engine.socket.exists(),
                "socket must be removed: signal={signal:?} nonreading={keep_nonreading_client}"
            );
            assert!(
                lock_is_free(&settings),
                "settings lock must be free after exit: signal={signal:?}"
            );

            // The command log records only client commands received over the socket, so this proves
            // only that no client `cancel_order` or `close_position` command was logged. It does
            // not prove that internal shutdown (`stop_node`) left the working order uncanceled in
            // NautilusTrader; proving that with the real engine requires restarting a second engine
            // over the same `cache_database`, which is tested in `tests/cache_database.rs`.
            let logged = std::fs::read_to_string(&cmd_log).unwrap();
            let lines: Vec<&str> = logged.lines().collect();
            assert_eq!(lines.len(), 1, "only submit_order may be logged: {logged}");
            assert!(lines[0].contains("submit_order"), "{logged}");
            assert!(!logged.contains("cancel_order"), "{logged}");
            assert!(!logged.contains("close_position"), "{logged}");
        }
    }
}

#[test]
fn outlives_v1_sigterm_and_sigint_during_startup_and_replaced_socket() {
    use std::os::unix::fs::MetadataExt;
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());

    // 1. SIGTERM and SIGINT while `setup` is blocked reading `--script SYN=<fifo>` (settings lock
    // already held, no writer on the FIFO, so the engine cannot reach node startup).
    for signal in [rustix::process::Signal::TERM, rustix::process::Signal::INT] {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("engine.sock");
        let settings = dir.path().join("settings.json");
        let fifo = dir.path().join("script.fifo");
        mkfifo(&fifo);
        let script_arg = format!("SYN={}", fifo.to_str().unwrap());
        let child = Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
            .arg("--socket")
            .arg(&socket)
            .arg("--settings-file")
            .arg(&settings)
            .arg("--script")
            .arg(&script_arg)
            .arg("--exit-on-stdin-eof")
            .arg("--outlive-parent")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let pid = child.id();
        let mut engine = Engine { child, dir, socket };

        let deadline = Instant::now() + Duration::from_secs(15);
        while !settings_lock_held_by(&settings, pid) {
            assert!(
                Instant::now() < deadline,
                "engine never acquired settings lock ({signal:?})"
            );
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(
            !engine.socket.exists(),
            "socket should not exist while blocked in setup ({signal:?})"
        );
        send_signal(pid, signal);
        assert_eq!(
            engine.wait_exit(Duration::from_secs(5)),
            Some(0),
            "signal={signal:?}"
        );
        assert!(!engine.socket.exists(), "signal={signal:?}");
        assert!(lock_is_free(&settings), "signal={signal:?}");
    }

    // 2. A socket file replaced by another before the stop is not removed.
    {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("engine.sock");
        let settings = dir.path().join("settings.json");
        let child = Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
            .arg("--socket")
            .arg(&socket)
            .arg("--settings-file")
            .arg(&settings)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let pid = child.id();
        let mut engine = Engine { child, dir, socket };
        engine.client().expect_hello_and_first_quote();

        // Replace the socket path with another socket (different inode).
        std::fs::remove_file(&engine.socket).unwrap();
        let replacement = std::os::unix::net::UnixListener::bind(&engine.socket).unwrap();
        let replacement_meta = std::fs::symlink_metadata(&engine.socket).unwrap();
        let expected_id = (replacement_meta.dev(), replacement_meta.ino());

        send_signal(pid, rustix::process::Signal::TERM);
        assert_eq!(engine.wait_exit(Duration::from_secs(20)), Some(0));

        let after_meta =
            std::fs::symlink_metadata(&engine.socket).expect("replaced socket must not be removed");
        assert_eq!((after_meta.dev(), after_meta.ino()), expected_id);
        drop(replacement);
    }
}

#[test]
fn outlives_v1_stop_during_node_startup_exits_0_with_no_socket() {
    use std::net::TcpListener;
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());

    #[derive(Clone, Copy, Debug)]
    enum Trigger {
        StdinEof,
        Sigterm,
        Sigint,
    }

    // Point `cache_database` at a local TCP listener that accepts and stays silent: `setup` does
    // not touch Redis, so once `accept` returns a socket the engine is guaranteed to be inside
    // node startup before `ready` and before socket bind.
    for trigger in [Trigger::StdinEof, Trigger::Sigterm, Trigger::Sigint] {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("engine.sock");
        let settings = dir.path().join("settings.json");
        let config_path = dir.path().join("config.json");
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        listener.set_nonblocking(true).unwrap();

        let mut cfg = tickbrew_proto::config::EngineConfig::dev();
        cfg.cache_database = Some(tickbrew_proto::config::CacheDatabaseConfig {
            kind: "redis".into(),
            host: "127.0.0.1".into(),
            port,
        });
        std::fs::write(&config_path, serde_json::to_string(&cfg).unwrap()).unwrap();

        let child = Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
            .arg("--socket")
            .arg(&socket)
            .arg("--config")
            .arg(&config_path)
            .arg("--settings-file")
            .arg(&settings)
            .arg("--exit-on-stdin-eof")
            .arg("--outlive-parent")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let pid = child.id();
        let mut engine = Engine { child, dir, socket };

        let deadline = Instant::now() + Duration::from_secs(15);
        let _silent_peer = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(
                        Instant::now() < deadline,
                        "node never connected to silent cache_database listener ({trigger:?})"
                    );
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(e) => panic!("accept failed: {e}"),
            }
        };
        assert!(!lock_is_free(&settings), "settings lock must be held");
        assert!(
            !engine.socket.exists(),
            "socket must not exist during node startup ({trigger:?})"
        );

        match trigger {
            Trigger::StdinEof => drop(engine.child.stdin.take()),
            Trigger::Sigterm => send_signal(pid, rustix::process::Signal::TERM),
            Trigger::Sigint => send_signal(pid, rustix::process::Signal::INT),
        }

        assert_eq!(
            engine.wait_exit(Duration::from_secs(5)),
            Some(0),
            "trigger={trigger:?}"
        );
        assert!(!engine.socket.exists(), "trigger={trigger:?}");
        assert!(lock_is_free(&settings), "trigger={trigger:?}");
    }
}

#[test]
fn outlives_v1_settings_lock_stays_held_after_run_returns() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let settings = dir.path().join("settings.json");
    let script = dir.path().join("script.txt");
    std::fs::write(&script, "100.00\n").unwrap();

    let args = tickbrew_engine::args::Args::parse(
        [
            "--socket",
            socket.to_str().unwrap(),
            "--settings-file",
            settings.to_str().unwrap(),
            "--script",
            &format!("SYN={}", script.to_str().unwrap()),
            "--interval-ms",
            "100",
        ]
        .into_iter()
        .map(std::ffi::OsString::from),
    )
    .unwrap();

    // Connect once the socket is bound, then send SIGTERM to this process so `run` executes a full
    // orderly stop (stops the node, removes the socket) and returns `(Ok(0), Some(lock))`.
    let probe_socket = socket.clone();
    let self_pid = std::process::id();
    let trigger = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(20);
        let stream = loop {
            if let Ok(s) = UnixStream::connect(&probe_socket) {
                break s;
            }
            assert!(
                Instant::now() < deadline,
                "in-process engine never bound socket"
            );
            std::thread::sleep(Duration::from_millis(10));
        };
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        reader.read_line(&mut line).expect("read hello");
        assert!(line.contains(r#""type":"hello""#), "{line}");
        drop(reader);
        send_signal(self_pid, rustix::process::Signal::TERM);
    });

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (result, lock) = rt.block_on(tickbrew_engine::run(args));
    trigger.join().unwrap();

    assert_eq!(result.unwrap(), 0);
    assert!(lock.is_some(), "run must return the held SettingsLock");
    assert!(!socket.exists(), "run removes the socket before returning");
    // `flock` is per open file description, so a fresh open fails with EWOULDBLOCK while `lock`
    // is alive. The binaries keep this guard across `std::process::exit`, so the OS releases it
    // only when the process exits (the window between `run` returning and `exit` cannot be
    // observed from outside the binary).
    assert!(
        !lock_is_free(&settings),
        "settings lock must remain held after run returns"
    );
    drop(lock);
    assert!(
        lock_is_free(&settings),
        "settings lock must be released once the returned guard is dropped"
    );
}

#[test]
fn outlives_v1_sigterm_during_setup_preserves_invalid_config_exit_2() {
    use std::io::Read;
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let fifo = dir.path().join("config.fifo");
    mkfifo(&fifo);

    let child = Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
        .arg("--socket")
        .arg(&socket)
        .arg("--config")
        .arg(&fifo)
        .arg("--exit-on-stdin-eof")
        .arg("--outlive-parent")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let pid = child.id();
    let mut engine = Engine { child, dir, socket };

    // Wait until `setup` has opened the config FIFO for reading (`O_WRONLY | O_NONBLOCK` returns
    // `ENXIO` until a reader is present), which guarantees signal handlers are already installed
    // and `setup` is blocked reading `--config`.
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut writer: std::fs::File = loop {
        match rustix::fs::open(
            &fifo,
            rustix::fs::OFlags::WRONLY | rustix::fs::OFlags::NONBLOCK,
            rustix::fs::Mode::empty(),
        ) {
            Ok(fd) => break std::fs::File::from(fd),
            Err(rustix::io::Errno::NXIO) => {
                assert!(
                    Instant::now() < deadline,
                    "engine never opened config FIFO during setup"
                );
                assert!(
                    engine.child.try_wait().unwrap().is_none(),
                    "engine exited before opening config FIFO"
                );
                std::thread::sleep(Duration::from_millis(2));
            }
            Err(e) => panic!("open config FIFO for write: {e}"),
        }
    };

    // Send SIGTERM (and a second SIGTERM right after) while `setup` is blocked reading the FIFO.
    send_signal(pid, rustix::process::Signal::TERM);
    std::thread::sleep(Duration::from_millis(50));
    let _ = rustix::process::kill_process(
        rustix::process::Pid::from_raw(pid as i32).unwrap(),
        rustix::process::Signal::TERM,
    );
    std::thread::sleep(Duration::from_millis(50));

    // Feed invalid JSON just after the signal, well within the 1 s setup stop grace window.
    let _ = writer.write_all(b"{invalid json\n");
    drop(writer);

    assert_eq!(engine.wait_exit(Duration::from_secs(5)), Some(2));
    assert!(!engine.socket.exists());

    let mut stderr = String::new();
    engine
        .child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(
        stderr.contains("parsing"),
        "expected config parse diagnostic on stderr: {stderr}"
    );
}
