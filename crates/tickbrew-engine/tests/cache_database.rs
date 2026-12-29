//! `cache_database` (`docs/protocol-v1.md` § Cache database): configuration refusal, an unreachable database,
//! and (against a real Valkey, `TICKBREW_TEST_VALKEY=host:port`) orders surviving an engine restart.

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpStream,
    os::unix::net::UnixStream,
    path::Path,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

use tickbrew_proto::{
    CommandState, Custody, EngineMessage, GatewayMessage, OrderEventKind, OrderStatus,
    StopInMarket, decode_engine, encode_gateway,
};

const ACCOUNTS: &str = r#""accounts":[{"id":"SIM-001","currency":"USD","starting_balance":"1000000"}],
 "instruments":[{"symbol":"SYN","tick_size":"0.25","size_increment":"1","quote_currency":"USD","start_price":"100.00","top_size":"10"}]"#;

fn config(cache: &str) -> String {
    format!(r#"{{{ACCOUNTS},"cache_database":{cache}}}"#)
}

/// Kills and reaps the engine when dropped, so a failed assertion leaves no process behind.
struct Engine(Child);

impl Drop for Engine {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn spawn(dir: &Path, config: &str) -> Child {
    spawn_extra(dir, config, &[])
}

fn spawn_extra(dir: &Path, config: &str, extra: &[&str]) -> Child {
    spawn_extra_env(dir, config, extra, &[])
}

fn spawn_extra_env(dir: &Path, config: &str, extra: &[&str], env: &[(&str, &str)]) -> Child {
    let cfg = dir.join("engine.json");
    std::fs::write(&cfg, config).unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"));
    cmd.arg("--socket")
        .arg(dir.join("engine.sock"))
        .arg("--config")
        .arg(&cfg)
        .args(["--interval-ms", "50"])
        .args(extra)
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd.spawn().expect("spawn engine")
}

fn wait_exit(child: &mut Child, timeout: Duration) -> Option<i32> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait().unwrap() {
            return status.code();
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    None
}

fn stderr_of(child: &mut Child) -> String {
    let mut text = String::new();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut text)
        .unwrap();
    text
}

#[test]
fn a_non_loopback_cache_host_exits_2_before_opening_the_socket() {
    let dir = tempfile::tempdir().unwrap();
    let mut child = spawn(dir.path(), &config(r#"{"type":"redis","host":"10.1.2.3"}"#));
    assert_eq!(wait_exit(&mut child, Duration::from_secs(20)), Some(2));
    let stderr = stderr_of(&mut child);
    assert!(stderr.contains("10.1.2.3"), "{stderr}");
    assert!(
        stderr.contains("only a loopback cache database is supported in this slice"),
        "{stderr}"
    );
    assert!(!dir.path().join("engine.sock").exists());
}

#[test]
fn an_unreachable_cache_database_stops_the_engine_naming_host_and_port() {
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let dir = tempfile::tempdir().unwrap();
    let mut child = spawn(
        dir.path(),
        &config(&format!(r#"{{"type":"redis","port":{port}}}"#)),
    );
    let code = wait_exit(&mut child, Duration::from_secs(60));
    if code.is_none() {
        let _ = child.kill();
        let _ = child.wait();
    }
    let code = code.expect("the engine must give up within a bounded time");
    let stderr = stderr_of(&mut child);
    assert!(code != 0, "exit {code}: {stderr}");
    assert!(stderr.contains(&format!("127.0.0.1:{port}")), "{stderr}");
}

// ---- restart persistence against a real Valkey ---------------------------------------------------------

/// One RESP command; returns the reply as text (arrays are flattened, one element per line). A Redis error or
/// an empty reply fails with the server's message.
fn resp(addr: &str, args: &[&str]) -> Vec<String> {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut cmd = format!("*{}\r\n", args.len());
    for a in args {
        cmd.push_str(&format!("${}\r\n{a}\r\n", a.len()));
    }
    s.write_all(cmd.as_bytes()).unwrap();
    let mut r = BufReader::new(s);
    let mut out = Vec::new();
    let mut line = String::new();
    r.read_line(&mut line).unwrap();
    let head = line.trim_end().to_owned();
    assert!(!head.is_empty(), "{addr}: empty reply to {args:?}");
    assert!(!head.starts_with('-'), "{addr}: {head} (to {args:?})");
    if let Some(count) = head.strip_prefix('*') {
        for _ in 0..count.parse::<usize>().unwrap() {
            line.clear();
            r.read_line(&mut line).unwrap();
            let len: usize = line.trim_end()[1..].parse().unwrap();
            let mut buf = vec![0u8; len + 2];
            r.read_exact(&mut buf).unwrap();
            out.push(String::from_utf8_lossy(&buf[..len]).into_owned());
        }
    } else {
        out.push(head);
    }
    out
}

/// Deletes the engine's keys when dropped; declared before the engines so they are killed first.
struct Keys<'a>(&'a str);

const PATTERN: &str = "trader-TICKBREW-001*";

impl Drop for Keys<'_> {
    fn drop(&mut self) {
        for key in resp(self.0, &["KEYS", PATTERN]) {
            resp(self.0, &["DEL", &key]);
        }
    }
}

type EngineReader = BufReader<std::io::Chain<std::io::Cursor<Vec<u8>>, BufReader<UnixStream>>>;

fn connect(dir: &Path) -> (UnixStream, EngineReader) {
    let socket = dir.join("engine.sock");
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        assert!(
            Instant::now() < deadline,
            "engine did not accept a connection before the deadline"
        );
        match UnixStream::connect(&socket) {
            Ok(s) => {
                s.set_read_timeout(Some(deadline.saturating_duration_since(Instant::now())))
                    .unwrap();
                let mut reader = BufReader::new(s.try_clone().unwrap());
                let mut first = String::new();
                assert_ne!(
                    reader.read_line(&mut first).unwrap(),
                    0,
                    "engine closed before greeting"
                );
                let message: serde_json::Value = serde_json::from_str(&first).unwrap();
                if message["type"] == "error" && message["code"] == "busy" {
                    std::thread::yield_now();
                    continue;
                }
                assert_eq!(
                    message["type"], "hello",
                    "unexpected engine greeting: {message}"
                );
                s.set_read_timeout(Some(Duration::from_millis(200)))
                    .unwrap();
                return (
                    s,
                    BufReader::new(std::io::Cursor::new(first.into_bytes()).chain(reader)),
                );
            }
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
                ) =>
            {
                std::thread::yield_now();
            }
            Err(error) => panic!("engine connection failed: {error}"),
        }
    }
}

#[test]
fn reconnect_retries_busy_until_the_engine_accepts_it() {
    let dir = tempfile::tempdir().unwrap();
    let listener = std::os::unix::net::UnixListener::bind(dir.path().join("engine.sock")).unwrap();
    let server = std::thread::spawn(move || {
        for message in [
            r#"{"v":1,"type":"error","code":"busy","message":"already connected"}"#,
            r#"{"v":1,"type":"error","code":"busy","message":"already connected"}"#,
            r#"{"v":1,"type":"hello","accounts":[],"instruments":[]}"#,
        ] {
            let (mut stream, _) = listener.accept().unwrap();
            writeln!(stream, "{message}").unwrap();
        }
    });
    let (_writer, mut reader) = connect(dir.path());
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&line).unwrap()["type"],
        "hello"
    );
    server.join().unwrap();
}

#[test]
fn reconnect_does_not_hide_other_engine_errors() {
    let dir = tempfile::tempdir().unwrap();
    let listener = std::os::unix::net::UnixListener::bind(dir.path().join("engine.sock")).unwrap();
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let greeting = r#"{"v":1,"type":"error","code":"invalid_value","message":"bad greeting"}"#;
        writeln!(stream, "{greeting}").unwrap();
    });
    assert!(std::panic::catch_unwind(|| connect(dir.path())).is_err());
    server.join().unwrap();
}

fn read_until(
    r: &mut EngineReader,
    timeout: Duration,
    mut done: impl FnMut(&[EngineMessage]) -> bool,
) -> Vec<EngineMessage> {
    let deadline = Instant::now() + timeout;
    let mut all = Vec::new();
    let mut line = String::new();
    while Instant::now() < deadline && !done(&all) {
        match r.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) if line.ends_with('\n') => {
                all.push(decode_engine(&line).unwrap());
                line.clear();
            }
            _ => {}
        }
    }
    all
}

fn submit(command_id: &str) -> GatewayMessage {
    GatewayMessage::SubmitOrder {
        expires_at: None,
        command_id: command_id.into(),
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        side: "buy".into(),
        order_type: "limit".into(),
        quantity: "1".into(),
        price: Some("50.00".into()),
        trigger_price: None,
        stop_in_market: StopInMarket::Reject,
        custody: Custody::Venue,
    }
}

/// Submits a resting limit order and returns its client order id once it is accepted.
fn place_resting_order(
    dir: &Path,
    command_id: &str,
) -> (String, (u64, u64), UnixStream, EngineReader) {
    let (mut w, mut r) = connect(dir);
    read_until(&mut r, Duration::from_secs(30), |m| {
        m.iter().any(|x| matches!(x, EngineMessage::Quote { .. }))
    });
    w.write_all(format!("{}\n", encode_gateway(&submit(command_id)).unwrap()).as_bytes())
        .unwrap();
    let msgs = read_until(&mut r, Duration::from_secs(30), |m| {
        m.iter().any(|x| {
            matches!(x, EngineMessage::OrderEvent { event, .. } if *event == OrderEventKind::Accepted)
        })
    });
    assert!(
        msgs.iter().any(|m| matches!(m, EngineMessage::OrderEvent { event, .. } if *event == OrderEventKind::Accepted)),
        "the order was never accepted: {msgs:?}"
    );
    let id = msgs
        .iter()
        .find_map(|m| match m {
            EngineMessage::CommandReceived {
                client_order_id, ..
            } => Some(client_order_id.clone()),
            _ => None,
        })
        .expect("command_received");
    let times = msgs
        .iter()
        .find_map(|m| match m {
            EngineMessage::OrderEvent {
                event: OrderEventKind::Accepted,
                ts_event,
                ts_init,
                ..
            } => Some((*ts_event, *ts_init)),
            _ => None,
        })
        .unwrap();
    (id, times, w, r)
}

/// An open (venue) limit order, not an engine-held one (those are T5 / S10), is in the cache database after a
/// clean stop, and a restarted engine loads it: a new order gets a fresh id and is accepted.
#[test]
#[ignore = "requires an empty Valkey server; set TICKBREW_TEST_VALKEY=host:port and run with --ignored"]
fn a_resting_order_survives_a_restart_in_the_cache_database() {
    let addr = std::env::var("TICKBREW_TEST_VALKEY")
        .expect("set TICKBREW_TEST_VALKEY=host:port to run against a Valkey server");
    let (host, port) = addr.rsplit_once(':').expect("host:port");
    let host = host.trim_start_matches('[').trim_end_matches(']');
    // The engine's trader id is fixed (`TICKBREW-001`), so the test needs a database without its keys.
    assert!(
        resp(&addr, &["KEYS", PATTERN]).is_empty(),
        "{addr} already holds {PATTERN} keys; use an empty database"
    );
    let _keys = Keys(&addr);
    let text = config(&format!(
        r#"{{"type":"redis","host":"{host}","port":{port}}}"#
    ));
    let dir = tempfile::tempdir().unwrap();

    let (first, times) = {
        let mut engine = Engine(spawn(dir.path(), &text));
        let (id, times, _w, _r) =
            place_resting_order(dir.path(), "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b01");
        // A clean stop (SIGINT, as ctrl-c) lets the node save state and the cache adapter flush its writes.
        Command::new("kill")
            .args(["-INT", &engine.0.id().to_string()])
            .status()
            .unwrap();
        assert_eq!(wait_exit(&mut engine.0, Duration::from_secs(30)), Some(0));
        (id, times)
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let keys = loop {
        let keys = resp(&addr, &["KEYS", PATTERN]);
        if (keys.iter().any(|k| k.contains(&first))) || Instant::now() >= deadline {
            break keys;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    assert!(
        keys.iter().any(|k| k.contains(&first)),
        "no key names {first} after the stop: {keys:?}"
    );

    // The same configuration again: the saved state is loaded, not flushed.
    let _engine = Engine(spawn(dir.path(), &text));
    let (mut w, mut r) = connect(dir.path());
    let original = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b01";
    let snapshots = read_until(&mut r, Duration::from_secs(5), |m| {
        m.iter()
            .any(|x| matches!(x, EngineMessage::OrderSnapshot { .. }))
    });
    assert!(matches!(
        snapshots.first(),
        Some(EngineMessage::Hello { .. })
    ));
    assert!(snapshots.iter().any(|x| matches!(x, EngineMessage::OrderSnapshot { command_id, client_order_id, quantity, price, ts_event, ts_init, .. } if (*ts_event, *ts_init) == times && command_id == original && client_order_id == &first && quantity == "1" && price.as_deref() == Some("50.00"))), "missing original snapshot: {snapshots:?}");
    assert!(
        !snapshots
            .iter()
            .any(|m| matches!(m, EngineMessage::OrderEvent { .. })),
        "history was replayed: {snapshots:?}"
    );
    w.write_all(
        format!(
            "{}\n",
            encode_gateway(&submit(&original.to_ascii_uppercase())).unwrap()
        )
        .as_bytes(),
    )
    .unwrap();
    let repeated = read_until(&mut r, Duration::from_secs(5), |m| {
        m.iter().any(|x| {
            matches!(
                x,
                EngineMessage::CommandReceived {
                    duplicate: true,
                    ..
                }
            )
        })
    });
    assert!(repeated.iter().any(|x| matches!(x, EngineMessage::CommandReceived { duplicate: true, client_order_id, .. } if client_order_id == &first)), "restored command id was not reserved: {repeated:?}");
    let modify = GatewayMessage::ModifyOrder {
        expires_at: None,
        command_id: "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b04".into(),
        account: "SIM-001".into(),
        order_command_id: original.into(),
        quantity: Some("2".into()),
        price: Some("50.25".into()),
        trigger_price: None,
        stop_in_market: StopInMarket::Reject,
    };
    w.write_all(format!("{}\n", encode_gateway(&modify).unwrap()).as_bytes())
        .unwrap();
    let modified = read_until(&mut r, Duration::from_secs(5), |m| {
        m.iter().any(|x| {
            matches!(
                x,
                EngineMessage::OrderEvent {
                    event: OrderEventKind::Updated,
                    ..
                }
            )
        })
    });
    assert!(modified.iter().any(|x| matches!(x, EngineMessage::OrderEvent { event: OrderEventKind::Updated, command_id, cause_command_id, quantity, price, .. } if command_id == original && cause_command_id.as_deref() == Some("0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b04") && quantity.as_deref() == Some("2") && price.as_deref() == Some("50.25"))), "{modified:?}");
    let cancel = GatewayMessage::CancelOrder {
        command_id: "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b03".into(),
        account: "SIM-001".into(),
        order_command_id: original.to_ascii_uppercase(),
    };
    w.write_all(format!("{}\n", encode_gateway(&cancel).unwrap()).as_bytes())
        .unwrap();
    let canceled = read_until(&mut r, Duration::from_secs(5), |m| {
        m.iter().any(|x| {
            matches!(
                x,
                EngineMessage::OrderEvent {
                    event: OrderEventKind::Canceled,
                    ..
                }
            )
        })
    });
    assert!(
        matches!(
            canceled
                .iter()
                .find(|m| !matches!(m, EngineMessage::Quote { .. })),
            Some(EngineMessage::CommandReceived {
                duplicate: false,
                ..
            })
        ),
        "{canceled:?}"
    );
    assert!(canceled.iter().any(|x| matches!(x, EngineMessage::OrderEvent { event: OrderEventKind::Canceled, command_id, client_order_id, cause_command_id, .. } if cause_command_id.as_deref() == Some("0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b03") && command_id == original && client_order_id == &first)), "{canceled:?}");
    drop((w, r));
    let (second, _, _w, _r) =
        place_resting_order(dir.path(), "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b02");
    let sequence = |id: &str| id.split('-').nth(2).unwrap().parse::<u64>().unwrap();
    assert_eq!(
        sequence(&second),
        sequence(&first) + 1,
        "the shared sequence continues after restoration"
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    let after = loop {
        let after = resp(&addr, &["KEYS", PATTERN]);
        if (after.iter().any(|k| k.contains(&first)) && after.iter().any(|k| k.contains(&second)))
            || Instant::now() >= deadline
        {
            break after;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    assert!(
        after.iter().any(|k| k.contains(&first)) && after.iter().any(|k| k.contains(&second)),
        "the restart lost {first} or did not save {second}: {after:?}"
    );
}

#[test]
#[ignore = "requires an empty Valkey server; set TICKBREW_TEST_VALKEY=host:port and run with --ignored"]
fn a_netting_stop_closes_after_restart_and_raw_settings_refuse_its_cache() {
    let addr = std::env::var("TICKBREW_TEST_VALKEY").expect("set TICKBREW_TEST_VALKEY=host:port");
    let (host, port) = addr.rsplit_once(':').expect("host:port");
    assert!(host == "127.0.0.1" || host == "localhost" || host == "[::1]");
    assert!(
        resp(&addr, &["KEYS", PATTERN]).is_empty(),
        "use an empty database"
    );
    let _keys = Keys(&addr);
    let dir = tempfile::tempdir().unwrap();
    let text = config(&format!(
        r#"{{"type":"redis","host":"{}","port":{port}}}"#,
        host.trim_matches(['[', ']'])
    ))
    .replace(
        r#""starting_balance":"1000000""#,
        r#""starting_balance":"1000000","oms":"hedging""#,
    );
    let settings = dir.path().join("settings.json");
    let script = dir.path().join("quotes.txt");
    std::fs::write(
        &settings,
        r#"{"v":1,"accounts":{"SIM-001":{"position_mode":"netting","authority":"full"}}}"#,
    )
    .unwrap();
    std::fs::write(&script, "100.00\n".repeat(10000)).unwrap();
    let script_arg = format!("SYN={}", script.display());
    let extra = [
        "--settings-file",
        settings.to_str().unwrap(),
        "--script",
        &script_arg,
    ];
    let stop_id = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b12";
    let held = {
        let mut engine = Engine(spawn_extra(dir.path(), &text, &extra));
        let (mut w, mut r) = connect(dir.path());
        let entry = GatewayMessage::SubmitOrder {
            expires_at: None,
            command_id: "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b11".into(),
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
        w.write_all(format!("{}\n", encode_gateway(&entry).unwrap()).as_bytes())
            .unwrap();
        let opened = read_until(&mut r, Duration::from_secs(30), |m| {
            m.iter()
                .any(|m| matches!(m, EngineMessage::PositionEvent { .. }))
        });
        assert!(
            opened
                .iter()
                .any(|m| matches!(m, EngineMessage::PositionEvent { .. })),
            "{opened:?}"
        );
        let stop = GatewayMessage::SubmitOrder {
            expires_at: None,
            command_id: stop_id.into(),
            account: "SIM-001".into(),
            symbol: "SYN".into(),
            side: "sell".into(),
            order_type: "stop".into(),
            quantity: "1".into(),
            price: None,
            trigger_price: Some("99.00".into()),
            stop_in_market: StopInMarket::Reject,
            custody: Custody::Venue,
        };
        w.write_all(format!("{}\n", encode_gateway(&stop).unwrap()).as_bytes())
            .unwrap();
        let held = read_until(&mut r, Duration::from_secs(30), |m| {
            m.iter().any(|m| {
                matches!(
                    m,
                    EngineMessage::OrderEvent {
                        event: OrderEventKind::Emulated,
                        ..
                    }
                )
            })
        });
        assert!(held.iter().any(|m| matches!(m, EngineMessage::OrderEvent {event: OrderEventKind::Emulated, command_id,..} if command_id == stop_id)), "{held:?}");
        Command::new("kill")
            .args(["-INT", &engine.0.id().to_string()])
            .status()
            .unwrap();
        assert_eq!(wait_exit(&mut engine.0, Duration::from_secs(30)), Some(0));
        held
    };
    assert!(!held.is_empty());
    std::fs::write(
        &settings,
        r#"{"v":1,"accounts":{"SIM-001":{"position_mode":"raw"}}}"#,
    )
    .unwrap();
    let mut raw = Engine(spawn_extra(dir.path(), &text, &extra));
    assert_eq!(wait_exit(&mut raw.0, Duration::from_secs(30)), Some(2));
    assert!(stderr_of(&mut raw.0).contains("TICKBREW-NETTING"));
    std::fs::write(
        &settings,
        r#"{"v":1,"accounts":{"SIM-001":{"position_mode":"netting","authority":"full"}}}"#,
    )
    .unwrap();
    std::fs::write(
        &script,
        format!("{}{}", "100.00\n".repeat(20), "98.00\n".repeat(10000)),
    )
    .unwrap();
    let _engine = Engine(spawn_extra(dir.path(), &text, &extra));
    let (_w, mut r) = connect(dir.path());
    let result = read_until(&mut r, Duration::from_secs(30), |m| {
        m.iter().any(|m| {
            matches!(
                m,
                EngineMessage::VirtualPosition {
                    state: tickbrew_proto::VirtualState::Closed,
                    ..
                }
            )
        })
    });
    assert!(result.iter().any(|m| matches!(m, EngineMessage::OrderSnapshot {command_id, custody: Custody::Local,..} if command_id == stop_id)), "{result:?}");
    assert_eq!(
        result
            .iter()
            .filter(
                |m| matches!(m, EngineMessage::NettingPlan {command_id,..} if command_id == stop_id)
            )
            .count(),
        1,
        "{result:?}"
    );
    assert!(
        result.iter().any(|m| matches!(
            m,
            EngineMessage::VirtualPosition {
                state: tickbrew_proto::VirtualState::Closed,
                ..
            }
        )),
        "{result:?}"
    );
}

/// A market close fills immediately on the simulator, so persist its unfilled routing index directly.
/// This exercises the same add_order replacement used by ExecutionAlgorithm::submit_order, and the explicit
/// add_position_id API, then loads a new cache without any position or fill to reconstruct the link from.
#[test]
#[ignore = "requires an empty Valkey server; set TICKBREW_TEST_VALKEY=host:port and run with --ignored"]
fn unfilled_primary_position_index_survives_database_reload() {
    use nautilus_common::cache::{Cache, CacheConfig};
    use nautilus_core::{UUID4, UnixNanos};
    use nautilus_infrastructure::redis::cache::{
        RedisCacheConfig, RedisCacheDatabase, RedisCacheDatabaseAdapter,
    };
    use nautilus_model::{
        enums::{OrderSide, OrderStatus, TimeInForce},
        events::{OrderAccepted, OrderEventAny, OrderSubmitted},
        identifiers::{
            AccountId, ClientOrderId, InstrumentId, PositionId, StrategyId, TraderId, VenueOrderId,
        },
        orders::{MarketOrder, Order, OrderAny},
        types::Quantity,
    };
    let addr = std::env::var("TICKBREW_TEST_VALKEY").expect("set TICKBREW_TEST_VALKEY=host:port");
    let (host, port) = addr.rsplit_once(':').unwrap();
    assert!(resp(&addr, &["KEYS", PATTERN]).is_empty());
    let _keys = Keys(&addr);
    let runtime = nautilus_common::live::get_runtime();
    let database = RedisCacheConfig {
        host: Some(host.into()),
        port: Some(port.parse().unwrap()),
        ..Default::default()
    };
    let make_cache = || {
        let database = database.clone();
        let db = runtime.block_on(async move {
            RedisCacheDatabase::new(
                TraderId::from("TICKBREW-001"),
                UUID4::new(),
                CacheConfig::default(),
                database,
            )
            .await
            .unwrap()
        });
        Cache::new(
            None,
            Some(Box::new(RedisCacheDatabaseAdapter { database: db })),
        )
    };
    let trader = TraderId::from("TICKBREW-001");
    let strategy = StrategyId::from("TICKBREW-001");
    let instrument = InstrumentId::from("SYN.SIM1");
    let target = PositionId::from("P-unfilled-target");
    let mut cache = make_cache();
    for (name, accepted) in [("submitted-primary", false), ("accepted-primary", true)] {
        let id = ClientOrderId::from(name);
        let order = OrderAny::Market(MarketOrder::new(
            trader,
            strategy,
            instrument,
            id,
            OrderSide::Sell,
            Quantity::from("1"),
            TimeInForce::Gtc,
            UUID4::new(),
            UnixNanos::from(1u64),
            false,
            false,
            None,
            None,
            None,
            None,
            Some("TICKBREW-NETTING".into()),
            None,
            Some(id),
            None,
        ));
        cache.add_order(order.clone(), None, None, false).unwrap();
        // The algorithm replaces the existing released primary with its position routing before risk dispatch.
        cache.add_order(order, Some(target), None, true).unwrap();
        if accepted {
            cache
                .add_position_id(&target, &instrument.venue, &id, &strategy)
                .unwrap();
        }
        cache
            .update_order(&OrderEventAny::Submitted(OrderSubmitted::new(
                trader,
                strategy,
                instrument,
                id,
                AccountId::from("SIM1-001"),
                UUID4::new(),
                2u64.into(),
                2u64.into(),
            )))
            .unwrap();
        if accepted {
            cache
                .update_order(&OrderEventAny::Accepted(OrderAccepted::new(
                    trader,
                    strategy,
                    instrument,
                    id,
                    VenueOrderId::from(name),
                    AccountId::from("SIM1-001"),
                    UUID4::new(),
                    3u64.into(),
                    3u64.into(),
                    false,
                )))
                .unwrap();
        }
        assert!(cache.order(&id).unwrap().position_id().is_none());
    }
    cache.dispose();
    let mut loaded = make_cache();
    // Load methods block for the Redis reader internally; run outside the runtime driving its tasks.
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(loaded.cache_orders())
        .unwrap();
    loaded.build_index();
    for (name, status) in [
        ("submitted-primary", OrderStatus::Submitted),
        ("accepted-primary", OrderStatus::Accepted),
    ] {
        let id = ClientOrderId::from(name);
        assert_eq!(loaded.order(&id).unwrap().status(), status);
        assert!(loaded.order(&id).unwrap().position_id().is_none());
        assert_eq!(loaded.position_id(&id), Some(&target));
    }
    loaded.dispose();
}

#[test]
#[ignore = "requires an empty Valkey server; set TICKBREW_TEST_VALKEY=host:port and run with --ignored"]
fn a_restored_open_position_is_replayed_once_after_restart() {
    let addr = std::env::var("TICKBREW_TEST_VALKEY")
        .expect("set TICKBREW_TEST_VALKEY=host:port to run against a Valkey server");
    let (host, port) = addr.rsplit_once(':').expect("host:port");
    let host = host.trim_start_matches('[').trim_end_matches(']');
    assert!(
        resp(&addr, &["KEYS", PATTERN]).is_empty(),
        "{addr} already holds {PATTERN} keys; use an empty database"
    );
    let _keys = Keys(&addr);
    let text = config(&format!(
        r#"{{"type":"redis","host":"{host}","port":{port}}}"#
    ));
    let dir = tempfile::tempdir().unwrap();

    let (position_id, ts_opened) = {
        let mut engine = Engine(spawn(dir.path(), &text));
        let (mut w, mut r) = connect(dir.path());
        read_until(&mut r, Duration::from_secs(30), |m| {
            m.iter().any(|x| matches!(x, EngineMessage::Quote { .. }))
        });
        let market = GatewayMessage::SubmitOrder {
            expires_at: None,
            command_id: "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b21".into(),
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
        w.write_all(format!("{}\n", encode_gateway(&market).unwrap()).as_bytes())
            .unwrap();
        let opened = read_until(&mut r, Duration::from_secs(30), |m| {
            m.iter()
                .any(|x| matches!(x, EngineMessage::PositionEvent { .. }))
        });
        let (pid, ts) = opened
            .iter()
            .find_map(|m| match m {
                EngineMessage::PositionEvent {
                    position_id,
                    ts_opened,
                    ..
                } => Some((position_id.clone(), *ts_opened)),
                _ => None,
            })
            .expect("opened position");
        Command::new("kill")
            .args(["-INT", &engine.0.id().to_string()])
            .status()
            .unwrap();
        assert_eq!(wait_exit(&mut engine.0, Duration::from_secs(30)), Some(0));
        (pid, ts)
    };

    let _engine = Engine(spawn(dir.path(), &text));
    let (_w, mut r) = connect(dir.path());
    let replay = read_until(&mut r, Duration::from_secs(10), |m| {
        m.contains(&EngineMessage::ReplayDone)
    });
    assert_eq!(
        replay.last(),
        Some(&EngineMessage::ReplayDone),
        "{replay:?}"
    );
    let matching: Vec<_> = replay
        .iter()
        .filter(|m| {
            matches!(
                m,
                EngineMessage::PositionEvent {
                    account,
                    position_id: pid,
                    ts_opened: ts,
                    event: tickbrew_proto::PositionEventKind::Opened,
                    owner: tickbrew_proto::Owner::Tickbrew,
                    side: tickbrew_proto::PositionSide::Long,
                    quantity,
                    ..
                } if account == "SIM-001" && pid == &position_id && *ts == ts_opened && quantity == "1"
            )
        })
        .collect();
    assert_eq!(
        matching.len(),
        1,
        "restored open position must appear in replay exactly once: {replay:?}"
    );
}

#[test]
#[ignore = "requires an empty Valkey server; set TICKBREW_TEST_VALKEY=host:port and run with --ignored"]
fn query_command_answers_a_filled_order_from_cache_database_after_restart() {
    let addr = std::env::var("TICKBREW_TEST_VALKEY")
        .expect("set TICKBREW_TEST_VALKEY=host:port to run against a Valkey server");
    let (host, port) = addr.rsplit_once(':').expect("host:port");
    let host = host.trim_start_matches('[').trim_end_matches(']');
    assert!(
        resp(&addr, &["KEYS", PATTERN]).is_empty(),
        "{addr} already holds {PATTERN} keys; use an empty database"
    );
    let _keys = Keys(&addr);
    let text = config(&format!(
        r#"{{"type":"redis","host":"{host}","port":{port}}}"#
    ));
    let dir = tempfile::tempdir().unwrap();
    const FILLED_ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b71";

    {
        let mut engine = Engine(spawn(dir.path(), &text));
        let (mut w, mut r) = connect(dir.path());
        read_until(&mut r, Duration::from_secs(30), |m| {
            m.iter().any(|x| matches!(x, EngineMessage::Quote { .. }))
        });
        let market = GatewayMessage::SubmitOrder {
            expires_at: None,
            command_id: FILLED_ID.into(),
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
        w.write_all(format!("{}\n", encode_gateway(&market).unwrap()).as_bytes())
            .unwrap();
        let filled = read_until(&mut r, Duration::from_secs(30), |m| {
            m.iter().any(|x| {
                matches!(
                    x,
                    EngineMessage::OrderEvent {
                        command_id,
                        event: OrderEventKind::Filled,
                        ..
                    } if command_id == FILLED_ID
                )
            })
        });
        assert!(
            filled.iter().any(|x| matches!(
                x,
                EngineMessage::OrderEvent {
                    command_id,
                    event: OrderEventKind::Filled,
                    ..
                } if command_id == FILLED_ID
            )),
            "{filled:?}"
        );
        Command::new("kill")
            .args(["-INT", &engine.0.id().to_string()])
            .status()
            .unwrap();
        assert_eq!(wait_exit(&mut engine.0, Duration::from_secs(30)), Some(0));
    }

    let _engine = Engine(spawn(dir.path(), &text));
    let (mut w, mut r) = connect(dir.path());
    let replay = read_until(&mut r, Duration::from_secs(10), |m| {
        m.contains(&EngineMessage::ReplayDone)
    });
    assert!(
        !replay.iter().any(|m| matches!(
            m,
            EngineMessage::OrderSnapshot { command_id, .. } if command_id == FILLED_ID
        )),
        "closed restored order must not be in replay: {replay:?}"
    );
    let query = GatewayMessage::QueryCommand {
        command_id: FILLED_ID.into(),
        account: "SIM-001".into(),
    };
    w.write_all(format!("{}\n", encode_gateway(&query).unwrap()).as_bytes())
        .unwrap();
    let msgs = read_until(&mut r, Duration::from_secs(10), |m| {
        m.iter().any(|x| {
            matches!(
                x,
                EngineMessage::CommandStatus { command_id, .. } if command_id == FILLED_ID
            )
        })
    });
    let answer: Vec<_> = msgs
        .into_iter()
        .filter(|m| {
            matches!(
                m,
                EngineMessage::OrderSnapshot { .. } | EngineMessage::CommandStatus { .. }
            )
        })
        .collect();
    assert!(
        matches!(
            answer.as_slice(),
            [
                EngineMessage::OrderSnapshot {
                    command_id,
                    account,
                    status: OrderStatus::Filled,
                    reason: None,
                    ..
                },
                EngineMessage::CommandStatus {
                    command_id: sid,
                    account: sacc,
                    state: CommandState::Done,
                    code: None,
                    message: None,
                }
            ] if command_id == FILLED_ID && account == "SIM-001" && sid == FILLED_ID && sacc == "SIM-001"
        ),
        "closed order query after restart: {answer:?}"
    );
}

#[cfg(debug_assertions)]
#[test]
fn fault_intent_before_entry_stops_engine_after_first_leg_and_before_second() {
    let text = format!("{{{ACCOUNTS}}}").replace(
        r#""starting_balance":"1000000""#,
        r#""starting_balance":"1000000","oms":"hedging""#,
    );
    let dir = tempfile::tempdir().unwrap();
    let settings = dir.path().join("settings.json");
    std::fs::write(
        &settings,
        r#"{"v":1,"accounts":{"SIM-001":{"position_mode":"netting","reversal":"on","authority":"full"}}}"#,
    )
    .unwrap();
    let settings_arg = settings.to_str().unwrap();

    let mut engine = Engine(spawn_extra_env(
        dir.path(),
        &text,
        &["--settings-file", settings_arg],
        &[("TICKBREW_ENGINE_FAULT", "intent-before-entry")],
    ));
    let (mut w, mut r) = connect(dir.path());
    read_until(&mut r, Duration::from_secs(30), |m| {
        m.iter().any(|x| matches!(x, EngineMessage::Quote { .. }))
    });
    const OPEN_ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b93";
    const REV_ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b94";
    let open = GatewayMessage::SubmitOrder {
        expires_at: None,
        command_id: OPEN_ID.into(),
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
    w.write_all(format!("{}\n", encode_gateway(&open).unwrap()).as_bytes())
        .unwrap();
    let opened = read_until(&mut r, Duration::from_secs(30), |m| {
        m.iter().any(|x| {
            matches!(
                x,
                EngineMessage::VirtualPosition {
                    state: tickbrew_proto::VirtualState::Open,
                    ..
                }
            )
        })
    });
    assert!(
        opened.iter().any(|x| matches!(
            x,
            EngineMessage::VirtualPosition {
                state: tickbrew_proto::VirtualState::Open,
                ..
            }
        )),
        "expected open virtual position: {opened:?}"
    );
    let reverse = GatewayMessage::SubmitOrder {
        expires_at: None,
        command_id: REV_ID.into(),
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        side: "sell".into(),
        order_type: "market".into(),
        quantity: "2".into(),
        price: None,
        trigger_price: None,
        stop_in_market: StopInMarket::Reject,
        custody: Custody::Venue,
    };
    w.write_all(format!("{}\n", encode_gateway(&reverse).unwrap()).as_bytes())
        .unwrap();
    let rev_msgs = read_until(&mut r, Duration::from_secs(30), |_| false);
    let code = wait_exit(&mut engine.0, Duration::from_secs(30));
    assert!(
        matches!(code, Some(c) if c != 0),
        "expected nonzero exit from intent-before-entry fault, got {code:?}"
    );
    let (l1, l2) = rev_msgs
        .iter()
        .find_map(|m| match m {
            EngineMessage::NettingPlan {
                command_id, legs, ..
            } if command_id == REV_ID && legs.len() == 2 => Some((
                legs[0].client_order_id.clone(),
                legs[1].client_order_id.clone(),
            )),
            _ => None,
        })
        .expect("expected 2-leg reversal plan");
    assert!(
        rev_msgs.iter().any(|m| matches!(
            m,
            EngineMessage::OrderEvent {
                command_id,
                client_order_id,
                event: OrderEventKind::Filled,
                ..
            } if command_id == REV_ID && client_order_id == &l1
        )),
        "expected leg 1 fill before fault stop: {rev_msgs:?}"
    );
    assert!(
        !rev_msgs.iter().any(|m| matches!(
            m,
            EngineMessage::OrderEvent {
                command_id,
                client_order_id,
                ..
            } if command_id == REV_ID && client_order_id == &l2
        )),
        "leg 2 must never be sent after intent-before-entry fault: {rev_msgs:?}"
    );
}

#[cfg(debug_assertions)]
#[test]
#[ignore = "requires an empty Valkey server; set TICKBREW_TEST_VALKEY=host:port and run with --ignored"]
fn query_command_reports_stopped_netting_status_after_restart_when_legs_missing() {
    let addr = std::env::var("TICKBREW_TEST_VALKEY")
        .expect("set TICKBREW_TEST_VALKEY=host:port to run against a Valkey server");
    let (host, port) = addr.rsplit_once(':').expect("host:port");
    let host = host.trim_start_matches('[').trim_end_matches(']');
    assert!(
        resp(&addr, &["KEYS", PATTERN]).is_empty(),
        "{addr} already holds {PATTERN} keys; use an empty database"
    );
    let _keys = Keys(&addr);
    let text = config(&format!(
        r#"{{"type":"redis","host":"{host}","port":{port}}}"#
    ))
    .replace(
        r#""starting_balance":"1000000""#,
        r#""starting_balance":"1000000","oms":"hedging""#,
    );
    let dir = tempfile::tempdir().unwrap();
    let settings = dir.path().join("settings.json");
    std::fs::write(
        &settings,
        r#"{"v":1,"accounts":{"SIM-001":{"position_mode":"netting","reversal":"on","authority":"full"}}}"#,
    )
    .unwrap();
    let settings_arg = settings.to_str().unwrap();

    const OPEN_ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b91";
    const REV_ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b92";

    // Run 1: open a long position of 1 on the netting account and stop cleanly so the position is in Valkey.
    {
        let mut engine = Engine(spawn_extra(
            dir.path(),
            &text,
            &["--settings-file", settings_arg],
        ));
        let (mut w, mut r) = connect(dir.path());
        read_until(&mut r, Duration::from_secs(30), |m| {
            m.iter().any(|x| matches!(x, EngineMessage::Quote { .. }))
        });
        let open = GatewayMessage::SubmitOrder {
            expires_at: None,
            command_id: OPEN_ID.into(),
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
        w.write_all(format!("{}\n", encode_gateway(&open).unwrap()).as_bytes())
            .unwrap();
        let opened = read_until(&mut r, Duration::from_secs(30), |m| {
            m.iter().any(|x| {
                matches!(
                    x,
                    EngineMessage::VirtualPosition {
                        state: tickbrew_proto::VirtualState::Open,
                        ..
                    }
                )
            })
        });
        assert!(
            opened.iter().any(|x| matches!(
                x,
                EngineMessage::VirtualPosition {
                    state: tickbrew_proto::VirtualState::Open,
                    ..
                }
            )),
            "expected open virtual position: {opened:?}"
        );
        Command::new("kill")
            .args(["-INT", &engine.0.id().to_string()])
            .status()
            .unwrap();
        assert_eq!(wait_exit(&mut engine.0, Duration::from_secs(30)), Some(0));
    }

    // Run 2: restart with the debug fault that stops the engine right after leg 1 (close,
    // tagged tickbrew.legs=2) fills and is saved, and before leg 2 (entry) is sent.
    let (leg1_id, leg2_id) = {
        let mut engine = Engine(spawn_extra_env(
            dir.path(),
            &text,
            &["--settings-file", settings_arg],
            &[("TICKBREW_ENGINE_FAULT", "intent-before-entry")],
        ));
        let (mut w, mut r) = connect(dir.path());
        let replay = read_until(&mut r, Duration::from_secs(10), |m| {
            m.contains(&EngineMessage::ReplayDone)
        });
        assert!(
            replay.iter().any(|x| matches!(
                x,
                EngineMessage::VirtualPosition {
                    state: tickbrew_proto::VirtualState::Open,
                    ..
                }
            )),
            "expected restored virtual position in replay: {replay:?}"
        );
        let reverse = GatewayMessage::SubmitOrder {
            expires_at: None,
            command_id: REV_ID.into(),
            account: "SIM-001".into(),
            symbol: "SYN".into(),
            side: "sell".into(),
            order_type: "market".into(),
            quantity: "2".into(),
            price: None,
            trigger_price: None,
            stop_in_market: StopInMarket::Reject,
            custody: Custody::Venue,
        };
        w.write_all(format!("{}\n", encode_gateway(&reverse).unwrap()).as_bytes())
            .unwrap();
        let rev_msgs = read_until(&mut r, Duration::from_secs(30), |_| false);
        let code = wait_exit(&mut engine.0, Duration::from_secs(30));
        assert!(
            matches!(code, Some(c) if c != 0),
            "expected nonzero exit from intent-before-entry fault, got {code:?}"
        );
        let (l1, l2) = rev_msgs
            .iter()
            .find_map(|m| match m {
                EngineMessage::NettingPlan {
                    command_id, legs, ..
                } if command_id == REV_ID && legs.len() == 2 => Some((
                    legs[0].client_order_id.clone(),
                    legs[1].client_order_id.clone(),
                )),
                _ => None,
            })
            .expect("expected 2-leg reversal plan");
        assert!(
            !rev_msgs.iter().any(|m| matches!(
                m,
                EngineMessage::OrderEvent {
                    command_id,
                    client_order_id,
                    ..
                } if command_id == REV_ID && client_order_id == &l2
            )),
            "leg 2 must not be sent before restart: {rev_msgs:?}"
        );
        (l1, l2)
    };
    let keys = resp(&addr, &["KEYS", PATTERN]);
    assert!(
        keys.iter().any(|k| k.contains(&leg1_id)),
        "leg 1 must be persisted in Valkey: {keys:?}"
    );
    assert!(
        !keys.iter().any(|k| k.contains(&leg2_id)),
        "unsent leg 2 must not exist in Valkey: {keys:?}"
    );

    // Run 3: real restart with no remembered plan; query_command sees 1 cached leg with
    // tickbrew.legs=2 and must emit netting_status with stopped before command_status done.
    let _engine = Engine(spawn_extra(
        dir.path(),
        &text,
        &["--settings-file", settings_arg],
    ));
    let (mut w, mut r) = connect(dir.path());
    let replay = read_until(&mut r, Duration::from_secs(10), |m| {
        m.contains(&EngineMessage::ReplayDone)
    });
    assert!(
        !replay.iter().any(|m| matches!(
            m,
            EngineMessage::OrderSnapshot { command_id, .. } if command_id == REV_ID
        )),
        "closed reversal leg must not be in replay: {replay:?}"
    );
    let query = GatewayMessage::QueryCommand {
        command_id: REV_ID.into(),
        account: "SIM-001".into(),
    };
    w.write_all(format!("{}\n", encode_gateway(&query).unwrap()).as_bytes())
        .unwrap();
    let msgs = read_until(&mut r, Duration::from_secs(10), |m| {
        m.iter().any(|x| {
            matches!(
                x,
                EngineMessage::CommandStatus { command_id, .. } if command_id == REV_ID
            )
        })
    });
    let answer: Vec<_> = msgs
        .into_iter()
        .filter(|m| {
            matches!(
                m,
                EngineMessage::NettingPlan { .. }
                    | EngineMessage::Conversion { .. }
                    | EngineMessage::OrderSnapshot { .. }
                    | EngineMessage::NettingStatus { .. }
                    | EngineMessage::CommandStatus { .. }
            )
        })
        .collect();
    assert!(
        matches!(
            answer.as_slice(),
            [
                EngineMessage::OrderSnapshot {
                    command_id,
                    account,
                    client_order_id,
                    status: OrderStatus::Filled,
                    reason: None,
                    ..
                },
                EngineMessage::NettingStatus {
                    command_id: ns_id,
                    account: ns_acc,
                    legs,
                    stopped: Some(stopped),
                    ..
                },
                EngineMessage::CommandStatus {
                    command_id: sid,
                    account: sacc,
                    state: CommandState::Done,
                    code: None,
                    message: None,
                }
            ] if command_id == REV_ID
                && account == "SIM-001"
                && client_order_id == &leg1_id
                && ns_id == REV_ID
                && ns_acc == "SIM-001"
                && legs.is_empty()
                && stopped == "engine restarted before every leg was sent"
                && sid == REV_ID
                && sacc == "SIM-001"
        ),
        "restarted reversal query with missing leg: {answer:?}"
    );
}
