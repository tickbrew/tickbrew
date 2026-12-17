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
    EngineMessage, GatewayMessage, OrderEventKind, StopInMarket, decode_engine, encode_gateway,
};

const ACCOUNTS: &str = r#""accounts":[{"id":"SIM-001","currency":"USD","starting_balance":"1000000"}],
 "instruments":[{"symbol":"SYN","tick_size":"0.25","size_increment":"1","quote_currency":"USD","start_price":"100.00","top_size":"10"}]"#;

fn config(cache: &str) -> String {
    format!(r#"{{{ACCOUNTS},"cache_database":{cache}}}"#)
}

fn spawn(dir: &Path, config: &str) -> Child {
    let cfg = dir.join("engine.json");
    std::fs::write(&cfg, config).unwrap();
    Command::new(env!("CARGO_BIN_EXE_tickbrew-engine"))
        .arg("--socket")
        .arg(dir.join("engine.sock"))
        .arg("--config")
        .arg(&cfg)
        .args(["--interval-ms", "50"])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn engine")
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

/// One RESP command; returns the reply as text (arrays are flattened, one element per line).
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
    match head.as_bytes()[0] {
        b'*' => {
            for _ in 0..head[1..].parse::<usize>().unwrap() {
                line.clear();
                r.read_line(&mut line).unwrap();
                let len: usize = line.trim_end()[1..].parse().unwrap();
                let mut buf = vec![0u8; len + 2];
                r.read_exact(&mut buf).unwrap();
                out.push(String::from_utf8_lossy(&buf[..len]).into_owned());
            }
        }
        _ => out.push(head),
    }
    out
}

fn connect(dir: &Path) -> (UnixStream, BufReader<UnixStream>) {
    let socket = dir.join("engine.sock");
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        if let Ok(s) = UnixStream::connect(&socket) {
            s.set_read_timeout(Some(Duration::from_millis(200)))
                .unwrap();
            let r = BufReader::new(s.try_clone().unwrap());
            return (s, r);
        }
        assert!(Instant::now() < deadline, "engine socket never appeared");
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn read_until(
    r: &mut BufReader<UnixStream>,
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

#[test]
fn an_engine_held_order_survives_a_restart_in_the_cache_database() {
    let Ok(addr) = std::env::var("TICKBREW_TEST_VALKEY") else {
        eprintln!("skipped: set TICKBREW_TEST_VALKEY=host:port to run against a Valkey server");
        return;
    };
    let (host, port) = addr.rsplit_once(':').expect("host:port");
    // The engine's trader id is fixed (`TICKBREW-001`), so the test needs a database without its keys.
    let pattern = "trader-TICKBREW-001*";
    assert!(
        resp(&addr, &["KEYS", pattern]).is_empty(),
        "{addr} already holds {pattern} keys; use an empty database"
    );
    let cache = format!(r#"{{"type":"redis","host":"{host}","port":{port}}}"#);
    let text = config(&cache);
    let dir = tempfile::tempdir().unwrap();

    let order_id = {
        let mut engine = spawn(dir.path(), &text);
        let (mut w, mut r) = connect(dir.path());
        read_until(&mut r, Duration::from_secs(30), |m| {
            m.iter().any(|x| matches!(x, EngineMessage::Quote { .. }))
        });
        let submit = GatewayMessage::SubmitOrder {
            command_id: "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b01".into(),
            account: "SIM-001".into(),
            symbol: "SYN".into(),
            side: "buy".into(),
            order_type: "limit".into(),
            quantity: "1".into(),
            price: Some("50.00".into()),
            trigger_price: None,
            stop_in_market: StopInMarket::Reject,
        };
        w.write_all(format!("{}\n", encode_gateway(&submit).unwrap()).as_bytes())
            .unwrap();
        let msgs = read_until(&mut r, Duration::from_secs(30), |m| {
            m.iter().any(|x| {
                matches!(x, EngineMessage::OrderEvent { event, .. } if *event == OrderEventKind::Accepted)
            })
        });
        let id = msgs
            .iter()
            .find_map(|m| match m {
                EngineMessage::CommandReceived {
                    client_order_id, ..
                } => Some(client_order_id.clone()),
                _ => None,
            })
            .expect("command_received");
        // A clean stop (SIGINT, as ctrl-c) lets the cache adapter flush its writes.
        Command::new("kill")
            .args(["-INT", &engine.id().to_string()])
            .status()
            .unwrap();
        assert_eq!(wait_exit(&mut engine, Duration::from_secs(30)), Some(0));
        id
    };

    let keys = resp(&addr, &["KEYS", pattern]);
    let held = |keys: &[String]| keys.iter().any(|k| k.contains(&order_id));
    let outcome = std::panic::catch_unwind(|| {
        assert!(
            held(&keys),
            "no key names {order_id} after the stop: {keys:?}"
        );
        // A second engine with the same configuration loads the saved state and does not flush it.
        let mut engine = spawn(dir.path(), &text);
        let (_w, mut r) = connect(dir.path());
        let msgs = read_until(&mut r, Duration::from_secs(30), |m| !m.is_empty());
        assert!(
            matches!(msgs.first(), Some(EngineMessage::Hello { .. })),
            "{msgs:?}"
        );
        let after = resp(&addr, &["KEYS", pattern]);
        assert!(held(&after), "the restart lost {order_id}: {after:?}");
        let _ = engine.kill();
        let _ = engine.wait();
    });
    for key in resp(&addr, &["KEYS", pattern]) {
        resp(&addr, &["DEL", &key]);
    }
    if let Err(e) = outcome {
        std::panic::resume_unwind(e);
    }
}
