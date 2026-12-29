//! The Gateway compares the engine's `hello` with its configuration: a mismatch is logged, the link is closed
//! and `exec` stays `503 engine_unavailable` until an engine with a matching `hello` connects.

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
    os::unix::net::UnixListener,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use tickbrew_gateway::config::Config;
use tickbrew_proto::{
    EngineMessage,
    config::{EngineConfig, Oms},
    encode_engine,
};

const ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0a";

/// What the fake engine saw.
enum Seen {
    Connection,
    Command(Value),
    Closed,
}

fn hello(config: &EngineConfig) -> String {
    encode_engine(&EngineMessage::Hello {
        engine: "fake".into(),
        version: "0".into(),
        nautilus: "0".into(),
        run_id: ID.into(),
        accounts: config.account_infos(),
        instruments: config.instrument_infos(),
        outlives: None,
        started_at: None,
        config_digest: None,
    })
    .unwrap()
}

/// A fake engine: each connection gets the mismatching `hello` until `matching` is set.
fn fake_engine(
    listener: UnixListener,
    matching: Arc<AtomicBool>,
    good: EngineConfig,
    bad: EngineConfig,
) -> mpsc::Receiver<Seen> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for stream in listener.incoming().map_while(Result::ok) {
            let is_good = matching.load(Ordering::SeqCst);
            let line = hello(if is_good { &good } else { &bad });
            let tx = tx.clone();
            std::thread::spawn(move || {
                let mut writer = stream.try_clone().unwrap();
                let _ = tx.send(Seen::Connection);
                writeln!(writer, "{line}").unwrap();
                if is_good {
                    let done = encode_engine(&EngineMessage::ReplayDone).unwrap();
                    let _ = writeln!(writer, "{done}");
                }
                for line in BufReader::new(stream).lines().map_while(Result::ok) {
                    if let Ok(v) = serde_json::from_str::<Value>(&line)
                        && v["type"] == "submit_order"
                    {
                        let _ = tx.send(Seen::Command(v));
                    }
                }
                let _ = tx.send(Seen::Closed);
            });
        }
    });
    rx
}

fn http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: &str,
    body: Option<&str>,
) -> (u16, Value) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let mut request = format!(
        "{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\nAuthorization: Bearer {token}\r\n"
    );
    if let Some(b) = body {
        request += &format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n",
            b.len()
        );
    }
    request += "\r\n";
    request += body.unwrap_or("");
    stream.write_all(request.as_bytes()).unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap();
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (
        status,
        serde_json::from_str(body.trim()).unwrap_or(Value::Null),
    )
}

fn submit(addr: SocketAddr) -> (u16, Value) {
    let body = json!({"op":"submit","command_id":ID,"instrument":"cfd/SYN","side":"buy","order_type":"limit",
                      "quantity":"1","price":"99.75"});
    http(
        addr,
        "POST",
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders",
        "dev-alice",
        Some(&body.to_string()),
    )
}

fn start_gateway(socket: std::path::PathBuf) -> SocketAddr {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let router = tickbrew_gateway::build(Config::dev(socket)).await.unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            tx.send(listener.local_addr().unwrap()).unwrap();
            tickbrew_gateway::serve(listener, router).await.unwrap();
        });
    });
    rx.recv_timeout(Duration::from_secs(20)).unwrap()
}

fn wait_for(seen: &mpsc::Receiver<Seen>, what: &str, pred: impl Fn(&Seen) -> bool) -> Seen {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match seen.recv_timeout(left) {
            Ok(s) if pred(&s) => return s,
            Ok(_) => {}
            Err(_) => panic!("timed out waiting for {what}"),
        }
    }
}

#[test]
fn a_mismatching_hello_closes_the_link_and_keeps_exec_unavailable_until_a_matching_engine_connects()
{
    let good = EngineConfig::dev();
    let mut tick = good.clone();
    tick.instruments[0].tick_size = "0.5".into();
    let mut oms = good.clone();
    oms.accounts[1].oms = Oms::Hedging;
    let mut currency = good.clone();
    currency.accounts[0].currency = "EUR".into();
    let mut step = good.clone();
    step.instruments[0].size_increment = "5".into();
    let mut quote = good.clone();
    quote.instruments[0].quote_currency = "EUR".into();
    let mut extra_account = good.clone();
    extra_account.accounts.pop();
    let mut extra_instrument = good.clone();
    extra_instrument.instruments[0].symbol = "OTHER".into();

    for (name, bad) in [
        ("tick_size", tick),
        ("oms", oms),
        ("currency", currency),
        ("size_increment", step),
        ("quote_currency", quote),
        ("account ids", extra_account),
        ("instrument symbols", extra_instrument),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("engine.sock");
        let matching = Arc::new(AtomicBool::new(false));
        let seen = fake_engine(
            UnixListener::bind(&socket).unwrap(),
            Arc::clone(&matching),
            good.clone(),
            bad,
        );
        let addr = start_gateway(socket);

        // The mismatching engine is dropped by the Gateway.
        wait_for(&seen, "the first connection", |s| {
            matches!(s, Seen::Connection)
        });
        wait_for(&seen, "the link to be closed", |s| {
            matches!(s, Seen::Closed)
        });

        // Nothing is forwarded: 503 engine_unavailable. The Gateway itself still answers.
        let (status, body) = submit(addr);
        assert_eq!(
            (status, body["error"]["code"].as_str()),
            (503, Some("engine_unavailable")),
            "{name}: {body}"
        );
        assert_eq!(
            http(addr, "GET", "/v1/whoami", "dev-alice", None).0,
            200,
            "{name}"
        );
        let (status, orders) = http(
            addr,
            "GET",
            "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders",
            "dev-alice",
            None,
        );
        assert_eq!(
            (status, orders["orders"].as_array().map(Vec::len)),
            (200, Some(0)),
            "{name}"
        );
        while let Ok(s) = seen.try_recv() {
            assert!(
                !matches!(s, Seen::Command(_)),
                "{name}: nothing may reach the engine"
            );
        }

        // A matching engine connects: the Gateway takes it and exec works.
        matching.store(true, Ordering::SeqCst);
        let deadline = Instant::now() + Duration::from_secs(15);
        let (status, body) = loop {
            let r = submit(addr);
            if r.0 != 503 || Instant::now() > deadline {
                break r;
            }
            std::thread::sleep(Duration::from_millis(200));
        };
        assert_eq!(status, 202, "{name}: {body}");
        assert_eq!(body["order"]["state"], "forwarded", "{name}");
        let Seen::Command(line) = wait_for(&seen, "the forwarded command", |s| {
            matches!(s, Seen::Command(_))
        }) else {
            unreachable!()
        };
        assert_eq!(
            (line["v"].clone(), line["command_id"].clone()),
            (json!(1), json!(ID)),
            "{name}"
        );
    }
}

#[test]
fn a_matching_hello_is_served_at_once() {
    let good = EngineConfig::dev();
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let seen = fake_engine(
        UnixListener::bind(&socket).unwrap(),
        Arc::new(AtomicBool::new(true)),
        good.clone(),
        good,
    );
    let addr = start_gateway(socket);
    wait_for(&seen, "the connection", |s| matches!(s, Seen::Connection));
    let (status, body) = submit(addr);
    assert_eq!(
        (status, body["order"]["state"].as_str()),
        (202, Some("forwarded"))
    );
    wait_for(&seen, "the forwarded command", |s| {
        matches!(s, Seen::Command(_))
    });
}

#[test]
fn a_hello_without_run_id_is_refused_until_one_with_run_id_connects() {
    let good = EngineConfig::dev();
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let with_run_id = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&with_run_id);
    let listener = UnixListener::bind(&socket).unwrap();
    let (tx, seen) = mpsc::channel();
    std::thread::spawn(move || {
        for stream in listener.incoming().map_while(Result::ok) {
            let is_good = flag.load(Ordering::SeqCst);
            let line = if is_good {
                json!({
                    "v": 1,
                    "type": "hello",
                    "engine": "fake",
                    "version": "0",
                    "nautilus": "0",
                    "run_id": ID,
                    "accounts": good.account_infos(),
                    "instruments": good.instrument_infos(),
                })
                .to_string()
            } else {
                json!({
                    "v": 1,
                    "type": "hello",
                    "engine": "fake",
                    "version": "0",
                    "nautilus": "0",
                    "accounts": good.account_infos(),
                    "instruments": good.instrument_infos(),
                })
                .to_string()
            };
            let tx = tx.clone();
            std::thread::spawn(move || {
                let mut writer = stream.try_clone().unwrap();
                let _ = tx.send(Seen::Connection);
                writeln!(writer, "{line}").unwrap();
                if is_good {
                    let done = encode_engine(&EngineMessage::ReplayDone).unwrap();
                    let _ = writeln!(writer, "{done}");
                }
                for line in BufReader::new(stream).lines().map_while(Result::ok) {
                    if let Ok(v) = serde_json::from_str::<Value>(&line)
                        && v["type"] == "submit_order"
                    {
                        let _ = tx.send(Seen::Command(v));
                    }
                }
                let _ = tx.send(Seen::Closed);
            });
        }
    });
    let addr = start_gateway(socket);
    wait_for(&seen, "the first connection", |s| {
        matches!(s, Seen::Connection)
    });
    wait_for(&seen, "the link to be closed", |s| {
        matches!(s, Seen::Closed)
    });
    let (status, body) = submit(addr);
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (503, Some("engine_unavailable")),
        "hello without run_id must be refused: {body}"
    );
    while let Ok(s) = seen.try_recv() {
        assert!(!matches!(s, Seen::Command(_)));
    }

    with_run_id.store(true, Ordering::SeqCst);
    let deadline = Instant::now() + Duration::from_secs(15);
    let (status, body) = loop {
        let r = submit(addr);
        if r.0 != 503 || Instant::now() > deadline {
            break r;
        }
        std::thread::sleep(Duration::from_millis(200));
    };
    assert_eq!(status, 202, "{body}");
    assert_eq!(body["order"]["state"], "forwarded");
    wait_for(&seen, "the forwarded command", |s| {
        matches!(s, Seen::Command(_))
    });
}
