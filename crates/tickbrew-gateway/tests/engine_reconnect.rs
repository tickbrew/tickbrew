//! Reconnection of the Gateway to a fake engine over a Unix socket: event ordering, replay gating,
//! panic close during replay, failed attempts (`busy`, silent engine, mismatch), old-link isolation,
//! and clean shutdown when the Gateway is dropped.

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
    os::unix::net::{UnixListener, UnixStream},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use tickbrew_gateway::{config::Config, link::LinkTiming};
use tickbrew_proto::{
    ClxOutcome, EngineMessage, ErrorCode, ExternalOrderState, LinkState, OrderEventKind,
    OrderStatus, Owner, Side, config::EngineConfig, encode_engine,
};

const RUN_A: &str = "11111111-1111-4111-8111-111111111111";
const RUN_B: &str = "22222222-2222-4222-8222-222222222222";
const ID_1: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b01";
const ID_2: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b02";
const ID_3: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b03";
const ID_4: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b04";

const SIM_ORDERS: &str = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders";
const SIM_EXTERNAL: &str = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/external_orders";
const SIM_ACCOUNT: &str = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001";
const SIM_LINK: &str = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/link";

fn hello_line(config: &EngineConfig, run_id: &str) -> String {
    encode_engine(&EngineMessage::Hello {
        engine: "fake".into(),
        version: "0".into(),
        nautilus: "0".into(),
        run_id: run_id.into(),
        accounts: config.account_infos(),
        instruments: config.instrument_infos(),
        outlives: None,
        started_at: None,
        config_digest: None,
    })
    .unwrap()
}

fn replay_done_line() -> String {
    encode_engine(&EngineMessage::ReplayDone).unwrap()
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
        .set_read_timeout(Some(Duration::from_secs(10)))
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

fn submit(addr: SocketAddr, id: &str, price: &str) -> (u16, Value) {
    let body = json!({
        "op": "submit",
        "command_id": id,
        "instrument": "cfd/SYN",
        "side": "buy",
        "order_type": "limit",
        "quantity": "1",
        "price": price,
    });
    http(
        addr,
        "POST",
        SIM_ORDERS,
        "dev-alice",
        Some(&body.to_string()),
    )
}

fn panic_close(addr: SocketAddr, id: &str) -> (u16, Value) {
    let body = json!({"op": "panic_close", "command_id": id});
    http(
        addr,
        "POST",
        SIM_ACCOUNT,
        "dev-alice",
        Some(&body.to_string()),
    )
}

struct FakeConn {
    writer: UnixStream,
    commands: mpsc::Receiver<Value>,
    closed: mpsc::Receiver<()>,
}

impl FakeConn {
    fn from_stream(stream: UnixStream) -> Self {
        let writer = stream.try_clone().unwrap();
        let (cmd_tx, cmd_rx) = mpsc::channel();
        let (closed_tx, closed_rx) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stream).lines().map_while(Result::ok) {
                if let Ok(v) = serde_json::from_str::<Value>(&line)
                    && v["type"] != "ping"
                {
                    let _ = cmd_tx.send(v);
                }
            }
            let _ = closed_tx.send(());
        });
        Self {
            writer,
            commands: cmd_rx,
            closed: closed_rx,
        }
    }

    fn send_raw(&mut self, line: &str) -> std::io::Result<()> {
        writeln!(self.writer, "{line}")?;
        self.writer.flush()
    }

    fn send(&mut self, msg: &EngineMessage) {
        self.send_raw(&encode_engine(msg).unwrap()).unwrap();
    }

    fn close(self) {
        let _ = self.writer.shutdown(std::net::Shutdown::Both);
        drop(self.writer);
    }
}

struct TestGateway {
    addr: SocketAddr,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl TestGateway {
    fn start(config: Config) -> Self {
        Self::start_with_idle(config, Duration::from_millis(200))
    }

    fn start_with_idle(mut config: Config, idle_timeout: Duration) -> Self {
        config.timing = LinkTiming {
            connect_timeout: Duration::from_secs(5),
            hello_timeout: Duration::from_millis(200),
            retry_interval: Duration::from_millis(20),
            ping_interval: Duration::from_secs(60),
            idle_timeout,
        };
        let (addr_tx, addr_rx) = mpsc::channel();
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let handle = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let router = tickbrew_gateway::build(config).await.unwrap();
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                addr_tx.send(listener.local_addr().unwrap()).unwrap();
                tokio::select! {
                    _ = tickbrew_gateway::serve(listener, router) => {}
                    _ = stop_rx => {}
                }
            });
        });
        let addr = addr_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("gateway started");
        Self {
            addr,
            stop: Some(stop_tx),
            handle: Some(handle),
        }
    }
}

impl Drop for TestGateway {
    fn drop(&mut self) {
        if let Some(tx) = self.stop.take() {
            let _ = tx.send(());
        }
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn accept_conn(listener: &UnixListener, timeout: Duration) -> FakeConn {
    listener.set_nonblocking(true).unwrap();
    let deadline = Instant::now() + timeout;
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                stream.set_nonblocking(false).unwrap();
                return FakeConn::from_stream(stream);
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for connection"
                );
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(e) => panic!("accept failed: {e}"),
        }
    }
}

fn wait_until(timeout: Duration, what: &str, mut pred: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while !pred() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn link_cut_and_restored_orders_before_and_after_and_503_while_lost() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let (conn_tx, conn_rx) = mpsc::channel();
    let accept_flag = Arc::new(AtomicBool::new(true));
    let flag = Arc::clone(&accept_flag);
    let listener_bg = listener.try_clone().unwrap();
    std::thread::spawn(move || {
        listener_bg.set_nonblocking(true).unwrap();
        let mut alive = true;
        while alive {
            if !flag.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
                continue;
            }
            match listener_bg.accept() {
                Ok((stream, _)) => {
                    stream.set_nonblocking(false).unwrap();
                    if conn_tx.send(FakeConn::from_stream(stream)).is_err() {
                        alive = false;
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
    });

    // Start Gateway in background while we drive connection 1.
    let cfg = Config::dev(socket);
    let gw_thread = std::thread::spawn(move || TestGateway::start(cfg));
    let mut c1 = conn_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("first connection");
    c1.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c1.send_raw(&replay_done_line()).unwrap();
    let gw = gw_thread.join().unwrap();

    // Order 1 before link cut.
    let (status, _) = submit(gw.addr, ID_1, "99.75");
    assert_eq!(status, 202);
    let cmd1 = c1
        .commands
        .recv_timeout(Duration::from_secs(2))
        .expect("submit 1");
    assert_eq!(cmd1["command_id"], ID_1);
    c1.send(&EngineMessage::OrderEvent {
        account: "SIM-001".into(),
        command_id: ID_1.into(),
        cause_command_id: None,
        client_order_id: "O-1".into(),
        venue_order_id: Some("V-1".into()),
        symbol: "SYN".into(),
        event: OrderEventKind::Accepted,
        status: OrderStatus::Accepted,
        quantity: Some("1".into()),
        price: Some("99.75".into()),
        trigger_price: None,
        last_px: None,
        last_qty: None,
        trade_id: None,
        position_id: None,
        filled_qty: Some("0".into()),
        leaves_qty: Some("1".into()),
        avg_px: None,
        reason: None,
        closes_position: None,
        custody: tickbrew_proto::Custody::Venue,
        ts_event: 100,
        ts_init: 100,
    });
    wait_until(Duration::from_secs(2), "order 1 accepted", || {
        http(
            gw.addr,
            "GET",
            &format!("{SIM_ORDERS}/{ID_1}"),
            "dev-alice",
            None,
        )
        .1["order"]["state"]
            == "accepted"
    });

    // Send a cancel command that stays unanswered when the link cuts: it must stay unknown and never be resent.
    let cancel_body = json!({"op": "cancel", "command_id": ID_4});
    let (status, _) = http(
        gw.addr,
        "POST",
        &format!("{SIM_ORDERS}/{ID_1}"),
        "dev-alice",
        Some(&cancel_body.to_string()),
    );
    assert_eq!(status, 202);
    let cancel_cmd = c1
        .commands
        .recv_timeout(Duration::from_secs(2))
        .expect("cancel 1");
    assert_eq!(cancel_cmd["command_id"], ID_4);

    // Cut the link (hold off accepting connection 2 so we observe Lost).
    accept_flag.store(false, Ordering::SeqCst);
    c1.close();
    wait_until(Duration::from_secs(2), "order 1 unknown", || {
        http(
            gw.addr,
            "GET",
            &format!("{SIM_ORDERS}/{ID_1}"),
            "dev-alice",
            None,
        )
        .1["order"]["state"]
            == "unknown"
    });

    // 503 while lost (ordinary submit and panic_close).
    let (status, body) = submit(gw.addr, ID_2, "99.75");
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (503, Some("engine_unavailable")),
        "{body}"
    );
    let (status, body) = panic_close(gw.addr, ID_3);
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (503, Some("engine_unavailable")),
        "{body}"
    );

    // Restore link with a new run_id and replay order 1.
    accept_flag.store(true, Ordering::SeqCst);
    let mut c2 = conn_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("reconnected connection 2");
    c2.send_raw(&hello_line(&good, RUN_B)).unwrap();
    c2.send(&EngineMessage::OrderSnapshot {
        account: "SIM-001".into(),
        command_id: ID_1.into(),
        client_order_id: "O-1".into(),
        venue_order_id: Some("V-1".into()),
        symbol: "SYN".into(),
        side: Side::Buy,
        order_type: tickbrew_proto::OrderType::Limit,
        quantity: "1".into(),
        price: Some("99.75".into()),
        trigger_price: None,
        stop_in_market: Some(tickbrew_proto::StopInMarket::Reject),
        custody: tickbrew_proto::Custody::Venue,
        reduce_only: false,
        closes_position: None,
        status: OrderStatus::Accepted,
        filled_qty: "0".into(),
        avg_px: None,
        reason: None,
        ts_event: 100,
        ts_init: 100,
    });
    c2.send_raw(&replay_done_line()).unwrap();

    wait_until(Duration::from_secs(2), "order 1 restored", || {
        http(
            gw.addr,
            "GET",
            &format!("{SIM_ORDERS}/{ID_1}"),
            "dev-alice",
            None,
        )
        .1["order"]["state"]
            == "accepted"
    });
    // The unanswered cancel command stays unknown and nothing was resent on reconnect.
    let restored_order = http(
        gw.addr,
        "GET",
        &format!("{SIM_ORDERS}/{ID_1}"),
        "dev-alice",
        None,
    )
    .1["order"]
        .clone();
    assert_eq!(restored_order["commands"][0]["command_id"], ID_4);
    assert_eq!(restored_order["commands"][0]["state"], "unknown");
    assert_eq!(
        restored_order["commands"][0]["unknown_reason"],
        "engine_link_lost"
    );
    assert!(c2.commands.try_recv().is_err(), "nothing may be resent");

    // Order 2 placed after reconnect succeeds.
    let (status, _) = submit(gw.addr, ID_2, "99.50");
    assert_eq!(status, 202);
    let cmd2 = c2
        .commands
        .recv_timeout(Duration::from_secs(2))
        .expect("submit 2");
    assert_eq!(cmd2["command_id"], ID_2);
}

#[test]
fn cut_in_middle_of_replay_twice_settles_nothing_until_replay_done() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();

    let cfg = Config::dev(socket);
    let gw_thread = std::thread::spawn(move || TestGateway::start(cfg));
    let mut c1 = accept_conn(&listener, Duration::from_secs(5));
    c1.send_raw(&hello_line(&good, RUN_A)).unwrap();
    let ext = |id: &str| EngineMessage::ExternalOrder {
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        order_id: id.into(),
        venue_order_id: Some(format!("V-{id}")),
        owner: Owner::External,
        side: Side::Buy,
        order_type: "limit".into(),
        quantity: "1".into(),
        filled_qty: "0".into(),
        price: Some("99.00".into()),
        trigger_price: None,
        state: ExternalOrderState::Working,
        reduce_only: false,
        cancel: None,
        ts_event: 10,
    };
    c1.send(&ext("E1"));
    c1.send(&ext("E2"));
    c1.send_raw(&replay_done_line()).unwrap();
    let gw = gw_thread.join().unwrap();

    assert_eq!(
        http(gw.addr, "GET", SIM_EXTERNAL, "dev-alice", None).1["external_orders"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    c1.close();
    wait_until(Duration::from_secs(2), "external orders unknown", || {
        let (_, body) = http(gw.addr, "GET", SIM_EXTERNAL, "dev-alice", None);
        body["external_orders"]
            .as_array()
            .is_some_and(|a| a.len() == 2 && a.iter().all(|o| o["state"] == "unknown"))
    });

    // Cut twice mid-replay before replay_done: nothing may be settled (E2 stays listed as unknown).
    for _ in 0..2 {
        let mut c = accept_conn(&listener, Duration::from_secs(3));
        c.send_raw(&hello_line(&good, RUN_A)).unwrap();
        c.send(&ext("E1"));
        // Even a pong or other line must NOT finish replay before replay_done.
        c.send(&EngineMessage::Pong { nonce: 1 });
        std::thread::sleep(Duration::from_millis(50));
        c.close();
        wait_until(Duration::from_secs(2), "E1 returns to unknown", || {
            let (_, body) = http(gw.addr, "GET", SIM_EXTERNAL, "dev-alice", None);
            body["external_orders"]
                .as_array()
                .is_some_and(|a| a.len() == 2 && a.iter().all(|o| o["state"] == "unknown"))
        });
    }

    // Third replay completes with replay_done: E1 is working, E2 leaves the list.
    let mut c4 = accept_conn(&listener, Duration::from_secs(3));
    c4.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c4.send(&ext("E1"));
    c4.send_raw(&replay_done_line()).unwrap();
    wait_until(Duration::from_secs(2), "external orders settled", || {
        let (_, body) = http(gw.addr, "GET", SIM_EXTERNAL, "dev-alice", None);
        body["external_orders"]
            .as_array()
            .is_some_and(|a| a.len() == 1 && a[0]["order_id"] == "E1" && a[0]["state"] == "working")
    });
}

#[test]
fn commands_and_panic_close_during_replay() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();

    let cfg = Config::dev(socket);
    let gw_thread = std::thread::spawn(move || TestGateway::start(cfg));
    let mut c1 = accept_conn(&listener, Duration::from_secs(5));
    c1.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c1.send_raw(&replay_done_line()).unwrap();
    let gw = gw_thread.join().unwrap();

    // Lose link and reconnect, holding before replay_done.
    c1.close();
    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_A)).unwrap();
    // Wait until Gateway has processed hello and entered Replaying (link is still unknown).
    std::thread::sleep(Duration::from_millis(50));

    // Ordinary command during replay is refused with 503.
    let (status, body) = submit(gw.addr, ID_1, "99.75");
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (503, Some("engine_unavailable")),
        "{body}"
    );
    assert!(c2.commands.try_recv().is_err());

    // Panic close during replay whose link is lost while waiting -> 503 and nothing sent.
    let addr = gw.addr;
    let clx_lost = std::thread::spawn(move || panic_close(addr, ID_2));
    std::thread::sleep(Duration::from_millis(50));
    assert!(
        c2.commands.try_recv().is_err(),
        "panic_close must wait for replay_done"
    );
    c2.close();
    let (status, body) = clx_lost.join().unwrap();
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (503, Some("engine_unavailable")),
        "panic_close lost during replay must return 503: {body}"
    );

    // Next reconnect: panic close arrives during replay, waits for replay_done, and is sent once.
    let mut c3 = accept_conn(&listener, Duration::from_secs(3));
    c3.send_raw(&hello_line(&good, RUN_A)).unwrap();
    std::thread::sleep(Duration::from_millis(50));
    let clx_ok = std::thread::spawn(move || panic_close(addr, ID_3));
    std::thread::sleep(Duration::from_millis(50));
    assert!(
        c3.commands.try_recv().is_err(),
        "panic_close must not be sent before replay_done"
    );
    c3.send_raw(&replay_done_line()).unwrap();
    let forwarded = c3
        .commands
        .recv_timeout(Duration::from_secs(2))
        .expect("panic_close sent after replay_done");
    assert_eq!(forwarded["type"], "panic_close");
    assert_eq!(forwarded["command_id"], ID_3);
    c3.send(&EngineMessage::ClxSummary {
        command_id: ID_3.into(),
        results: vec![],
        incomplete_accounts: vec![],
        last: true,
    });
    let (status, body) = clx_ok.join().unwrap();
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["complete"], true);
    assert!(
        c3.commands.try_recv().is_err(),
        "panic_close must be sent only once"
    );
    let _ = ClxOutcome::Canceled;
}

#[test]
fn busy_first_then_matching_hello_connects() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();

    let cfg = Config::dev(socket);
    let gw_thread = std::thread::spawn(move || TestGateway::start(cfg));
    for _ in 0..2 {
        let mut c = accept_conn(&listener, Duration::from_secs(5));
        c.send(&EngineMessage::Error {
            command_id: None,
            code: ErrorCode::Busy,
            message: "another gateway is connected".into(),
        });
        c.close();
    }
    let mut ok_conn = accept_conn(&listener, Duration::from_secs(5));
    ok_conn.send_raw(&hello_line(&good, RUN_A)).unwrap();
    ok_conn.send_raw(&replay_done_line()).unwrap();

    let gw = gw_thread.join().unwrap();
    let (status, _) = submit(gw.addr, ID_1, "99.75");
    assert_eq!(status, 202);
    assert_eq!(
        ok_conn
            .commands
            .recv_timeout(Duration::from_secs(2))
            .unwrap()["command_id"],
        ID_1
    );
}

#[tokio::test]
async fn dropping_gateway_stops_its_link_tasks() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();

    let mut cfg = Config::dev(socket);
    cfg.timing = LinkTiming {
        connect_timeout: Duration::from_secs(5),
        hello_timeout: Duration::from_millis(200),
        retry_interval: Duration::from_millis(20),
        ping_interval: Duration::from_secs(60),
        idle_timeout: Duration::from_secs(60),
    };

    let build_task = tokio::spawn(tickbrew_gateway::build(cfg));
    let (stream, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
        .await
        .expect("gateway connects")
        .unwrap();
    let std_stream = stream.into_std().unwrap();
    std_stream.set_nonblocking(false).unwrap();
    let mut c1 = FakeConn::from_stream(std_stream);
    c1.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c1.send_raw(&replay_done_line()).unwrap();
    let router = build_task.await.unwrap().unwrap();

    // Drop the Gateway while the Tokio runtime stays alive.
    drop(router);

    // Dropping the Gateway must stop its owner/reader/writer/pinger tasks and close the socket promptly.
    let closed =
        tokio::task::spawn_blocking(move || c1.closed.recv_timeout(Duration::from_secs(1)))
            .await
            .unwrap();
    assert!(
        closed.is_ok(),
        "gateway must close engine socket on drop while runtime is still alive"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(200), listener.accept())
            .await
            .is_err(),
        "dropped gateway must not reconnect"
    );
    let _ = (
        LinkState::Current,
        PathBuf::new(),
        AtomicUsize::new(0),
        Mutex::new(()),
        ID_4,
        SIM_LINK,
    );
}

#[test]
fn hello_that_stops_matching_refuses_until_it_matches_again() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();
    let mut bad = good.clone();
    bad.instruments[0].tick_size = "0.5".into();

    let cfg = Config::dev(socket);
    let gw_thread = std::thread::spawn(move || TestGateway::start(cfg));
    let mut c1 = accept_conn(&listener, Duration::from_secs(5));
    c1.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c1.send_raw(&replay_done_line()).unwrap();
    let gw = gw_thread.join().unwrap();

    // First link is live: order works.
    assert_eq!(submit(gw.addr, ID_1, "99.75").0, 202);
    assert_eq!(
        c1.commands.recv_timeout(Duration::from_secs(2)).unwrap()["command_id"],
        ID_1
    );

    // Cut link, then answer with mismatching hello twice.
    c1.close();
    for _ in 0..2 {
        let mut c = accept_conn(&listener, Duration::from_secs(3));
        c.send_raw(&hello_line(&bad, RUN_B)).unwrap();
        c.closed
            .recv_timeout(Duration::from_secs(2))
            .expect("mismatching hello closed");
        let (status, body) = submit(gw.addr, ID_2, "99.75");
        assert_eq!(
            (status, body["error"]["code"].as_str()),
            (503, Some("engine_unavailable")),
            "{body}"
        );
        assert!(c.commands.try_recv().is_err());
    }

    // Matching hello again -> Gateway asks about unknown ID_1, then commands succeed.
    let mut c4 = accept_conn(&listener, Duration::from_secs(3));
    c4.send_raw(&hello_line(&good, RUN_B)).unwrap();
    c4.send_raw(&replay_done_line()).unwrap();
    let q = c4
        .commands
        .recv_timeout(Duration::from_secs(2))
        .expect("query_command for unknown ID_1");
    assert_eq!(q["type"], "query_command");
    assert_eq!(q["command_id"], ID_1);
    c4.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: tickbrew_proto::CommandState::NotReceived,
        code: None,
        message: None,
    });
    wait_until(Duration::from_secs(2), "submit after match", || {
        submit(gw.addr, ID_2, "99.75").0 == 202
    });
    assert_eq!(
        c4.commands.recv_timeout(Duration::from_secs(2)).unwrap()["command_id"],
        ID_2
    );
}

/// Proves that after `idle_timeout` declares loss, the Gateway closes the old socket (even when
/// the engine keeps its end open), so a line written on that socket afterwards cannot deliver a
/// balance update.
#[test]
fn idle_link_is_closed_when_loss_is_declared() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();

    let cfg = Config::dev(socket);
    let gw_thread = std::thread::spawn(move || TestGateway::start(cfg));
    let mut c1 = accept_conn(&listener, Duration::from_secs(5));
    c1.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c1.send_raw(&replay_done_line()).unwrap();
    let gw = gw_thread.join().unwrap();

    // Place order 1 and accept it.
    assert_eq!(submit(gw.addr, ID_1, "99.75").0, 202);
    let _ = c1.commands.recv_timeout(Duration::from_secs(2)).unwrap();
    c1.send(&EngineMessage::OrderEvent {
        account: "SIM-001".into(),
        command_id: ID_1.into(),
        cause_command_id: None,
        client_order_id: "O-1".into(),
        venue_order_id: Some("V-1".into()),
        symbol: "SYN".into(),
        event: OrderEventKind::Accepted,
        status: OrderStatus::Accepted,
        quantity: Some("1".into()),
        price: Some("99.75".into()),
        trigger_price: None,
        last_px: None,
        last_qty: None,
        trade_id: None,
        position_id: None,
        filled_qty: Some("0".into()),
        leaves_qty: Some("1".into()),
        avg_px: None,
        reason: None,
        closes_position: None,
        custody: tickbrew_proto::Custody::Venue,
        ts_event: 100,
        ts_init: 100,
    });
    wait_until(Duration::from_secs(2), "order 1 accepted", || {
        http(
            gw.addr,
            "GET",
            &format!("{SIM_ORDERS}/{ID_1}"),
            "dev-alice",
            None,
        )
        .1["order"]["state"]
            == "accepted"
    });

    // Stay silent until idle_timeout declares loss (do NOT close c1 from the engine side!).
    wait_until(
        Duration::from_secs(2),
        "order 1 unknown on idle timeout",
        || {
            http(
                gw.addr,
                "GET",
                &format!("{SIM_ORDERS}/{ID_1}"),
                "dev-alice",
                None,
            )
            .1["order"]["state"]
                == "unknown"
        },
    );

    // Writing on the old socket after idle loss cannot deliver an update because the Gateway
    // already closed its end of the socket.
    let stale_balance = encode_engine(&EngineMessage::AccountBalance {
        account: "SIM-001".into(),
        currency: "USD".into(),
        balance: "999999.00".into(),
        ts_event: 999,
    })
    .unwrap();
    let _ = c1.send_raw(&stale_balance);
    std::thread::sleep(Duration::from_millis(80));
    assert_eq!(
        http(
            gw.addr,
            "GET",
            &format!("{SIM_ACCOUNT}/balance"),
            "dev-alice",
            None
        )
        .0,
        404,
        "writing to the closed old socket after loss must not deliver a balance"
    );
    c1.closed
        .recv_timeout(Duration::from_secs(2))
        .expect("old socket closed when loss was declared");
}

#[test]
fn silent_engine_after_accepting_retries_until_engine_speaks() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();

    // First connection: engine accepts and stays completely silent past hello_timeout.
    let cfg = Config::dev(socket);
    let gw_thread = std::thread::spawn(move || TestGateway::start(cfg));
    let silent1 = accept_conn(&listener, Duration::from_secs(5));
    // Gateway must time out waiting for hello, close the silent socket, and reconnect.
    silent1
        .closed
        .recv_timeout(Duration::from_secs(2))
        .expect("gateway closed silent connection");
    let mut c2 = accept_conn(&listener, Duration::from_secs(5));
    c2.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c2.send_raw(&replay_done_line()).unwrap();
    let gw = gw_thread.join().unwrap();
    assert_eq!(submit(gw.addr, ID_1, "99.75").0, 202);
    assert_eq!(
        c2.commands.recv_timeout(Duration::from_secs(2)).unwrap()["command_id"],
        ID_1
    );

    // Also test a silent engine on reconnect after losing a live link.
    c2.close();
    let silent2 = accept_conn(&listener, Duration::from_secs(3));
    silent2
        .closed
        .recv_timeout(Duration::from_secs(2))
        .expect("gateway closed silent reconnect");
    let mut c3 = accept_conn(&listener, Duration::from_secs(3));
    c3.send_raw(&hello_line(&good, RUN_B)).unwrap();
    c3.send_raw(&replay_done_line()).unwrap();
    let q = c3
        .commands
        .recv_timeout(Duration::from_secs(2))
        .expect("query_command for unknown ID_1");
    assert_eq!(q["type"], "query_command");
    assert_eq!(q["command_id"], ID_1);
    c3.send(&EngineMessage::CommandStatus {
        command_id: ID_1.into(),
        account: "SIM-001".into(),
        state: tickbrew_proto::CommandState::NotReceived,
        code: None,
        message: None,
    });
    wait_until(
        Duration::from_secs(2),
        "submit after silent reconnect",
        || submit(gw.addr, ID_2, "99.50").0 == 202,
    );
    assert_eq!(
        c3.commands.recv_timeout(Duration::from_secs(2)).unwrap()["command_id"],
        ID_2
    );
}

fn send_panic_close_raw(addr: SocketAddr, id: &str) -> TcpStream {
    let mut stream = TcpStream::connect(addr).unwrap();
    let body = json!({"op": "panic_close", "command_id": id}).to_string();
    let request = format!(
        "POST {SIM_ACCOUNT} HTTP/1.1\r\nHost: x\r\nConnection: close\r\nAuthorization: Bearer dev-alice\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).unwrap();
    stream.flush().unwrap();
    stream
}

#[tokio::test]
async fn build_startup_errors_report_exact_cause() {
    let good = EngineConfig::dev();
    let short_timing = LinkTiming {
        connect_timeout: Duration::from_millis(160),
        hello_timeout: Duration::from_millis(100),
        retry_interval: Duration::from_millis(20),
        ping_interval: Duration::from_secs(60),
        idle_timeout: Duration::from_secs(60),
    };

    // 1. No connection ever made -> "never became connectable".
    {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("missing.sock");
        let mut cfg = Config::dev(socket);
        cfg.timing = short_timing;
        let err = tickbrew_gateway::build(cfg).await.unwrap_err();
        let full = format!("{err:#}");
        assert!(
            full.contains("never became connectable"),
            "missing socket must say never became connectable: {full}"
        );
    }

    // 2. One connection was made, then socket disappeared -> must NOT say "never became connectable".
    {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("vanish.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let socket_rm = socket.clone();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            drop(stream);
            drop(listener);
            let _ = std::fs::remove_file(&socket_rm);
        });
        let mut cfg = Config::dev(socket);
        cfg.timing = short_timing;
        let err = tickbrew_gateway::build(cfg).await.unwrap_err();
        server.await.unwrap();
        let full = format!("{err:#}");
        assert!(
            !full.contains("never became connectable"),
            "after a connection was made, error must not say never became connectable: {full}"
        );
    }

    // 3. Engine closes connection before replay_done -> "engine closed the connection before replay_done".
    {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("eof.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let hello = hello_line(&good, RUN_A);
        let server = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                use tokio::io::AsyncWriteExt;
                let _ = stream.write_all(format!("{hello}\n").as_bytes()).await;
                drop(stream);
            }
        });
        let mut cfg = Config::dev(socket);
        cfg.timing = short_timing;
        let err = tickbrew_gateway::build(cfg).await.unwrap_err();
        server.abort();
        let full = format!("{err:#}");
        assert!(
            full.contains("engine closed the connection before replay_done"),
            "EOF before replay_done must say engine closed the connection before replay_done: {full}"
        );
    }

    // 4. Time limit expires mid-replay while socket stays open -> must say timeout, not closed.
    {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("slow.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let hello = hello_line(&good, RUN_A);
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            use tokio::io::AsyncWriteExt;
            let _ = stream.write_all(format!("{hello}\n").as_bytes()).await;
            tokio::time::sleep(Duration::from_secs(5)).await;
            drop(stream);
        });
        let mut cfg = Config::dev(socket);
        cfg.timing = short_timing;
        let err = tickbrew_gateway::build(cfg).await.unwrap_err();
        server.abort();
        let full = format!("{err:#}");
        assert!(
            !full.contains("engine closed the connection before replay_done"),
            "timeout mid-replay must not say closed: {full}"
        );
        assert!(
            full.contains("replay_done")
                && (full.contains("timeout") || full.contains("timed out")),
            "timeout mid-replay must report timeout before replay_done: {full}"
        );
    }

    // 5. Oversized line mid-replay -> must say line exceeds limit, not closed or short hello wait.
    {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("long.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let hello = hello_line(&good, RUN_A);
        let server = tokio::spawn(async move {
            let mut oversized = "a".repeat(tickbrew_proto::MAX_LINE_BYTES + 16);
            oversized.push('\n');
            while let Ok((mut stream, _)) = listener.accept().await {
                let hello = hello.clone();
                let oversized = oversized.clone();
                tokio::spawn(async move {
                    use tokio::io::AsyncWriteExt;
                    let _ = stream.write_all(format!("{hello}\n").as_bytes()).await;
                    let _ = stream.write_all(oversized.as_bytes()).await;
                    drop(stream);
                });
            }
        });
        let mut cfg = Config::dev(socket);
        cfg.timing = short_timing;
        let err = tickbrew_gateway::build(cfg).await.unwrap_err();
        server.abort();
        let full = format!("{err:#}");
        assert!(
            !full.contains("engine closed the connection before replay_done"),
            "oversized line must not say closed: {full}"
        );
        assert!(
            full.contains("exceeds"),
            "oversized line must report the line length limit: {full}"
        );
    }
}

#[test]
fn aborted_panic_close_during_replay_is_sent_once_on_replay_done() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();

    let cfg = Config::dev(socket);
    let gw_thread =
        std::thread::spawn(move || TestGateway::start_with_idle(cfg, Duration::from_secs(5)));
    let mut c1 = accept_conn(&listener, Duration::from_secs(5));
    c1.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c1.send_raw(&replay_done_line()).unwrap();
    let gw = gw_thread.join().unwrap();

    // Lose link and reconnect, holding in Replaying.
    c1.close();
    let mut c2 = accept_conn(&listener, Duration::from_secs(3));
    c2.send_raw(&hello_line(&good, RUN_A)).unwrap();
    std::thread::sleep(Duration::from_millis(40));

    // Send panic_close and wait until Gateway has reserved ID_1 while waiting.
    let client = send_panic_close_raw(gw.addr, ID_1);
    wait_until(
        Duration::from_secs(2),
        "ID_1 reserved while waiting",
        || panic_close(gw.addr, ID_1).0 == 409,
    );

    // Abort the HTTP client while the link is still replaying.
    let _ = client.shutdown(std::net::Shutdown::Both);
    drop(client);
    std::thread::sleep(Duration::from_millis(50));

    // command_id stays reserved while waiting, and nothing was sent yet.
    assert_eq!(
        panic_close(gw.addr, ID_1).0,
        409,
        "command_id must stay reserved after HTTP client aborts during replay"
    );
    assert!(
        c2.commands.try_recv().is_err(),
        "panic_close must not be sent before replay_done"
    );

    // Finish replay: engine must receive the panic_close exactly once.
    c2.send_raw(&replay_done_line()).unwrap();
    let forwarded = c2
        .commands
        .recv_timeout(Duration::from_secs(2))
        .expect("aborted panic_close must still be sent on replay_done");
    assert_eq!(forwarded["type"], "panic_close");
    assert_eq!(forwarded["command_id"], ID_1);
    c2.send(&EngineMessage::ClxSummary {
        command_id: ID_1.into(),
        results: vec![],
        incomplete_accounts: vec![],
        last: true,
    });

    // Next command proves ID_1 was sent once; repeating ID_1 returns the cached 200 without resending.
    assert_eq!(submit(gw.addr, ID_2, "99.75").0, 202);
    let next = c2
        .commands
        .recv_timeout(Duration::from_secs(2))
        .expect("follow-up submit");
    assert_eq!(next["command_id"], ID_2);
    let (status, body) = panic_close(gw.addr, ID_1);
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["complete"], true);
    assert!(c2.commands.try_recv().is_err());
}

#[test]
fn aborted_panic_close_lost_before_replay_done_sends_nothing_and_releases_id() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let good = EngineConfig::dev();

    let cfg = Config::dev(socket);
    let gw_thread =
        std::thread::spawn(move || TestGateway::start_with_idle(cfg, Duration::from_secs(5)));
    let mut c1 = accept_conn(&listener, Duration::from_secs(5));
    c1.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c1.send_raw(&replay_done_line()).unwrap();
    let gw = gw_thread.join().unwrap();

    // Lose link and reconnect, holding in Replaying.
    c1.close();
    let c2 = accept_conn(&listener, Duration::from_secs(3));
    let mut c2 = c2;
    c2.send_raw(&hello_line(&good, RUN_A)).unwrap();
    std::thread::sleep(Duration::from_millis(40));

    // Send panic_close, wait until it is waiting, then abort the HTTP client.
    let client = send_panic_close_raw(gw.addr, ID_1);
    wait_until(
        Duration::from_secs(2),
        "ID_1 reserved while waiting",
        || panic_close(gw.addr, ID_1).0 == 409,
    );
    let _ = client.shutdown(std::net::Shutdown::Both);
    drop(client);
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(
        panic_close(gw.addr, ID_1).0,
        409,
        "command_id must stay reserved while waiting after client aborts"
    );

    // Lose the link before replay_done: nothing may be sent and ID_1 must be released.
    let c2_commands = c2.commands;
    let _ = c2.writer.shutdown(std::net::Shutdown::Both);
    drop(c2.writer);

    let mut c3 = accept_conn(&listener, Duration::from_secs(3));
    c3.send_raw(&hello_line(&good, RUN_A)).unwrap();
    c3.send_raw(&replay_done_line()).unwrap();
    std::thread::sleep(Duration::from_millis(50));
    assert!(
        c2_commands.try_recv().is_err(),
        "aborted panic_close must not be sent on the lost link"
    );
    assert!(
        c3.commands.try_recv().is_err(),
        "aborted panic_close from lost replay must not be sent on next link"
    );

    // The same command_id can now be used again.
    let (status, body) = submit(gw.addr, ID_1, "99.75");
    assert_eq!(status, 202, "released command_id must be reusable: {body}");
    let forwarded = c3
        .commands
        .recv_timeout(Duration::from_secs(2))
        .expect("reused command_id forwarded");
    assert_eq!(forwarded["type"], "submit_order");
    assert_eq!(forwarded["command_id"], ID_1);
}
