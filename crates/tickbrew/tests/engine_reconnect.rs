//! Real-engine and WebSocket-watch tests for Gateway reconnection (R3: S3, S5).

mod common;

use std::{
    io::{Read, Write},
    net::{Shutdown, SocketAddr},
    os::unix::net::{UnixListener, UnixStream},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use common::{Frame, ID_A, ID_B, ID_C, SERIAL, Ws, http};
use serde_json::{Value, json};
use tickbrew_gateway::{config::Config, link::LinkTiming};
use tickbrew_proto::{EngineMessage, LinkState, config::EngineConfig, encode_engine};

struct KillOnDrop(Child);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A simple Unix-socket byte proxy that can sever the active connection and block/allow new ones.
struct SocketProxy {
    allow: Arc<AtomicBool>,
    active: Arc<Mutex<Vec<UnixStream>>>,
}

impl SocketProxy {
    fn start(listen_path: &Path, target_path: PathBuf) -> Self {
        let listener = UnixListener::bind(listen_path).unwrap();
        let allow = Arc::new(AtomicBool::new(true));
        let active: Arc<Mutex<Vec<UnixStream>>> = Arc::new(Mutex::new(Vec::new()));
        let allow_bg = Arc::clone(&allow);
        let active_bg = Arc::clone(&active);
        std::thread::spawn(move || {
            for client in listener.incoming().map_while(Result::ok) {
                if !allow_bg.load(Ordering::SeqCst) {
                    let _ = client.shutdown(Shutdown::Both);
                    continue;
                }
                let Ok(server) = UnixStream::connect(&target_path) else {
                    let _ = client.shutdown(Shutdown::Both);
                    continue;
                };
                {
                    let mut guard = active_bg.lock().unwrap();
                    guard.push(client.try_clone().unwrap());
                    guard.push(server.try_clone().unwrap());
                }
                let mut c_read = client.try_clone().unwrap();
                let mut s_write = server.try_clone().unwrap();
                let mut s_read = server;
                let mut c_write = client;
                std::thread::spawn(move || {
                    let mut buf = [0u8; 4096];
                    while let Ok(n) = c_read.read(&mut buf) {
                        if n == 0 || s_write.write_all(&buf[..n]).is_err() {
                            break;
                        }
                    }
                    let _ = s_write.shutdown(Shutdown::Both);
                });
                std::thread::spawn(move || {
                    let mut buf = [0u8; 4096];
                    while let Ok(n) = s_read.read(&mut buf) {
                        if n == 0 || c_write.write_all(&buf[..n]).is_err() {
                            break;
                        }
                    }
                    let _ = c_write.shutdown(Shutdown::Both);
                });
            }
        });
        Self { allow, active }
    }

    fn cut(&self) {
        self.allow.store(false, Ordering::SeqCst);
        let streams: Vec<_> = self.active.lock().unwrap().drain(..).collect();
        for s in streams {
            let _ = s.shutdown(Shutdown::Both);
        }
    }

    fn restore(&self) {
        self.allow.store(true, Ordering::SeqCst);
    }
}

fn start_in_process_gateway(config: Config) -> (SocketAddr, tokio::sync::oneshot::Sender<()>) {
    let (addr_tx, addr_rx) = mpsc::channel();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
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
    let addr = addr_rx.recv_timeout(Duration::from_secs(30)).unwrap();
    (addr, stop_tx)
}

fn wait_until(timeout: Duration, what: &str, mut pred: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while !pred() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn real_engine_link_cut_and_restored_with_orders_and_command_log_once() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let engine_sock = dir.path().join("engine.sock");
    let proxy_sock = dir.path().join("proxy.sock");
    let script = dir.path().join("script.txt");
    let cmd_log = dir.path().join("commands.ndjson");
    std::fs::write(&script, "100.00\n".repeat(2000)).unwrap();

    let _engine = KillOnDrop(
        Command::new(env!("CARGO_BIN_EXE_tickbrew"))
            .arg("engine")
            .arg("--socket")
            .arg(&engine_sock)
            .arg("--script")
            .arg(format!("SYN={}", script.display()))
            .args(["--interval-ms", "100"])
            .arg("--command-log")
            .arg(&cmd_log)
            .arg("--exit-on-stdin-eof")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    );
    wait_until(Duration::from_secs(60), "real engine socket", || {
        UnixStream::connect(&engine_sock).is_ok()
    });

    let proxy = SocketProxy::start(&proxy_sock, engine_sock);
    let mut cfg = Config::dev(proxy_sock);
    cfg.timing = LinkTiming {
        connect_timeout: Duration::from_secs(30),
        hello_timeout: Duration::from_secs(5),
        retry_interval: Duration::from_millis(50),
        ping_interval: Duration::from_secs(1),
        idle_timeout: Duration::from_secs(3),
    };
    let (addr, _stop) = start_in_process_gateway(cfg);

    let orders_path = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders";
    let link_path = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/link";
    let account_path = "adapter:/sim/TickBrew/sim/SIM-001";

    // Before loss: simulated account link is 404, open watch gets no initial message.
    assert_eq!(http(addr, "GET", link_path, Some("dev-alice"), None).0, 404);
    let mut link_ws = Ws::open(addr, link_path, "dev-alice").unwrap();
    assert!(matches!(
        link_ws.next(Duration::from_millis(100)),
        Frame::Timeout
    ));

    // Order A placed before cut.
    let body_a = json!({"op":"submit","command_id":ID_A,"instrument":"cfd/SYN","side":"buy","order_type":"limit","quantity":"1","price":"99.75"});
    assert_eq!(
        http(
            addr,
            "POST",
            orders_path,
            Some("dev-alice"),
            Some(&body_a.to_string())
        )
        .0,
        202
    );
    wait_until(Duration::from_secs(10), "order A accepted", || {
        http(
            addr,
            "GET",
            &format!("{orders_path}/{ID_A}"),
            Some("dev-alice"),
            None,
        )
        .1["order"]["state"]
            == "accepted"
    });

    // Cut the link between Gateway and real engine.
    proxy.cut();
    let lost_frame = link_ws.next_of_type("link", Duration::from_secs(5));
    assert_eq!(lost_frame["path"], account_path);
    assert_eq!(lost_frame["state"], "unknown");
    assert_eq!(lost_frame["connected"], false);

    wait_until(Duration::from_secs(5), "order A unknown", || {
        http(
            addr,
            "GET",
            &format!("{orders_path}/{ID_A}"),
            Some("dev-alice"),
            None,
        )
        .1["order"]["state"]
            == "unknown"
    });

    // While lost: new submit is 503 engine_unavailable and never reaches engine.
    let body_b = json!({"op":"submit","command_id":ID_B,"instrument":"cfd/SYN","side":"buy","order_type":"limit","quantity":"1","price":"99.50"});
    let (status, err) = http(
        addr,
        "POST",
        orders_path,
        Some("dev-alice"),
        Some(&body_b.to_string()),
    );
    assert_eq!(
        (status, err["error"]["code"].as_str()),
        (503, Some("engine_unavailable")),
        "{err}"
    );

    // Restore link to the SAME real engine.
    proxy.restore();

    // Open watch on simulated account receives the null-fields link frame taking back the loss.
    let cleared = link_ws.next_of_type("link", Duration::from_secs(10));
    assert_eq!(
        cleared,
        json!({
            "type": "link",
            "path": account_path,
            "state": null,
            "connected": null,
            "ts_event": null,
        })
    );
    // Read of simulated link is 404 again; new watch starts with no message.
    assert_eq!(http(addr, "GET", link_path, Some("dev-alice"), None).0, 404);
    let mut new_ws = Ws::open(addr, link_path, "dev-alice").unwrap();
    assert!(matches!(
        new_ws.next(Duration::from_millis(100)),
        Frame::Timeout
    ));

    // Order A left unknown via real engine replay.
    wait_until(Duration::from_secs(5), "order A restored", || {
        http(
            addr,
            "GET",
            &format!("{orders_path}/{ID_A}"),
            Some("dev-alice"),
            None,
        )
        .1["order"]["state"]
            == "accepted"
    });

    // Order C placed after reconnect succeeds.
    let body_c = json!({"op":"submit","command_id":ID_C,"instrument":"cfd/SYN","side":"buy","order_type":"limit","quantity":"1","price":"99.25"});
    assert_eq!(
        http(
            addr,
            "POST",
            orders_path,
            Some("dev-alice"),
            Some(&body_c.to_string())
        )
        .0,
        202
    );
    wait_until(Duration::from_secs(10), "order C accepted", || {
        http(
            addr,
            "GET",
            &format!("{orders_path}/{ID_C}"),
            Some("dev-alice"),
            None,
        )
        .1["order"]["state"]
            == "accepted"
    });

    // Real engine's command log shows ID_A once, ID_C once, and ID_B never.
    let log_text = std::fs::read_to_string(&cmd_log).unwrap();
    let logged_ids: Vec<String> = log_text
        .lines()
        .filter(|l| !l.trim().is_empty())
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter_map(|v| v["command_id"].as_str().map(str::to_owned))
        .collect();
    assert_eq!(
        logged_ids.iter().filter(|id| id.as_str() == ID_A).count(),
        1,
        "ID_A must appear once: {logged_ids:?}"
    );
    assert_eq!(
        logged_ids.iter().filter(|id| id.as_str() == ID_C).count(),
        1,
        "ID_C must appear once: {logged_ids:?}"
    );
    assert_eq!(
        logged_ids.iter().filter(|id| id.as_str() == ID_B).count(),
        0,
        "refused ID_B must not appear: {logged_ids:?}"
    );
}

#[test]
fn open_watches_of_simulated_and_ctrader_links_through_loss_replay_and_return() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("fake.sock");
    let listener = UnixListener::bind(&socket).unwrap();

    let mut cfg = Config::dev(socket.clone());
    // Add a cTrader account owner (announced by the fake engine in hello).
    cfg.accounts
        .push(tickbrew_gateway::adapter::Account::owner_only(
            "CT-1", "alice",
        ));
    cfg.timing = LinkTiming {
        connect_timeout: Duration::from_secs(5),
        hello_timeout: Duration::from_secs(5),
        retry_interval: Duration::from_millis(20),
        ping_interval: Duration::from_secs(60),
        idle_timeout: Duration::from_secs(60),
    };

    let ct_account = tickbrew_proto::AccountInfo {
        account: "CT-1".into(),
        adapter: "cTrader".into(),
        broker: "Demo".into(),
        environment: "demo".into(),
        number: "42".into(),
        oms: "hedging".into(),
        currency: "USD".into(),
    };
    let hello = encode_engine(&EngineMessage::Hello {
        engine: "fake".into(),
        version: "0".into(),
        nautilus: "0".into(),
        run_id: "11111111-1111-4111-8111-111111111111".into(),
        accounts: EngineConfig::dev().account_infos(),
        instruments: EngineConfig::dev().instrument_infos(),
    })
    .unwrap();
    let ct_announce = encode_engine(&EngineMessage::AccountUpdate {
        account: ct_account,
        instruments: vec![],
    })
    .unwrap();
    let replay_done = encode_engine(&EngineMessage::ReplayDone).unwrap();

    listener.set_nonblocking(true).unwrap();
    let accept_next = || {
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            match listener.accept() {
                Ok((stream, _)) => {
                    stream.set_nonblocking(false).unwrap();
                    return stream;
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(Instant::now() < deadline, "timed out waiting for reconnect");
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(e) => panic!("accept failed: {e}"),
            }
        }
    };

    let gw_thread = std::thread::spawn(move || start_in_process_gateway(cfg));
    let mut s1 = accept_next();
    writeln!(s1, "{hello}").unwrap();
    writeln!(s1, "{ct_announce}").unwrap();
    writeln!(
        s1,
        "{}",
        encode_engine(&EngineMessage::AccountLink {
            account: "CT-1".into(),
            state: LinkState::Current,
            connected: true,
            ts_event: 100,
        })
        .unwrap()
    )
    .unwrap();
    writeln!(s1, "{replay_done}").unwrap();
    s1.flush().unwrap();

    let (addr, _stop) = gw_thread.join().unwrap();

    let sim_base = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001";
    let ct_base = "/v1/ns/adapter/cTrader/Demo/demo/42";
    let sim_path = "adapter:/sim/TickBrew/sim/SIM-001";
    let ct_path = "adapter:/cTrader/Demo/demo/42";

    let mut sim_ws = Ws::open(addr, &format!("{sim_base}/link"), "dev-alice").unwrap();
    let mut ct_ws = Ws::open(addr, &format!("{ct_base}/link"), "dev-alice").unwrap();
    assert_eq!(
        ct_ws.next_of_type("link", Duration::from_secs(2)),
        json!({"type":"link","path":ct_path,"state":"current","connected":true,"ts_event":100})
    );
    assert!(matches!(
        sim_ws.next(Duration::from_millis(80)),
        Frame::Timeout
    ));

    // Cut connection 1 -> both watches receive unknown.
    let _ = s1.shutdown(Shutdown::Both);
    drop(s1);
    let sim_lost = sim_ws.next_of_type("link", Duration::from_secs(2));
    assert_eq!(sim_lost["state"], "unknown");
    assert_eq!(sim_lost["connected"], false);
    let ct_lost = ct_ws.next_of_type("link", Duration::from_secs(2));
    assert_eq!(
        ct_lost,
        json!({"type":"link","path":ct_path,"state":"unknown","connected":false,"ts_event":100})
    );

    // Reconnect and send hello + CT-1 account & link, holding BEFORE replay_done.
    let mut s2 = accept_next();
    writeln!(s2, "{hello}").unwrap();
    writeln!(s2, "{ct_announce}").unwrap();
    writeln!(
        s2,
        "{}",
        encode_engine(&EngineMessage::AccountLink {
            account: "CT-1".into(),
            state: LinkState::Current,
            connected: true,
            ts_event: 200,
        })
        .unwrap()
    )
    .unwrap();
    s2.flush().unwrap();

    // During replay: NEITHER watch receives an update yet, and reads still show unknown!
    assert!(
        matches!(ct_ws.next(Duration::from_millis(120)), Frame::Timeout),
        "cTrader link must stay unknown until replay_done"
    );
    assert!(
        matches!(sim_ws.next(Duration::from_millis(80)), Frame::Timeout),
        "simulated link must stay unknown until replay_done"
    );
    assert_eq!(
        http(
            addr,
            "GET",
            &format!("{ct_base}/link"),
            Some("dev-alice"),
            None
        )
        .1["state"],
        "unknown"
    );
    assert_eq!(
        http(
            addr,
            "GET",
            &format!("{sim_base}/link"),
            Some("dev-alice"),
            None
        )
        .1["state"],
        "unknown"
    );
    assert_eq!(
        http(addr, "GET", sim_base, Some("dev-alice"), None).1["link"]["state"],
        "unknown"
    );

    // Send replay_done -> both watches take back the loss!
    writeln!(s2, "{replay_done}").unwrap();
    s2.flush().unwrap();

    assert_eq!(
        ct_ws.next_of_type("link", Duration::from_secs(2)),
        json!({"type":"link","path":ct_path,"state":"current","connected":true,"ts_event":200})
    );
    assert_eq!(
        sim_ws.next_of_type("link", Duration::from_secs(2)),
        json!({"type":"link","path":sim_path,"state":null,"connected":null,"ts_event":null})
    );
    // Simulated account GET /link is 404, account body omits "link", new watch starts empty.
    assert_eq!(
        http(
            addr,
            "GET",
            &format!("{sim_base}/link"),
            Some("dev-alice"),
            None
        )
        .0,
        404
    );
    assert!(
        http(addr, "GET", sim_base, Some("dev-alice"), None)
            .1
            .get("link")
            .is_none()
    );
    let mut sim_new = Ws::open(addr, &format!("{sim_base}/link"), "dev-alice").unwrap();
    assert!(matches!(
        sim_new.next(Duration::from_millis(80)),
        Frame::Timeout
    ));
    // cTrader account GET /link and account body carry the new link.
    assert_eq!(
        http(
            addr,
            "GET",
            &format!("{ct_base}/link"),
            Some("dev-alice"),
            None
        )
        .1,
        json!({"path":ct_path,"state":"current","connected":true,"ts_event":200})
    );
    assert_eq!(
        http(addr, "GET", ct_base, Some("dev-alice"), None).1["link"],
        json!({"state":"current","connected":true,"ts_event":200})
    );
}
