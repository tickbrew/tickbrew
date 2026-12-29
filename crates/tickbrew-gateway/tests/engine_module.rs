//! Gateway `engine:/` module, administration permissions, and supervised peer PID enforcement.

use std::{
    io::{Read, Write},
    net::SocketAddr,
    os::unix::net::UnixListener,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use serde_json::{Value, json};
use tickbrew_gateway::{
    config::{Config, User},
    engine_process::{self, EngineExit, EngineProcess, EngineProcessState, StartRefused},
    link::LinkTiming,
};
use tickbrew_proto::{EngineMessage, config::EngineConfig, encode_engine};

const RUN_1: &str = "11111111-1111-4111-8111-111111111111";

fn hello_and_done(config: &EngineConfig) -> String {
    let hello = encode_engine(&EngineMessage::Hello {
        engine: "fake".into(),
        version: "0".into(),
        nautilus: "0".into(),
        run_id: RUN_1.into(),
        accounts: config.account_infos(),
        instruments: config.instrument_infos(),
        outlives: None,
        started_at: None,
        config_digest: None,
    })
    .unwrap();
    let done = encode_engine(&EngineMessage::ReplayDone).unwrap();
    format!("{hello}\n{done}\n")
}

fn spawn_fake_engine(socket: &std::path::Path, config: &EngineConfig) {
    let listener = UnixListener::bind(socket).unwrap();
    let greeting = hello_and_done(config);
    std::thread::spawn(move || {
        for stream in listener.incoming().map_while(Result::ok) {
            let greeting = greeting.clone();
            std::thread::spawn(move || {
                let mut writer = stream.try_clone().unwrap();
                let _ = writer.write_all(greeting.as_bytes());
                let mut buf = [0u8; 256];
                while let Ok(n) = (&stream).read(&mut buf) {
                    if n == 0 {
                        break;
                    }
                }
            });
        }
    });
}

async fn http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Option<&str>,
) -> (u16, Value) {
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut request = format!("{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n");
    if let Some(t) = token {
        request += &format!("Authorization: Bearer {t}\r\n");
    }
    if let Some(b) = body {
        request += &format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n",
            b.len()
        );
    }
    request += "\r\n";
    request += body.unwrap_or("");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut raw = String::new();
    tokio::time::timeout(Duration::from_secs(10), stream.read_to_string(&mut raw))
        .await
        .expect("http response timeout")
        .unwrap();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap();
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (
        status,
        serde_json::from_str(body.trim()).unwrap_or(Value::Null),
    )
}

fn fast_timing() -> LinkTiming {
    LinkTiming {
        connect_timeout: Duration::from_secs(5),
        hello_timeout: Duration::from_secs(2),
        retry_interval: Duration::from_millis(25),
        ping_interval: Duration::from_secs(60),
        idle_timeout: Duration::from_secs(60),
    }
}

fn dev_config_with_ops_and_viewer(socket: std::path::PathBuf) -> Config {
    let mut config = Config::dev(socket);
    config.timing = fast_timing();
    config.users.push(User {
        name: "ops".into(),
        token: "dev-ops".into(),
        settings: Default::default(),
    });
    config.users.push(User {
        name: "viewer".into(),
        token: "dev-viewer".into(),
        settings: Default::default(),
    });
    config.administrators = vec!["ops".into()];
    config
}

#[tokio::test]
async fn engine_read_permissions_start_refusals_and_sanitization() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let mut config = dev_config_with_ops_and_viewer(socket.clone());
    spawn_fake_engine(&socket, &config.engine);

    let (mut sup, control) = engine_process::channel(EngineProcess {
        state: EngineProcessState::Running,
        cause: None,
        exits: Vec::new(),
        next_start_at: None,
        pid: Some(std::process::id()),
    });
    config.engine_process = control;

    let router = tickbrew_gateway::build(config).await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = tickbrew_gateway::serve(listener, router).await;
    });

    // Unauthenticated read is 401.
    let (status, _) = http(addr, "GET", "/v1/ns/engine", None, None).await;
    assert_eq!(status, 401);

    // User without any account rights can read engine:/ and sees can_start: false, no cause, no pid.
    let (status, body) = http(addr, "GET", "/v1/ns/engine", Some("dev-viewer"), None).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["path"], "engine:/");
    assert_eq!(body["state"], "running");
    assert!(
        body.get("cause").is_none(),
        "cause must be absent when none: {body}"
    );
    assert_eq!(body["exits"], json!([]));
    assert!(body["next_start_at"].is_null());
    assert_eq!(body["can_start"], false);
    assert!(body.get("pid").is_none(), "pid must never leak: {body}");

    // Trailing slash (engine/) resolves to engine:/.
    let (status, body) = http(addr, "GET", "/v1/ns/engine/", Some("dev-ops"), None).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["path"], "engine:/");
    assert_eq!(body["can_start"], true);

    // Unknown subpath under engine:/ is 404.
    let (status, _) = http(addr, "GET", "/v1/ns/engine/extra", Some("dev-ops"), None).await;
    assert_eq!(status, 404);

    // Non-administrator (even account owner alice who has execute on SIM-001) gets 403,
    // including with an invalid body, malformed JSON, or grant op.
    for (token, payload) in [
        ("dev-viewer", r#"{"op":"start"}"#),
        ("dev-viewer", "not-json-at-all"),
        ("dev-alice", r#"{"op":"start"}"#),
        (
            "dev-alice",
            r#"{"op":"grant","user":"bob","rights":["read"]}"#,
        ),
        ("dev-alice", "{broken"),
    ] {
        let (status, body) = http(addr, "POST", "/v1/ns/engine", Some(token), Some(payload)).await;
        assert_eq!(status, 403, "token={token} payload={payload}: {body}");
        assert_eq!(body["error"]["code"], "forbidden");
    }

    // Administrator has no right over another user's account.
    let (status, _) = http(
        addr,
        "GET",
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001",
        Some("dev-ops"),
        None,
    )
    .await;
    assert_eq!(status, 403);

    // Administrator cannot create a grant on engine:/ or pass unknown ops / extra fields.
    let (status, body) = http(
        addr,
        "POST",
        "/v1/ns/engine",
        Some("dev-ops"),
        Some(r#"{"op":"grant","user":"bob","rights":["read"]}"#),
    )
    .await;
    assert_eq!(status, 400, "{body}");

    for bad in [
        r#"{"op":"stop"}"#,
        r#"{"op":"start","extra":1}"#,
        r#"{"op":"start","command_id":"11111111-1111-4111-8111-111111111111"}"#,
    ] {
        let (status, body) = http(addr, "POST", "/v1/ns/engine", Some("dev-ops"), Some(bad)).await;
        assert_eq!(status, 400, "bad={bad}: {body}");
        assert_eq!(body["error"]["code"], "invalid");
    }

    // Supervisor task handles start requests: refuses when running, accepts when stopped.
    let sup_state = sup.state.clone();
    let sup_task = tokio::spawn(async move {
        while let Some(req) = sup.requests.recv().await {
            let cur = sup_state.borrow().clone();
            match cur.state {
                EngineProcessState::Stopped => {
                    let _ = sup_state.send_replace(EngineProcess {
                        state: EngineProcessState::Starting,
                        cause: None,
                        exits: Vec::new(),
                        next_start_at: None,
                        pid: Some(std::process::id()),
                    });
                    req.respond(Ok(()));
                }
                EngineProcessState::Running => {
                    req.respond(Err(StartRefused::new("engine is already running")));
                }
                EngineProcessState::Starting => {
                    req.respond(Err(StartRefused::new("engine is already starting")));
                }
                EngineProcessState::External => {
                    req.respond(Err(StartRefused::new("engine is external")));
                }
            }
        }
    });

    // While running: 409 conflict with named refusal.
    let (status, body) = http(
        addr,
        "POST",
        "/v1/ns/engine",
        Some("dev-ops"),
        Some(r#"{"op":"start"}"#),
    )
    .await;
    assert_eq!(status, 409, "{body}");
    assert_eq!(body["error"]["code"], "conflict");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("running"),
        "{body}"
    );

    // Transition to stopped with exits and a cause.
    let _ = sup.state.send_replace(EngineProcess {
        state: EngineProcessState::Stopped,
        cause: Some("engine exited with configuration error (exit 2)".into()),
        exits: vec![
            EngineExit::signaled(1_765_000_000_000_000_000, 9),
            EngineExit::signaled(1_765_000_002_000_000_000, 9),
            EngineExit::signaled(1_765_000_008_000_000_000, 9),
            EngineExit::signaled(1_765_000_038_000_000_000, 9),
        ],
        next_start_at: None,
        pid: None,
    });
    let (status, body) = http(addr, "GET", "/v1/ns/engine", Some("dev-ops"), None).await;
    assert_eq!(status, 200);
    assert_eq!(body["state"], "stopped");
    assert_eq!(
        body["cause"],
        "engine exited with configuration error (exit 2)"
    );
    assert_eq!(body["exits"].as_array().unwrap().len(), 4);

    // Start by administrator clears exits and returns starting.
    let (status, body) = http(
        addr,
        "POST",
        "/v1/ns/engine",
        Some("dev-ops"),
        Some(r#"{"op":"start"}"#),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["path"], "engine:/");
    assert_eq!(body["state"], "starting");
    assert_eq!(body["exits"], json!([]));
    assert!(body.get("cause").is_none(), "{body}");

    // Starting again while starting is 409.
    let (status, body) = http(
        addr,
        "POST",
        "/v1/ns/engine",
        Some("dev-ops"),
        Some(r#"{"op":"start"}"#),
    )
    .await;
    assert_eq!(status, 409, "{body}");
    assert_eq!(body["error"]["code"], "conflict");

    sup_task.abort();
    server.abort();
}

#[tokio::test]
async fn external_engine_reports_external_and_refuses_start_with_409() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let config = dev_config_with_ops_and_viewer(socket.clone());
    spawn_fake_engine(&socket, &config.engine);

    let router = tickbrew_gateway::build(config).await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = tickbrew_gateway::serve(listener, router).await;
    });

    let (status, body) = http(addr, "GET", "/v1/ns/engine", Some("dev-ops"), None).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["path"], "engine:/");
    assert_eq!(body["state"], "external");
    assert!(body.get("cause").is_none(), "{body}");
    assert_eq!(body["can_start"], true);

    let (status, body) = http(
        addr,
        "POST",
        "/v1/ns/engine",
        Some("dev-ops"),
        Some(r#"{"op":"start"}"#),
    )
    .await;
    assert_eq!(status, 409, "{body}");
    assert_eq!(body["error"]["code"], "conflict");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("external"),
        "{body}"
    );

    server.abort();
}

#[tokio::test]
async fn supervised_link_rejects_foreign_peer_pid_and_sends_zero_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();

    let mut config = Config::dev(socket.clone());
    config.timing = LinkTiming {
        connect_timeout: Duration::from_millis(350),
        hello_timeout: Duration::from_millis(200),
        retry_interval: Duration::from_millis(30),
        ping_interval: Duration::from_millis(50),
        idle_timeout: Duration::from_secs(60),
    };
    let greeting = hello_and_done(&config.engine);

    // Supervised mode expecting a different PID (not our process id).
    let wrong_pid = std::process::id().wrapping_add(1).max(1);
    let (_sup, control) = engine_process::channel(EngineProcess {
        state: EngineProcessState::Starting,
        cause: None,
        exits: Vec::new(),
        next_start_at: None,
        pid: Some(wrong_pid),
    });
    config.engine_process = control;

    let bytes_received = Arc::new(AtomicUsize::new(0));
    let bytes_bg = Arc::clone(&bytes_received);
    let (accept_tx, accept_rx) = mpsc::channel();
    std::thread::spawn(move || {
        for stream in listener.incoming().map_while(Result::ok) {
            let _ = accept_tx.send(());
            let bytes_bg = Arc::clone(&bytes_bg);
            let greeting = greeting.clone();
            std::thread::spawn(move || {
                let mut writer = stream.try_clone().unwrap();
                let _ = writer.write_all(greeting.as_bytes());
                let mut buf = [0u8; 256];
                while let Ok(n) = (&stream).read(&mut buf) {
                    if n == 0 {
                        break;
                    }
                    bytes_bg.fetch_add(n, Ordering::SeqCst);
                }
            });
        }
    });

    // Startup must fail because the peer PID is foreign, and zero bytes may be sent to it.
    let err = tickbrew_gateway::build(config)
        .await
        .expect_err("supervised link must refuse foreign peer PID");
    assert!(
        format!("{err:#}").to_lowercase().contains("foreign")
            || format!("{err:#}").to_lowercase().contains("pid"),
        "expected foreign peer error, got: {err:#}"
    );
    assert!(
        accept_rx.recv_timeout(Duration::from_secs(1)).is_ok(),
        "link should have attempted to connect"
    );
    // Give any reader thread a brief moment to observe any stray bytes.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        bytes_received.load(Ordering::SeqCst),
        0,
        "no byte may ever be sent to a foreign engine"
    );
}

#[tokio::test]
async fn supervised_link_accepts_matching_peer_pid() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let mut config = dev_config_with_ops_and_viewer(socket.clone());
    spawn_fake_engine(&socket, &config.engine);

    let (_sup, control) = engine_process::channel(EngineProcess {
        state: EngineProcessState::Starting,
        cause: None,
        exits: Vec::new(),
        next_start_at: None,
        pid: Some(std::process::id()),
    });
    config.engine_process = control;

    // Matching PID succeeds.
    let _router = tickbrew_gateway::build(config).await.unwrap();
}

#[tokio::test]
async fn supervised_link_ignores_foreign_engine_during_wait_and_reconnects_to_new_child() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();

    let mut config = dev_config_with_ops_and_viewer(socket.clone());
    let greeting = hello_and_done(&config.engine);

    let (sup, control) = engine_process::channel(EngineProcess {
        state: EngineProcessState::Starting,
        cause: None,
        exits: Vec::new(),
        next_start_at: None,
        pid: Some(std::process::id()),
    });
    config.engine_process = control;

    let bytes_during_foreign = Arc::new(AtomicUsize::new(0));
    let foreign_phase = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (conn_tx, conn_rx) = mpsc::channel();
    {
        let bytes_bg = Arc::clone(&bytes_during_foreign);
        let foreign_bg = Arc::clone(&foreign_phase);
        let greeting = greeting.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming().map_while(Result::ok) {
                let bytes_bg = Arc::clone(&bytes_bg);
                let foreign_bg = Arc::clone(&foreign_bg);
                let greeting = greeting.clone();
                let (close_tx, close_rx) = mpsc::channel::<()>();
                let _ = conn_tx.send(close_tx);
                std::thread::spawn(move || {
                    let mut writer = stream.try_clone().unwrap();
                    let _ = writer.write_all(greeting.as_bytes());
                    let reader = stream.try_clone().unwrap();
                    let _ = reader.set_read_timeout(Some(Duration::from_millis(50)));
                    let mut buf = [0u8; 256];
                    let mut line_buf = Vec::new();
                    loop {
                        if close_rx.try_recv().is_ok() {
                            break;
                        }
                        match (&reader).read(&mut buf) {
                            Ok(0) => break,
                            Ok(n) => {
                                if foreign_bg.load(Ordering::SeqCst) {
                                    bytes_bg.fetch_add(n, Ordering::SeqCst);
                                } else {
                                    line_buf.extend_from_slice(&buf[..n]);
                                    while let Some(pos) = line_buf.iter().position(|&b| b == b'\n')
                                    {
                                        let line: Vec<u8> = line_buf.drain(..=pos).collect();
                                        if let Ok(v) = serde_json::from_slice::<Value>(&line)
                                            && v["type"] == "query_command"
                                            && let (Some(command_id), Some(account)) =
                                                (v["command_id"].as_str(), v["account"].as_str())
                                            && let Ok(reply) =
                                                encode_engine(&EngineMessage::CommandStatus {
                                                    command_id: command_id.into(),
                                                    account: account.into(),
                                                    state:
                                                        tickbrew_proto::CommandState::NotReceived,
                                                    code: None,
                                                    message: None,
                                                })
                                        {
                                            let _ =
                                                writer.write_all(format!("{reply}\n").as_bytes());
                                        }
                                    }
                                }
                            }
                            Err(_) => {}
                        }
                    }
                });
            }
        });
    }

    let router = tickbrew_gateway::build(config).await.unwrap();
    let listener_http = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener_http.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = tickbrew_gateway::serve(listener_http, router).await;
    });

    // Drop the first connection and enter the wait state (pid: None).
    let first_close = conn_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    let _ = sup.state.send_replace(EngineProcess {
        state: EngineProcessState::Starting,
        cause: None,
        exits: vec![EngineExit::signaled(1, 9)],
        next_start_at: Some(2),
        pid: None,
    });
    let _ = first_close.send(());

    // Wait for the Gateway to observe EOF on the first connection.
    let drop_deadline = Instant::now() + Duration::from_secs(2);
    let mut seq = 1u32;
    loop {
        let cmd_id = format!("0b9c3f2e-5d4a-4e1b-9c7a-{seq:012}");
        seq += 1;
        let payload = json!({
            "op": "submit",
            "command_id": cmd_id,
            "instrument": "cfd/SYN",
            "side": "buy",
            "order_type": "limit",
            "quantity": "1",
            "price": "99.75",
        })
        .to_string();
        let (status, _) = http(
            addr,
            "POST",
            "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders",
            Some("dev-alice"),
            Some(&payload),
        )
        .await;
        if status == 503 {
            break;
        }
        assert!(
            Instant::now() < drop_deadline,
            "Gateway did not observe first connection drop (last status {status})"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    foreign_phase.store(true, Ordering::SeqCst);

    // During the wait, our listener has PID != None: the Gateway must not stay connected or send bytes.
    let deadline = Instant::now() + Duration::from_millis(250);
    while Instant::now() < deadline {
        let cmd_id = format!("0b9c3f2e-5d4a-4e1b-9c7a-{seq:012}");
        seq += 1;
        let payload = json!({
            "op": "submit",
            "command_id": cmd_id,
            "instrument": "cfd/SYN",
            "side": "buy",
            "order_type": "limit",
            "quantity": "1",
            "price": "99.75",
        })
        .to_string();
        let (status, _) = http(
            addr,
            "POST",
            "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders",
            Some("dev-alice"),
            Some(&payload),
        )
        .await;
        assert_eq!(
            status, 503,
            "Gateway must stay unavailable while peer is foreign"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert_eq!(
        bytes_during_foreign.load(Ordering::SeqCst),
        0,
        "no byte may be sent to a foreign listener during wait"
    );

    // Publish the new child's PID: Gateway reconnects and accepts orders again.
    foreign_phase.store(false, Ordering::SeqCst);
    let _ = sup.state.send_replace(EngineProcess {
        state: EngineProcessState::Starting,
        cause: None,
        exits: vec![EngineExit::signaled(1, 9)],
        next_start_at: None,
        pid: Some(std::process::id()),
    });
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let cmd_id = format!("0b9c3f2e-5d4a-4e1b-9c7a-{seq:012}");
        seq += 1;
        let payload = json!({
            "op": "submit",
            "command_id": cmd_id,
            "instrument": "cfd/SYN",
            "side": "buy",
            "order_type": "limit",
            "quantity": "1",
            "price": "99.75",
        })
        .to_string();
        let (status, _) = http(
            addr,
            "POST",
            "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders",
            Some("dev-alice"),
            Some(&payload),
        )
        .await;
        if status == 202 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Gateway did not reconnect after new child pid published (last status {status})"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    server.abort();
}
