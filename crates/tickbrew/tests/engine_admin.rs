//! Black-box integration tests for `engine:/`, installation administration permissions,
//! supervised peer PID enforcement against a foreign engine, and `tickbrew engine-status` / `engine-start`.

#![cfg(target_os = "linux")]

mod common;

use std::{
    io::{Read, Write},
    os::unix::net::UnixListener,
    path::Path,
    process::{Child, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use common::*;
use serde_json::{Value, json};
use tickbrew_proto::{EngineMessage, config::EngineConfig, encode_engine};

const ADMIN_CONFIG: &str = r#"{
  "users":[
    {"name":"alice","token":"tok-alice"},
    {"name":"ops","token":"tok-ops"},
    {"name":"viewer","token":"tok-viewer"}
  ],
  "administrators":["ops"],
  "accounts":[
    {"id":"SIM-001","owner":"alice","oms":"netting","currency":"USD","starting_balance":"1000000"}
  ],
  "instruments":[
    {"symbol":"SYN","tick_size":"0.25","size_increment":"1","quote_currency":"USD",
     "start_price":"100.00","top_size":"10"}
  ]
}"#;

fn send_kill(pid: u32) {
    let status = Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .status()
        .expect("run kill");
    assert!(status.success(), "kill -KILL {pid} failed");
}

fn pid_alive(pid: u32) -> bool {
    match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        Err(_) => false,
        Ok(stat) => !stat
            .rsplit(')')
            .next()
            .is_some_and(|r| r.trim_start().starts_with('Z')),
    }
}

fn socket_peer_pid(socket: &Path) -> Option<u32> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .unwrap();
    rt.block_on(async {
        let stream = tokio::net::UnixStream::connect(socket).await.ok()?;
        let pid = stream.peer_cred().ok()?.pid()?;
        u32::try_from(pid).ok()
    })
}

fn wait_engine_pid(server: &Server, exclude: Option<u32>, timeout: Duration) -> u32 {
    let socket = server.dir.path().join("rt").join("engine.sock");
    let deadline = Instant::now() + timeout;
    loop {
        let kids: Vec<u32> = children_of(server.pid())
            .into_iter()
            .filter(|&p| Some(p) != exclude && pid_alive(p))
            .collect();
        if let Some(&pid) = kids.first()
            && socket_peer_pid(&socket) == Some(pid)
        {
            return pid;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for listening engine child (exclude={exclude:?}, kids={kids:?})"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn assert_no_leaks(value: &Value, dir: &Path, pids: &[u32]) {
    let text = value.to_string();
    let dir_str = dir.display().to_string();
    assert!(
        !text.contains(&dir_str),
        "response leaked work/temp path {dir_str}: {text}"
    );
    assert!(
        !text.contains("engine.sock") && !text.contains("engine.log"),
        "response leaked socket/log filename: {text}"
    );
    assert!(
        !text.contains("--socket") && !text.contains("--config"),
        "response leaked process arguments: {text}"
    );
    assert!(value.get("pid").is_none(), "response leaked pid: {text}");
    if let Some(cause) = value.get("cause").and_then(Value::as_str) {
        assert!(!cause.contains('/'), "cause leaked a path: {cause:?}");
    }
    if let Some(msg) = value
        .get("error")
        .and_then(|e| e.get("message"))
        .and_then(Value::as_str)
    {
        assert!(!msg.contains('/'), "error message leaked a path: {msg:?}");
    }
    for &pid in pids {
        // Check no string field carries the raw child pid.
        if let Some(cause) = value.get("cause").and_then(Value::as_str) {
            assert!(
                !cause.contains(&pid.to_string()),
                "cause leaked pid {pid}: {cause:?}"
            );
        }
    }
}

fn wait_watch_state(ws: &mut Ws, expected: &str, timeout: Duration) -> Value {
    let deadline = Instant::now() + timeout;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match ws.next(left.max(Duration::from_millis(1))) {
            Frame::Json(v) if v["state"] == expected => return v,
            Frame::Json(_) => {}
            other => panic!("expected engine state {expected:?} on watch, got {other:?}"),
        }
    }
}

struct KillOnDrop(Child);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

#[test]
fn admin_starts_real_engine_after_configuration_error_watch_and_cli_reconnect() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::configured(ADMIN_CONFIG, &"100.00\n".repeat(2000));
    let dir = server.dir.path();
    let pid1 = wait_engine_pid(&server, None, Duration::from_secs(15));

    // `administrators` must never be written to engine-config.json.
    let engine_cfg = std::fs::read_to_string(dir.join("rt").join("engine-config.json")).unwrap();
    assert!(
        !engine_cfg.contains("administrators") && !engine_cfg.contains("ops"),
        "engine-config.json must not contain administrators: {engine_cfg}"
    );

    // User without any right on accounts can read and watch engine:/.
    let (status, viewer_read) = server.get("/v1/ns/engine", Some("tok-viewer"));
    assert_eq!(status, 200, "{viewer_read}");
    assert_eq!(viewer_read["path"], "engine:/");
    assert_eq!(viewer_read["state"], "running");
    assert!(viewer_read.get("cause").is_none());
    assert_eq!(viewer_read["exits"], json!([]));
    assert!(viewer_read["next_start_at"].is_null());
    assert_eq!(viewer_read["can_start"], false);
    assert_no_leaks(&viewer_read, dir, &[pid1]);

    // Same watch opened by admin (`ops`) and non-admin (`viewer`): each gets their own `can_start`.
    let mut ops_ws = server.ws("/v1/ns/engine", "tok-ops");
    let mut viewer_ws = server.ws("/v1/ns/engine", "tok-viewer");

    let Frame::Json(ops_init) = ops_ws.next(Duration::from_secs(5)) else {
        panic!("expected initial engine frame for ops");
    };
    let Frame::Json(viewer_init) = viewer_ws.next(Duration::from_secs(5)) else {
        panic!("expected initial engine frame for viewer");
    };
    assert_eq!(ops_init["path"], "engine:/");
    assert_eq!(ops_init["state"], "running");
    assert_eq!(ops_init["can_start"], true);
    assert!(ops_init.get("cause").is_none());
    assert_eq!(viewer_init["state"], "running");
    assert_eq!(viewer_init["can_start"], false);
    assert_no_leaks(&ops_init, dir, &[pid1]);
    assert_no_leaks(&viewer_init, dir, &[pid1]);

    // Permissions checks while running:
    // 1. Admin has no right over alice's account.
    let (status, _) = server.get("/v1/ns/adapter/sim/TickBrew/sim/SIM-001", Some("tok-ops"));
    assert_eq!(status, 403);

    // 2. Non-admin (including account owner alice with `execute`) gets 403, even with an invalid body.
    for (token, raw_body) in [
        ("tok-viewer", r#"{"op":"start"}"#),
        ("tok-viewer", "not valid json"),
        ("tok-alice", r#"{"op":"start"}"#),
        ("tok-alice", "{bad json"),
        (
            "tok-alice",
            r#"{"op":"grant","user":"viewer","rights":["read"]}"#,
        ),
    ] {
        let (status, body) = http(
            server.addr,
            "POST",
            "/v1/ns/engine",
            Some(token),
            Some(raw_body),
        );
        assert_eq!(status, 403, "token={token} body={raw_body}: {body}");
        assert_eq!(body["error"]["code"], "forbidden");
    }

    // 3. Grant on engine:/ is refused even for the administrator.
    let (status, body) = server.post(
        "/v1/ns/engine",
        "tok-ops",
        &json!({"op":"grant","user":"viewer","rights":["read"]}),
    );
    assert_eq!(status, 400, "{body}");

    // 4. Starting while running is 409 (and CLI exits 3).
    let (status, body) = server.post("/v1/ns/engine", "tok-ops", &json!({"op":"start"}));
    assert_eq!(status, 409, "{body}");
    assert_eq!(body["error"]["code"], "conflict");
    assert_no_leaks(&body, dir, &[pid1]);

    let cli_running = tickbrew_cli(server.addr, Some("tok-ops"), &["engine-start"]);
    assert_eq!(cli_running.status.code(), Some(3), "{cli_running:?}");
    assert!(cli_running.stdout.is_empty());

    // Records of this engine, to be read back after it is dead and another was started.
    submit(
        &server,
        SIM_1,
        "tok-alice",
        ID_B,
        "buy",
        json!({"order_type":"market"}),
    );
    wait_state(&server, SIM_1, "tok-alice", ID_B, "filled");
    submit(
        &server,
        SIM_1,
        "tok-alice",
        ID_C,
        "buy",
        json!({"order_type":"limit","price":"99.00"}),
    );
    wait_state(&server, SIM_1, "tok-alice", ID_C, "accepted");
    wait_until("the open position", || {
        list(&server, SIM_1, "tok-alice", "positions").len() == 1
    });
    let mut orders_ws = Watch::open(server.addr, &format!("{SIM_1}/orders"), "tok-alice");

    // Kill the real engine once with a broken config -> the one started again exits 2 and stays stopped.
    let engine_config = dir.join("rt").join("engine-config.json");
    std::fs::write(&engine_config, "{invalid json").unwrap();
    send_kill(pid1);

    let ops_stopped = wait_watch_state(&mut ops_ws, "stopped", Duration::from_secs(15));
    let viewer_stopped = wait_watch_state(&mut viewer_ws, "stopped", Duration::from_secs(15));
    assert_eq!(ops_stopped["can_start"], true);
    assert_eq!(viewer_stopped["can_start"], false);
    assert_eq!(ops_stopped["exits"].as_array().unwrap().len(), 2);
    assert_eq!(viewer_stopped["exits"].as_array().unwrap().len(), 2);
    assert_eq!(
        ops_stopped["cause"],
        "engine exited with configuration error (exit 2)"
    );
    assert_no_leaks(&ops_stopped, dir, &[pid1]);
    assert_no_leaks(&viewer_stopped, dir, &[pid1]);

    // CLI `engine-status` and `engine-status --json` report stopped with no path leaks.
    for args in [&["engine-status"][..], &["engine-status", "--json"][..]] {
        let out = tickbrew_cli(server.addr, Some("tok-viewer"), args);
        assert_eq!(out.status.code(), Some(0), "args={args:?}: {out:?}");
        let v: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(v["path"], "engine:/");
        assert_eq!(v["state"], "stopped");
        assert_eq!(v["can_start"], false);
        assert_eq!(v["exits"].as_array().unwrap().len(), 2);
        assert_no_leaks(&v, dir, &[pid1]);
    }

    // CLI `engine-start` by account owner alice is refused (exit 3).
    let cli_denied = tickbrew_cli(server.addr, Some("tok-alice"), &["engine-start"]);
    assert_eq!(cli_denied.status.code(), Some(3), "{cli_denied:?}");
    assert!(cli_denied.stdout.is_empty());

    // The config is good again; CLI `engine-start` by administrator ops starts the stopped engine and
    // clears the exit count.
    std::fs::write(&engine_config, &engine_cfg).unwrap();
    let cli_start = tickbrew_cli(server.addr, Some("tok-ops"), &["engine-start"]);
    assert_eq!(cli_start.status.code(), Some(0), "{cli_start:?}");
    let start_json: Value = serde_json::from_slice(&cli_start.stdout).unwrap();
    assert_eq!(start_json["path"], "engine:/");
    assert_eq!(start_json["state"], "starting");
    assert_eq!(start_json["exits"], json!([]));
    assert!(start_json.get("cause").is_none());
    assert_eq!(start_json["can_start"], true);
    assert_no_leaks(&start_json, dir, &[pid1]);

    // Both watches see `running` again with cleared exits.
    let ops_running = wait_watch_state(&mut ops_ws, "running", Duration::from_secs(30));
    let viewer_running = wait_watch_state(&mut viewer_ws, "running", Duration::from_secs(30));
    assert_eq!(ops_running["can_start"], true);
    assert_eq!(viewer_running["can_start"], false);
    assert_eq!(ops_running["exits"], json!([]));
    assert!(ops_running.get("cause").is_none());

    // Gateway reconnected to the restarted real engine: alice can place an order again.
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let (status, body) = server.submit("tok-alice", "SIM-001", ID_A, "99.75");
        if status == 202 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Gateway did not reconnect after admin start (last {status}: {body})"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    let order = server.wait_order("tok-alice", "SIM-001", ID_A, |o| o["state"] == "accepted");
    assert_eq!(order["state"], "accepted");

    let gone = orders_ws.until(|v| {
        v["type"] == "order_update" && v["order"]["unknown_reason"] == "engine_restarted"
    });
    assert_eq!(gone["order"]["command_id"], ID_C, "{gone}");
    assert_eq!(gone["order"]["state"], "unknown", "{gone}");
    orders_ws.order(ID_A, "accepted");
    let listed = list(&server, SIM_1, "tok-alice", "orders");
    assert!(
        !listed.iter().any(|o| o["command_id"] == ID_C),
        "{listed:?}"
    );
    let positions = list(&server, SIM_1, "tok-alice", "positions");
    assert!(positions.is_empty(), "{positions:?}");
    let kept = record(&server, SIM_1, "tok-alice", ID_C);
    assert_eq!(kept["state"], "unknown", "{kept}");
    assert_eq!(kept["unknown_reason"], "engine_restarted", "{kept}");
    assert_no_command_twice(&server.command_log(), &[ID_A, ID_B, ID_C]);
}

#[test]
fn foreign_engine_during_wait_is_never_connected_to_and_answers_carry_no_path() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::configured(ADMIN_CONFIG, &"100.00\n".repeat(2000));
    let dir = server.dir.path();
    let pid1 = wait_engine_pid(&server, None, Duration::from_secs(15));
    let socket = dir.join("rt").join("engine.sock");

    // Bind a foreign engine on the socket path (different PID from serve's child) that speaks valid
    // protocol v1 (`hello` + `replay_done`) and counts any byte the Gateway sends to it.
    let _ = std::fs::remove_file(&socket);
    let listener = UnixListener::bind(&socket).expect("bind foreign engine socket");
    let cfg = EngineConfig::dev();
    let hello = encode_engine(&EngineMessage::Hello {
        engine: "foreign".into(),
        version: "0".into(),
        nautilus: "0".into(),
        run_id: "33333333-3333-4333-8333-333333333333".into(),
        accounts: cfg
            .account_infos()
            .into_iter()
            .filter(|a| a.account == "SIM-001")
            .collect(),
        instruments: cfg.instrument_infos(),
        outlives: None,
        started_at: None,
        config_digest: None,
    })
    .unwrap();
    let done = encode_engine(&EngineMessage::ReplayDone).unwrap();
    let greeting = format!("{hello}\n{done}\n");
    let bytes_received = Arc::new(AtomicUsize::new(0));
    let bytes_bg = Arc::clone(&bytes_received);
    std::thread::spawn(move || {
        for stream in listener.incoming().map_while(Result::ok) {
            let greeting = greeting.clone();
            let bytes_bg = Arc::clone(&bytes_bg);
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

    // Kill the real child -> enters the 1 s backoff wait, then supervisor sees the foreign listener and stops.
    send_kill(pid1);

    let deadline = Instant::now() + Duration::from_secs(15);
    let stopped = loop {
        let (status, body) = server.get("/v1/ns/engine", Some("tok-ops"));
        assert_eq!(status, 200);
        if body["state"] == "stopped" {
            break body;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for engine:/ stopped on foreign listener: {body}"
        );
        std::thread::sleep(Duration::from_millis(50));
    };

    assert!(
        stopped["cause"]
            .as_str()
            .unwrap_or_default()
            .contains("another engine"),
        "{stopped}"
    );
    assert_no_leaks(&stopped, dir, &[pid1]);

    // Gateway must never have connected to the foreign engine: orders stay 503 and 0 bytes were sent.
    let (status, order_err) = server.submit("tok-alice", "SIM-001", ID_B, "99.75");
    assert_eq!(status, 503, "{order_err}");
    assert_eq!(order_err["error"]["code"], "engine_unavailable");
    assert_eq!(
        bytes_received.load(Ordering::SeqCst),
        0,
        "Gateway must never send a byte to a foreign engine"
    );

    // `engine-start` refuses with 409 (CLI exit 3) and carries no path.
    let (status, start_err) = server.post("/v1/ns/engine", "tok-ops", &json!({"op":"start"}));
    assert_eq!(status, 409, "{start_err}");
    assert_no_leaks(&start_err, dir, &[pid1]);

    let cli_out = tickbrew_cli(server.addr, Some("tok-ops"), &["engine-status"]);
    assert_eq!(cli_out.status.code(), Some(0));
    let cli_json: Value = serde_json::from_slice(&cli_out.stdout).unwrap();
    assert_no_leaks(&cli_json, dir, &[pid1]);
}

#[test]
fn external_engine_mode_accepts_engine_and_refuses_start_with_409() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("ext.sock");
    let settings = dir.path().join("settings.json");
    let config_path = dir.path().join("gateway.json");
    std::fs::write(&config_path, ADMIN_CONFIG).unwrap();

    let mut cfg = tickbrew_gateway::config::Config::dev(socket.clone());
    cfg.load_file(&config_path).unwrap();
    let engine_cfg = dir.path().join("engine-config.json");
    std::fs::write(&engine_cfg, cfg.engine_config_json()).unwrap();

    let _ext = KillOnDrop(
        Command::new(env!("CARGO_BIN_EXE_tickbrew"))
            .arg("engine")
            .arg("--socket")
            .arg(&socket)
            .arg("--config")
            .arg(&engine_cfg)
            .arg("--settings-file")
            .arg(&settings)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn external engine"),
    );

    let deadline = Instant::now() + Duration::from_secs(30);
    while std::os::unix::net::UnixStream::connect(&socket).is_err() {
        assert!(Instant::now() < deadline, "external engine never listened");
        std::thread::sleep(Duration::from_millis(50));
    }

    let server = Server::start(&[
        "--no-spawn-engine".into(),
        "--engine-socket".into(),
        socket.to_str().unwrap().into(),
        "--config".into(),
        config_path.to_str().unwrap().into(),
    ]);

    // `engine:/` reports `external` with per-caller `can_start` and no path.
    let (status, ops_status) = server.get("/v1/ns/engine", Some("tok-ops"));
    assert_eq!(status, 200, "{ops_status}");
    assert_eq!(ops_status["path"], "engine:/");
    assert_eq!(ops_status["state"], "external");
    assert!(ops_status.get("cause").is_none());
    assert_eq!(ops_status["can_start"], true);
    assert_no_leaks(&ops_status, dir.path(), &[]);

    let (status, alice_status) = server.get("/v1/ns/engine", Some("tok-alice"));
    assert_eq!(status, 200);
    assert_eq!(alice_status["state"], "external");
    assert_eq!(alice_status["can_start"], false);

    // `exec {"op":"start"}` is 409; `tickbrew engine-start` exits 3.
    let (status, err) = server.post("/v1/ns/engine", "tok-ops", &json!({"op":"start"}));
    assert_eq!(status, 409, "{err}");
    assert_eq!(err["error"]["code"], "conflict");
    assert_no_leaks(&err, dir.path(), &[]);

    let cli_start = tickbrew_cli(server.addr, Some("tok-ops"), &["engine-start"]);
    assert_eq!(cli_start.status.code(), Some(3), "{cli_start:?}");
    assert!(cli_start.stdout.is_empty());

    // External engine is accepted by the link: orders work.
    let (status, _) = server.submit("tok-alice", "SIM-001", ID_C, "99.75");
    assert_eq!(status, 202);
}

#[test]
fn invalid_administrators_fail_startup_and_default_config_has_no_administrators() {
    // Unknown or duplicate administrators in --config fail `serve` startup.
    let dir = tempfile::tempdir().unwrap();
    for (name, admins, needle) in [
        ("unknown", r#"["ghost"]"#, "ghost"),
        ("duplicate", r#"["alice","alice"]"#, "duplicate"),
    ] {
        let cfg_path = dir.path().join(format!("{name}.json"));
        let text = ADMIN_CONFIG.replace(r#"["ops"]"#, admins);
        std::fs::write(&cfg_path, text).unwrap();
        let out = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
            .arg("serve")
            .args(["--listen", "127.0.0.1:0"])
            .arg("--runtime-dir")
            .arg(dir.path().join(format!("rt-{name}")))
            .arg("--state-dir")
            .arg(dir.path().join(format!("state-{name}")))
            .arg("--config")
            .arg(&cfg_path)
            .stdin(Stdio::null())
            .output()
            .expect("run tickbrew serve");
        assert!(!out.status.success(), "{name} must fail startup");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.to_lowercase().contains(needle),
            "{name}: expected {needle:?} in stderr:\n{stderr}"
        );
    }

    // Default development config (no administrators): nobody can start, both alice and bob get 403.
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    for token in ["dev-alice", "dev-bob"] {
        let (status, body) = server.get("/v1/ns/engine", Some(token));
        assert_eq!(status, 200);
        assert_eq!(body["can_start"], false);
        let (status, err) = server.post("/v1/ns/engine", token, &json!({"op":"start"}));
        assert_eq!(status, 403, "token={token}: {err}");
        assert_eq!(err["error"]["code"], "forbidden");
    }
}
