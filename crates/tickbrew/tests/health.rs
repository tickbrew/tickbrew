//! Black-box integration tests for `tickbrew serve` exit statuses, the local health socket,
//! and `tickbrew health` (`docs/gateway-recovery.md`, S2 and S3).

#![cfg(unix)]

mod common;

use std::{
    fs::OpenOptions,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    os::unix::{
        fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
        net::{UnixListener, UnixStream},
    },
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::mpsc,
    time::{Duration, Instant},
};

use common::{ALICE, Frozen, SERIAL, http, send_signal};
use serde_json::Value;
use tickbrew_proto::{EngineMessage, config::EngineConfig, encode_engine};

struct KillOnDrop(Child);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = Command::new("kill")
                .args(["-TERM", &self.0.id().to_string()])
                .status();
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                if self.0.try_wait().ok().flatten().is_some() {
                    return;
                }
                std::thread::sleep(Duration::from_millis(25));
            }
            // A server that does not end is killed, and its engine with it.
            common::kill_server(&mut self.0);
        }
    }
}

fn run_health(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .arg("health")
        .args(args)
        .stdin(Stdio::null())
        .output()
        .expect("run tickbrew health")
}

fn free_addr() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

fn mode(path: &Path) -> u32 {
    std::fs::symlink_metadata(path)
        .unwrap()
        .permissions()
        .mode()
        & 0o777
}

fn send_dev_hello(writer: &mut UnixStream) {
    let hello = EngineMessage::Hello {
        engine: "stub".into(),
        version: "0".into(),
        nautilus: "0".into(),
        run_id: "00000000-0000-4000-8000-000000000001".into(),
        accounts: EngineConfig::dev().account_infos(),
        instruments: EngineConfig::dev().instrument_infos(),
        outlives: None,
        started_at: None,
        config_digest: None,
    };
    writeln!(writer, "{}", encode_engine(&hello).unwrap()).unwrap();
    writeln!(
        writer,
        "{}",
        encode_engine(&EngineMessage::ReplayDone).unwrap()
    )
    .unwrap();
    writer.flush().unwrap();
}

/// Stub engine socket that accepts connections and immediately completes handshake (keeps streams alive).
struct StubEngine {
    _listener: UnixListener,
    socket: PathBuf,
}

impl StubEngine {
    fn start(socket: PathBuf) -> Self {
        let listener = UnixListener::bind(&socket).unwrap();
        let accept = listener.try_clone().unwrap();
        std::thread::spawn(move || {
            let mut keep = Vec::new();
            for mut stream in accept.incoming().map_while(Result::ok) {
                send_dev_hello(&mut stream);
                keep.push(stream);
            }
        });
        Self {
            _listener: listener,
            socket,
        }
    }
}

/// Starts `tickbrew serve` with stdout piped so we can observe the `listening on` line, returning
/// the child guard and a channel of stdout lines.
fn spawn_serve(extra: &[String]) -> (KillOnDrop, mpsc::Receiver<String>) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .arg("serve")
        .args(extra)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn tickbrew serve");
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });
    let stderr = child.stderr.take().unwrap();
    std::thread::spawn(move || {
        let _ = std::io::copy(&mut BufReader::new(stderr), &mut std::io::sink());
    });
    (KillOnDrop(child), rx)
}

fn wait_listening(rx: &mpsc::Receiver<String>, timeout: Duration) -> SocketAddr {
    let deadline = Instant::now() + timeout;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let line = rx
            .recv_timeout(left)
            .expect("serve never reported its listening address");
        if let Some(addr) = line.strip_prefix("tickbrew: listening on http://") {
            return addr.parse().unwrap();
        }
    }
}

fn wait_exit(child: &mut Child, timeout: Duration) -> std::process::ExitStatus {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        assert!(
            Instant::now() < deadline,
            "child {} did not exit within {timeout:?}",
            child.id()
        );
        std::thread::sleep(Duration::from_millis(25));
    }
}

#[test]
fn serve_exit_statuses_distinguish_permanent_from_transient_and_sigterm() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Broken configuration file -> 2, and no health socket is created.
    let bad_cfg = dir.path().join("bad.json");
    std::fs::write(&bad_cfg, "not valid json").unwrap();
    let rt_cfg = dir.path().join("rt-cfg");
    let out = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .arg("serve")
        .args(["--listen", "127.0.0.1:0"])
        .arg("--runtime-dir")
        .arg(&rt_cfg)
        .arg("--state-dir")
        .arg(dir.path().join("state-cfg"))
        .arg("--config")
        .arg(&bad_cfg)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(2),
        "broken config must exit 2: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        !rt_cfg.join("health.sock").exists(),
        "no health socket after config error"
    );

    // 2. Engine argument making the engine exit 2 during startup -> 2, health socket cleaned up.
    let rt_eng = dir.path().join("rt-eng");
    let out = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .arg("serve")
        .args(["--listen", "127.0.0.1:0"])
        .arg("--runtime-dir")
        .arg(&rt_eng)
        .arg("--state-dir")
        .arg(dir.path().join("state-eng"))
        .args(["--engine-arg", "--bogus"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(2),
        "engine exit 2 during startup must make serve exit 2: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        !rt_eng.join("health.sock").exists(),
        "health socket must be removed on startup exit 2"
    );

    // 3. Port in use -> 1, health socket cleaned up.
    let held_port = TcpListener::bind("127.0.0.1:0").unwrap();
    let occupied = held_port.local_addr().unwrap();
    let stub = StubEngine::start(dir.path().join("stub-port.sock"));
    let rt_port = dir.path().join("rt-port");
    let out = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .arg("serve")
        .args(["--listen", &occupied.to_string()])
        .arg("--runtime-dir")
        .arg(&rt_port)
        .arg("--no-spawn-engine")
        .arg("--engine-socket")
        .arg(&stub.socket)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(1),
        "port in use must exit 1: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        !rt_port.join("health.sock").exists(),
        "health socket must be removed on port-in-use exit"
    );
    drop(held_port);

    // 4. Second serve on the same runtime directory -> 1; SIGTERM to the first -> 0.
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let rt_live = dir.path().join("rt-live");
    let state_live = dir.path().join("state-live");
    let (mut first, rx) = spawn_serve(&[
        "--listen".into(),
        "127.0.0.1:0".into(),
        "--runtime-dir".into(),
        rt_live.to_str().unwrap().into(),
        "--state-dir".into(),
        state_live.to_str().unwrap().into(),
    ]);
    let _addr = wait_listening(&rx, Duration::from_secs(60));

    let second = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .arg("serve")
        .args(["--listen", "127.0.0.1:0"])
        .arg("--runtime-dir")
        .arg(&rt_live)
        .arg("--state-dir")
        .arg(dir.path().join("state-live-2"))
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(
        second.status.code(),
        Some(1),
        "second serve on same runtime dir must exit 1: {}",
        String::from_utf8_lossy(&second.stderr)
    );

    send_signal(first.0.id(), "-TERM");
    let status = wait_exit(&mut first.0, Duration::from_secs(15));
    assert_eq!(status.code(), Some(0), "SIGTERM must exit 0: {status}");
    assert!(
        !rt_live.join("health.sock").exists(),
        "health socket must be removed on SIGTERM"
    );
}

#[test]
fn health_reports_starting_then_ready_then_gone_after_stop() {
    let dir = tempfile::tempdir().unwrap();
    let stub_sock = dir.path().join("silent.sock");
    let listener = UnixListener::bind(&stub_sock).unwrap();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let (accepted_tx, accepted_rx) = mpsc::channel::<()>();
    std::thread::spawn(move || {
        let Ok((mut stream, _)) = listener.accept() else {
            return;
        };
        let _ = accepted_tx.send(());
        // Hold the connection open saying nothing until the test checks `starting`.
        if release_rx.recv().is_ok() {
            send_dev_hello(&mut stream);
            // Keep the stream open until the test finishes.
            let mut buf = [0u8; 64];
            let _ = stream.read(&mut buf);
        }
    });

    let port_addr = free_addr();
    let rt = dir.path().join("rt");
    let (mut serve, rx) = spawn_serve(&[
        "--listen".into(),
        port_addr.to_string(),
        "--runtime-dir".into(),
        rt.to_str().unwrap().into(),
        "--no-spawn-engine".into(),
        "--engine-socket".into(),
        stub_sock.to_str().unwrap().into(),
    ]);

    accepted_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("serve connected to silent engine socket");

    // While the engine says nothing, health must answer `starting` (exit 3) and the port must be closed.
    let deadline = Instant::now() + Duration::from_secs(10);
    let starting_out = loop {
        let out = run_health(&["--runtime-dir", rt.to_str().unwrap()]);
        if out.status.code() == Some(3) {
            break out;
        }
        assert!(
            Instant::now() < deadline,
            "expected health exit 3 while starting; last: code={:?} stdout={} stderr={}",
            out.status.code(),
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr),
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    let starting_line = String::from_utf8(starting_out.stdout).unwrap();
    let starting: Value = serde_json::from_str(starting_line.trim()).unwrap();
    assert_eq!(starting["state"], "starting", "{starting}");
    assert_eq!(starting["pid"], serve.0.id(), "{starting}");
    let starting_since = starting["since"].as_u64().expect("integer ns since");
    assert!(starting_since > 0);
    let doing = starting["doing"].as_str().expect("doing while starting");
    assert!(!doing.is_empty());
    assert!(
        !doing.contains('/') && !doing.contains(stub_sock.to_str().unwrap()),
        "doing must not leak paths: {doing}"
    );
    assert_eq!(mode(&rt.join("health.sock")), 0o600);
    assert!(
        TcpStream::connect(port_addr).is_err(),
        "port must still be closed while starting"
    );

    // Let the engine complete handshake -> serve binds port -> health answers `ready` (exit 0).
    let _ = release_tx.send(());
    let bound = wait_listening(&rx, Duration::from_secs(15));
    assert_eq!(bound, port_addr);

    let ready_out = run_health(&["--runtime-dir", rt.to_str().unwrap()]);
    assert_eq!(
        ready_out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&ready_out.stderr)
    );
    let ready_line = String::from_utf8(ready_out.stdout).unwrap();
    let ready: Value = serde_json::from_str(ready_line.trim()).unwrap();
    assert_eq!(ready["state"], "ready", "{ready}");
    assert_eq!(ready["pid"], serve.0.id(), "{ready}");
    let ready_since = ready["since"].as_u64().expect("integer ns since");
    assert!(ready_since >= starting_since);
    assert!(ready.get("doing").is_none(), "{ready}");

    // Stop serve -> socket file removed, `tickbrew health` returns 4 (nobody listens).
    send_signal(serve.0.id(), "-TERM");
    let status = wait_exit(&mut serve.0, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));
    assert!(
        !rt.join("health.sock").exists(),
        "health socket must not remain after stop"
    );
    let after = run_health(&["--runtime-dir", rt.to_str().unwrap()]);
    assert_eq!(
        after.status.code(),
        Some(4),
        "after stop health must return 4: {}",
        String::from_utf8_lossy(&after.stderr)
    );
    assert!(after.stdout.is_empty());
}

#[test]
fn frozen_serve_times_out_with_5_and_recovers_after_sigcont() {
    let dir = tempfile::tempdir().unwrap();
    let stub = StubEngine::start(dir.path().join("stub.sock"));
    let rt = dir.path().join("rt");
    let (serve, rx) = spawn_serve(&[
        "--listen".into(),
        "127.0.0.1:0".into(),
        "--runtime-dir".into(),
        rt.to_str().unwrap().into(),
        "--no-spawn-engine".into(),
        "--engine-socket".into(),
        stub.socket.to_str().unwrap().into(),
    ]);
    let _addr = wait_listening(&rx, Duration::from_secs(15));

    let before = run_health(&["--runtime-dir", rt.to_str().unwrap()]);
    assert_eq!(before.status.code(), Some(0));

    let frozen = Frozen::new(serve.0.id());
    let start = Instant::now();
    let timed_out = run_health(&["--runtime-dir", rt.to_str().unwrap()]);
    let elapsed = start.elapsed();
    assert_eq!(
        timed_out.status.code(),
        Some(5),
        "frozen serve must return 5: stdout={} stderr={}",
        String::from_utf8_lossy(&timed_out.stdout),
        String::from_utf8_lossy(&timed_out.stderr),
    );
    assert!(timed_out.stdout.is_empty());
    assert!(
        elapsed >= Duration::from_millis(4500) && elapsed < Duration::from_secs(10),
        "timeout must be ~5s, got {elapsed:?}"
    );

    drop(frozen);
    let after = run_health(&["--runtime-dir", rt.to_str().unwrap()]);
    assert_eq!(
        after.status.code(),
        Some(0),
        "after SIGCONT health must return 0: {}",
        String::from_utf8_lossy(&after.stderr)
    );
}

#[test]
fn idle_health_client_and_200_concurrent_connections_do_not_delay_gateway() {
    let dir = tempfile::tempdir().unwrap();
    let stub = StubEngine::start(dir.path().join("stub.sock"));
    let rt = dir.path().join("rt");
    let (_serve, rx) = spawn_serve(&[
        "--listen".into(),
        "127.0.0.1:0".into(),
        "--runtime-dir".into(),
        rt.to_str().unwrap().into(),
        "--no-spawn-engine".into(),
        "--engine-socket".into(),
        stub.socket.to_str().unwrap().into(),
    ]);
    let addr = wait_listening(&rx, Duration::from_secs(15));
    let health_sock = rt.join("health.sock");

    // Client that connects and NEVER reads.
    let _never_reads = UnixStream::connect(&health_sock).unwrap();

    // 200 connections at once (half idle, half reading) while sending Gateway HTTP requests.
    let mut idle_clients = Vec::with_capacity(100);
    let mut readers = Vec::with_capacity(100);
    for i in 0..200 {
        if i % 2 == 0 {
            idle_clients.push(UnixStream::connect(&health_sock).unwrap());
        } else {
            let sock = health_sock.clone();
            readers.push(std::thread::spawn(move || {
                let mut s = UnixStream::connect(&sock).unwrap();
                s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                let mut text = String::new();
                s.read_to_string(&mut text).unwrap();
                let v: Value = serde_json::from_str(text.trim()).unwrap();
                assert_eq!(v["state"], "ready", "{text}");
            }));
        }
    }

    let start = Instant::now();
    let (status, body) = http(addr, "GET", "/v1/whoami", Some(ALICE), None);
    let latency = start.elapsed();
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["user"], "alice");
    assert!(
        latency < Duration::from_secs(2),
        "Gateway request delayed by health clients: {latency:?}"
    );

    for handle in readers {
        handle.join().unwrap();
    }

    // Health CLI still answers promptly while all idle clients remain open.
    let out = run_health(&["--health-socket", health_sock.to_str().unwrap()]);
    assert_eq!(out.status.code(), Some(0));
    drop(idle_clients);
}

#[test]
fn health_socket_locking_stale_replacement_and_invalid_paths() {
    let dir = tempfile::tempdir().unwrap();
    let stub1 = StubEngine::start(dir.path().join("stub1.sock"));
    let stub2 = StubEngine::start(dir.path().join("stub2.sock"));
    let shared_health = dir.path().join("shared-health.sock");

    // 1. Two `serve --no-spawn-engine` with the same health socket: second exits 1, first still answers.
    let (serve1, rx1) = spawn_serve(&[
        "--listen".into(),
        "127.0.0.1:0".into(),
        "--runtime-dir".into(),
        dir.path().join("rt1").to_str().unwrap().into(),
        "--no-spawn-engine".into(),
        "--engine-socket".into(),
        stub1.socket.to_str().unwrap().into(),
        "--health-socket".into(),
        shared_health.to_str().unwrap().into(),
    ]);
    let _addr1 = wait_listening(&rx1, Duration::from_secs(15));

    let second = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .arg("serve")
        .args(["--listen", "127.0.0.1:0"])
        .arg("--runtime-dir")
        .arg(dir.path().join("rt2"))
        .arg("--no-spawn-engine")
        .arg("--engine-socket")
        .arg(&stub2.socket)
        .arg("--health-socket")
        .arg(&shared_health)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(
        second.status.code(),
        Some(1),
        "second serve sharing health socket must exit 1: {}",
        String::from_utf8_lossy(&second.stderr)
    );
    let check1 = run_health(&["--health-socket", shared_health.to_str().unwrap()]);
    assert_eq!(check1.status.code(), Some(0));
    let v1: Value = serde_json::from_slice(&check1.stdout).unwrap();
    assert_eq!(v1["pid"], serve1.0.id());

    // 2. Old stale socket file with nobody listening is replaced.
    let stale_sock = dir.path().join("stale.sock");
    {
        let _l = UnixListener::bind(&stale_sock).unwrap();
    }
    assert!(stale_sock.exists());
    let (_serve_stale, rx_stale) = spawn_serve(&[
        "--listen".into(),
        "127.0.0.1:0".into(),
        "--runtime-dir".into(),
        dir.path().join("rt-stale").to_str().unwrap().into(),
        "--no-spawn-engine".into(),
        "--engine-socket".into(),
        stub2.socket.to_str().unwrap().into(),
        "--health-socket".into(),
        stale_sock.to_str().unwrap().into(),
    ]);
    let _addr_stale = wait_listening(&rx_stale, Duration::from_secs(15));
    let check_stale = run_health(&["--health-socket", stale_sock.to_str().unwrap()]);
    assert_eq!(check_stale.status.code(), Some(0));

    // 2b. Foreign listener with no `.lock` file that never answers counts as somebody -> exit 1.
    let foreign_sock = dir.path().join("foreign.sock");
    let _foreign_listener = UnixListener::bind(&foreign_sock).unwrap();
    let out_foreign = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .arg("serve")
        .args(["--listen", "127.0.0.1:0"])
        .arg("--runtime-dir")
        .arg(dir.path().join("rt-foreign"))
        .arg("--no-spawn-engine")
        .arg("--engine-socket")
        .arg(&stub2.socket)
        .arg("--health-socket")
        .arg(&foreign_sock)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(
        out_foreign.status.code(),
        Some(1),
        "foreign listener on health socket must exit 1: {}",
        String::from_utf8_lossy(&out_foreign.stderr)
    );
    assert!(foreign_sock.exists(), "foreign listener socket must stay");

    // 3. Regular file at --health-socket -> exit 2 and file is untouched.
    let regular = dir.path().join("regular.txt");
    std::fs::write(&regular, "untouched-content").unwrap();
    let out_reg = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .arg("serve")
        .args(["--listen", "127.0.0.1:0"])
        .arg("--runtime-dir")
        .arg(dir.path().join("rt-reg"))
        .arg("--no-spawn-engine")
        .arg("--engine-socket")
        .arg(&stub2.socket)
        .arg("--health-socket")
        .arg(&regular)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(
        out_reg.status.code(),
        Some(2),
        "regular file as health socket must exit 2: {}",
        String::from_utf8_lossy(&out_reg.stderr)
    );
    assert_eq!(
        std::fs::read_to_string(&regular).unwrap(),
        "untouched-content",
        "regular file must stay untouched"
    );

    // 4. Directory that does not exist -> exit 2.
    let missing_dir_sock = dir.path().join("no-such-dir").join("health.sock");
    let out_missing = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .arg("serve")
        .args(["--listen", "127.0.0.1:0"])
        .arg("--runtime-dir")
        .arg(dir.path().join("rt-missing"))
        .arg("--no-spawn-engine")
        .arg("--engine-socket")
        .arg(&stub2.socket)
        .arg("--health-socket")
        .arg(&missing_dir_sock)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(
        out_missing.status.code(),
        Some(2),
        "missing dir for health socket must exit 2: {}",
        String::from_utf8_lossy(&out_missing.stderr)
    );

    // 5. The engine socket as health socket -> exit 2 (both with and without --no-spawn-engine).
    let out_same_ext = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .arg("serve")
        .args(["--listen", "127.0.0.1:0"])
        .arg("--runtime-dir")
        .arg(dir.path().join("rt-same-ext"))
        .arg("--no-spawn-engine")
        .arg("--engine-socket")
        .arg(&stub2.socket)
        .arg("--health-socket")
        .arg(&stub2.socket)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(
        out_same_ext.status.code(),
        Some(2),
        "engine socket as health socket (--no-spawn-engine) must exit 2: {}",
        String::from_utf8_lossy(&out_same_ext.stderr)
    );

    let eng_sock = dir.path().join("rt-same-spawn").join("engine.sock");
    let out_same_spawn = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .arg("serve")
        .args(["--listen", "127.0.0.1:0"])
        .arg("--runtime-dir")
        .arg(dir.path().join("rt-same-spawn"))
        .arg("--state-dir")
        .arg(dir.path().join("state-same-spawn"))
        .arg("--engine-socket")
        .arg(&eng_sock)
        .arg("--health-socket")
        .arg(&eng_sock)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(
        out_same_spawn.status.code(),
        Some(2),
        "engine socket as health socket (spawn) must exit 2: {}",
        String::from_utf8_lossy(&out_same_spawn.stderr)
    );
}

#[test]
fn tickbrew_health_rejects_non_health_response_and_bad_args() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Socket that writes non-health text -> exit 1, stdout empty, stderr non-empty.
    let bogus_sock = dir.path().join("bogus.sock");
    let bogus_listener = UnixListener::bind(&bogus_sock).unwrap();
    let bogus_clone = bogus_listener.try_clone().unwrap();
    std::thread::spawn(move || {
        for mut stream in bogus_clone.incoming().map_while(Result::ok) {
            let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nsecret-stuff\n");
        }
    });
    let out = run_health(&["--health-socket", bogus_sock.to_str().unwrap()]);
    assert_eq!(
        out.status.code(),
        Some(1),
        "bogus socket must exit 1: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        out.stdout.is_empty(),
        "non-health response must not be printed: {}",
        String::from_utf8_lossy(&out.stdout)
    );
    assert!(
        !out.stderr.is_empty(),
        "non-health response must explain on stderr"
    );

    // 2. Socket that writes valid JSON that is not a health line -> exit 1, not printed.
    let json_sock = dir.path().join("other-json.sock");
    let json_listener = UnixListener::bind(&json_sock).unwrap();
    let json_clone = json_listener.try_clone().unwrap();
    std::thread::spawn(move || {
        for mut stream in json_clone.incoming().map_while(Result::ok) {
            let _ = stream.write_all(b"{\"hello\":\"world\"}\n");
        }
    });
    let out = run_health(&["--health-socket", json_sock.to_str().unwrap()]);
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    assert!(!out.stderr.is_empty());

    // 3. Socket that sends an oversized line without a newline -> bounded read, exit 1, not printed.
    let huge_sock = dir.path().join("huge.sock");
    let huge_listener = UnixListener::bind(&huge_sock).unwrap();
    let huge_clone = huge_listener.try_clone().unwrap();
    std::thread::spawn(move || {
        let chunk = vec![b'a'; 8192];
        for mut stream in huge_clone.incoming().map_while(Result::ok) {
            for _ in 0..8 {
                if stream.write_all(&chunk).is_err() {
                    break;
                }
            }
        }
    });
    let out = run_health(&["--health-socket", huge_sock.to_str().unwrap()]);
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    assert!(!out.stderr.is_empty());

    // 4. Missing socket -> exit 4.
    let out = run_health(&[
        "--health-socket",
        dir.path().join("missing.sock").to_str().unwrap(),
    ]);
    assert_eq!(out.status.code(), Some(4));
    assert!(out.stdout.is_empty());

    // 5. Wrong arguments -> exit 2.
    for bad_args in [
        &["--unknown"][..],
        &["extra"][..],
        &["--health-socket"][..],
        &["--runtime-dir"][..],
    ] {
        let out = run_health(bad_args);
        assert_eq!(out.status.code(), Some(2), "args={bad_args:?}");
        assert!(out.stdout.is_empty());
        assert!(!out.stderr.is_empty());
    }

    // 6. --help -> exit 0.
    let help = run_health(&["--help"]);
    assert_eq!(help.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&help.stdout).contains("--health-socket"));
}

fn run_serve_expect_exit(args: &[String], timeout: Duration) -> (std::process::ExitStatus, String) {
    let mut child = KillOnDrop(
        Command::new(env!("CARGO_BIN_EXE_tickbrew"))
            .arg("serve")
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn tickbrew serve"),
    );
    let mut stderr = child.0.stderr.take().unwrap();
    let stderr_handle = std::thread::spawn(move || {
        let mut text = String::new();
        let _ = stderr.read_to_string(&mut text);
        text
    });
    let status = wait_exit(&mut child.0, timeout);
    let stderr_text = stderr_handle.join().unwrap_or_default();
    (status, stderr_text)
}

#[test]
fn spawned_serve_health_transitions_starting_to_ready_and_cleans_up_on_sigterm() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let rt = dir.path().join("rt");
    let state = dir.path().join("state");

    // Gate the real engine's startup deterministically with a FIFO passed to `--script`: the
    // engine blocks in `read_to_string` until this test writes the series and closes the pipe,
    // holding `serve` in `starting` without adding any option or environment variable to product
    // code.
    let script_fifo = dir.path().join("script.fifo");
    rustix::fs::mknodat(
        rustix::fs::CWD,
        &script_fifo,
        rustix::fs::FileType::Fifo,
        rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
        0,
    )
    .expect("create script FIFO");

    let port_addr = free_addr();
    let (mut serve, rx) = spawn_serve(&[
        "--listen".into(),
        port_addr.to_string(),
        "--runtime-dir".into(),
        rt.to_str().unwrap().into(),
        "--state-dir".into(),
        state.to_str().unwrap().into(),
        "--engine-arg".into(),
        "--script".into(),
        "--engine-arg".into(),
        format!("SYN={}", script_fifo.to_str().unwrap()),
    ]);

    // `starting` must be observed (never skipped): poll from the moment the socket appears until
    // `tickbrew health` exits 3.
    let starting_deadline = Instant::now() + Duration::from_secs(30);
    let starting: Value = loop {
        if let Some(status) = serve.0.try_wait().unwrap() {
            panic!("real serve exited prematurely while waiting for starting: {status}");
        }
        let out = run_health(&["--runtime-dir", rt.to_str().unwrap()]);
        match out.status.code() {
            Some(4) => {
                // Socket not bound yet; keep polling while serve initializes.
            }
            Some(3) => {
                let line = String::from_utf8(out.stdout).unwrap();
                break serde_json::from_str(line.trim()).unwrap();
            }
            other => panic!(
                "expected health starting (3) while engine is gated on script FIFO, got {other:?}: stdout={} stderr={}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr),
            ),
        }
        assert!(
            Instant::now() < starting_deadline,
            "real serve never reached health starting"
        );
        std::thread::sleep(Duration::from_millis(20));
    };

    assert_eq!(starting["state"], "starting", "{starting}");
    assert_eq!(starting["pid"], serve.0.id(), "{starting}");
    let starting_since = starting["since"].as_u64().expect("integer ns since");
    assert!(starting_since > 0);
    let doing = starting["doing"].as_str().expect("doing while starting");
    assert!(!doing.is_empty());
    assert!(!doing.contains('/'), "doing must not leak paths: {doing}");
    assert_eq!(mode(&rt.join("health.sock")), 0o600);
    assert!(
        TcpStream::connect(port_addr).is_err(),
        "port must still be closed while starting"
    );

    // Release the engine by opening the FIFO non-blockingly once the engine has opened the read
    // end, writing one price line, and closing it.
    let release_deadline = Instant::now() + Duration::from_secs(30);
    let mut writer = loop {
        if let Some(status) = serve.0.try_wait().unwrap() {
            panic!("real serve exited prematurely before engine opened script FIFO: {status}");
        }
        match OpenOptions::new()
            .write(true)
            .custom_flags(rustix::fs::OFlags::NONBLOCK.bits() as i32)
            .open(&script_fifo)
        {
            Ok(file) => break file,
            Err(e) if e.raw_os_error() == Some(rustix::io::Errno::NXIO.raw_os_error()) => {
                assert!(
                    Instant::now() < release_deadline,
                    "real engine never opened script FIFO"
                );
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(e) => panic!("opening script FIFO for write: {e}"),
        }
    };
    writer.write_all(b"100.00\n").unwrap();
    drop(writer);

    // Wait for `ready` (0); `starting` (3) is still expected while the engine finishes startup.
    let ready_deadline = Instant::now() + Duration::from_secs(60);
    let ready: Value = loop {
        if let Some(status) = serve.0.try_wait().unwrap() {
            panic!("real serve exited prematurely before reaching ready: {status}");
        }
        let out = run_health(&["--runtime-dir", rt.to_str().unwrap()]);
        match out.status.code() {
            Some(3) => {
                let line = String::from_utf8(out.stdout).unwrap();
                let v: Value = serde_json::from_str(line.trim()).unwrap();
                assert_eq!(v["state"], "starting", "{v}");
                assert_eq!(v["pid"], serve.0.id(), "{v}");
            }
            Some(0) => {
                let line = String::from_utf8(out.stdout).unwrap();
                break serde_json::from_str(line.trim()).unwrap();
            }
            other => panic!(
                "unexpected health exit {other:?} while waiting for ready: stdout={} stderr={}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr),
            ),
        }
        assert!(
            Instant::now() < ready_deadline,
            "real serve never reached health ready"
        );
        std::thread::sleep(Duration::from_millis(50));
    };

    assert_eq!(ready["state"], "ready", "{ready}");
    assert_eq!(ready["pid"], serve.0.id(), "{ready}");
    let ready_since = ready["since"].as_u64().expect("integer ns since");
    assert!(ready_since >= starting_since);
    assert!(ready.get("doing").is_none(), "{ready}");
    assert_eq!(ready["engine_outlives"], true, "{ready}");
    assert!(starting.get("engine_outlives").is_none(), "{starting}");
    assert_eq!(mode(&rt.join("health.sock")), 0o600);
    let bound = wait_listening(&rx, Duration::from_secs(10));
    assert_eq!(bound, port_addr);

    // Weaker assertion for `stopping`: an engine that attends its signal ends at once, so the window cannot be
    // prolonged here (`engine_adoption.rs` does it with a frozen engine).
    // Poll past any `ready` (0) response sent before `serve` attends SIGTERM until health answers
    // `stopping` (3) or nobody (4).
    send_signal(serve.0.id(), "-TERM");
    let stop_deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let during_stop = run_health(&["--runtime-dir", rt.to_str().unwrap()]);
        match during_stop.status.code() {
            Some(0) => {
                assert!(
                    Instant::now() < stop_deadline,
                    "health stayed ready (0) after SIGTERM"
                );
                std::thread::sleep(Duration::from_millis(20));
            }
            Some(3) => {
                let line = String::from_utf8(during_stop.stdout).unwrap();
                let v: Value = serde_json::from_str(line.trim()).unwrap();
                assert_eq!(v["state"], "stopping", "{v}");
                assert_eq!(v["pid"], serve.0.id(), "{v}");
                assert!(v.get("engine_outlives").is_none(), "{v}");
                break;
            }
            Some(4) => {
                assert!(during_stop.stdout.is_empty());
                break;
            }
            other => panic!(
                "after SIGTERM health must transition from ready (0) to stopping (3) or nobody (4), got {other:?}: stdout={} stderr={}",
                String::from_utf8_lossy(&during_stop.stdout),
                String::from_utf8_lossy(&during_stop.stderr),
            ),
        }
    }

    let status = wait_exit(&mut serve.0, Duration::from_secs(15));
    assert_eq!(status.code(), Some(0), "SIGTERM must exit 0: {status}");
    assert!(
        !rt.join("health.sock").exists(),
        "health socket must be removed after SIGTERM"
    );
    let after = run_health(&["--runtime-dir", rt.to_str().unwrap()]);
    assert_eq!(after.status.code(), Some(4));
    assert!(after.stdout.is_empty());
}

#[test]
fn engine_socket_in_readonly_dir_exits_2() {
    if rustix::process::geteuid().is_root() {
        eprintln!("skipping mode-0500 engine-socket check: running as root");
        return;
    }
    struct RestoreMode(PathBuf);
    impl Drop for RestoreMode {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o700));
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let ro_dir = dir.path().join("ro");
    std::fs::create_dir(&ro_dir).unwrap();
    std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o500)).unwrap();
    let _restore = RestoreMode(ro_dir.clone());

    let rt = dir.path().join("rt");
    let (status, stderr) = run_serve_expect_exit(
        &[
            "--listen".into(),
            "127.0.0.1:0".into(),
            "--runtime-dir".into(),
            rt.to_str().unwrap().into(),
            "--state-dir".into(),
            dir.path().join("state").to_str().unwrap().into(),
            "--engine-socket".into(),
            ro_dir.join("engine.sock").to_str().unwrap().into(),
        ],
        Duration::from_secs(10),
    );
    assert_eq!(
        status.code(),
        Some(2),
        "--engine-socket in mode 0500 directory must exit 2: {stderr}"
    );
    assert!(
        !rt.join("health.sock").exists(),
        "no health socket after engine-socket permission error"
    );
}

#[test]
fn tickbrew_health_reports_stopping_with_exit_3() {
    let dir = tempfile::tempdir().unwrap();
    let rt = dir.path().join("rt");
    std::fs::create_dir(&rt).unwrap();
    let health_sock = rt.join("health.sock");
    let engine_sock = rt.join("engine.sock");

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let mut server = tickbrew::health::HealthServer::open(
            health_sock.clone(),
            &engine_sock,
            &rt,
            false,
            Some("starting the engine"),
        )
        .await
        .unwrap();
        server.set_stopping();

        let sock_arg = health_sock.to_str().unwrap().to_owned();
        let out = tokio::task::spawn_blocking(move || run_health(&["--health-socket", &sock_arg]))
            .await
            .unwrap();
        assert_eq!(
            out.status.code(),
            Some(3),
            "stopping must exit 3: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr),
        );
        let line = String::from_utf8(out.stdout).unwrap();
        let v: Value = serde_json::from_str(line.trim()).unwrap();
        assert_eq!(v["state"], "stopping", "{v}");
        assert_eq!(v["pid"], std::process::id(), "{v}");
        assert!(v["since"].as_u64().unwrap() > 0, "{v}");
        assert!(v.get("doing").is_none(), "{v}");

        server.close().await;
    });
}

#[test]
fn health_socket_path_too_long_and_unconnectable_listener() {
    let dir = tempfile::tempdir().unwrap();
    let stub = StubEngine::start(dir.path().join("stub.sock"));

    // 1. Path too long for a Unix socket -> exit 2, said clearly, no socket published.
    let long_sock = dir.path().join(format!("{}.sock", "h".repeat(120)));
    let (status_long, stderr_long) = run_serve_expect_exit(
        &[
            "--listen".into(),
            "127.0.0.1:0".into(),
            "--runtime-dir".into(),
            dir.path().join("rt-long").to_str().unwrap().into(),
            "--no-spawn-engine".into(),
            "--engine-socket".into(),
            stub.socket.to_str().unwrap().into(),
            "--health-socket".into(),
            long_sock.to_str().unwrap().into(),
        ],
        Duration::from_secs(10),
    );
    assert_eq!(
        status_long.code(),
        Some(2),
        "path too long must exit 2: {stderr_long}"
    );
    assert!(
        stderr_long.to_lowercase().contains("too long"),
        "path too long error must say so clearly: {stderr_long}"
    );
    assert!(
        !long_sock.exists(),
        "path too long must not leave a socket file"
    );

    // 2. Listener that cannot be connected to (mode 0000) -> exit 1, socket not removed.
    if rustix::process::geteuid().is_root() {
        eprintln!("skipping mode-0000 health socket check: running as root");
    } else {
        let mode0_sock = dir.path().join("mode0.sock");
        let _listener = UnixListener::bind(&mode0_sock).unwrap();
        std::fs::set_permissions(&mode0_sock, std::fs::Permissions::from_mode(0o000)).unwrap();
        let orig_ino = std::fs::symlink_metadata(&mode0_sock).unwrap().ino();

        let (status_m0, stderr_m0) = run_serve_expect_exit(
            &[
                "--listen".into(),
                "127.0.0.1:0".into(),
                "--runtime-dir".into(),
                dir.path().join("rt-mode0").to_str().unwrap().into(),
                "--no-spawn-engine".into(),
                "--engine-socket".into(),
                stub.socket.to_str().unwrap().into(),
                "--health-socket".into(),
                mode0_sock.to_str().unwrap().into(),
            ],
            Duration::from_secs(10),
        );
        assert_eq!(
            status_m0.code(),
            Some(1),
            "unconnectable listener must exit 1: {stderr_m0}"
        );
        assert!(
            mode0_sock.exists(),
            "unconnectable listener socket must not be removed"
        );
        assert_eq!(
            std::fs::symlink_metadata(&mode0_sock).unwrap().ino(),
            orig_ino,
            "unconnectable listener socket must not be replaced"
        );
    }

    // 3. `--no-spawn-engine` beside another `serve` on the same runtime directory names `--health-socket`.
    let shared_rt = dir.path().join("rt-shared");
    let (_serve1, rx1) = spawn_serve(&[
        "--listen".into(),
        "127.0.0.1:0".into(),
        "--runtime-dir".into(),
        shared_rt.to_str().unwrap().into(),
        "--no-spawn-engine".into(),
        "--engine-socket".into(),
        stub.socket.to_str().unwrap().into(),
    ]);
    let _addr1 = wait_listening(&rx1, Duration::from_secs(15));

    let (status_dup, stderr_dup) = run_serve_expect_exit(
        &[
            "--listen".into(),
            "127.0.0.1:0".into(),
            "--runtime-dir".into(),
            shared_rt.to_str().unwrap().into(),
            "--no-spawn-engine".into(),
            "--engine-socket".into(),
            stub.socket.to_str().unwrap().into(),
        ],
        Duration::from_secs(10),
    );
    assert_eq!(
        status_dup.code(),
        Some(1),
        "shared runtime dir collision must exit 1: {stderr_dup}"
    );
    assert!(
        stderr_dup.contains("--health-socket"),
        "shared runtime dir collision must mention --health-socket: {stderr_dup}"
    );

    let help = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .args(["serve", "--help"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(help.status.code(), Some(0));
    let usage = String::from_utf8_lossy(&help.stdout);
    assert!(
        usage.contains("--no-spawn-engine") && usage.contains("--health-socket"),
        "{usage}"
    );
}

/// Starts `serve` from a hard link of the program and holds it, before it starts its engine, reading its
/// configuration from a FIFO. There the file is removed, as an update does, and `replaced` says whether a
/// new one is put at the same path. Returns the running `serve`, its stdout lines and what keeps its files.
fn serve_updated_before_its_engine_starts(
    replaced: bool,
) -> (
    KillOnDrop,
    mpsc::Receiver<String>,
    (tempfile::TempDir, tempfile::TempDir),
) {
    let bin = env!("CARGO_BIN_EXE_tickbrew");
    let scratch = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let program = scratch.path().join("tickbrew");
    std::fs::hard_link(bin, &program).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let fifo = dir.path().join("config.fifo");
    rustix::fs::mknodat(
        rustix::fs::CWD,
        &fifo,
        rustix::fs::FileType::Fifo,
        rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
        0,
    )
    .expect("create config FIFO");

    let mut child = Command::new(&program)
        .args(["serve", "--listen", "127.0.0.1:0", "--config"])
        .arg(&fifo)
        .arg("--runtime-dir")
        .arg(dir.path().join("rt"))
        .arg("--state-dir")
        .arg(dir.path().join("state"))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn tickbrew serve");
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });
    let mut serve = KillOnDrop(child);

    let deadline = Instant::now() + Duration::from_secs(30);
    let mut config = loop {
        assert!(serve.0.try_wait().unwrap().is_none(), "serve ended early");
        match OpenOptions::new()
            .write(true)
            .custom_flags(rustix::fs::OFlags::NONBLOCK.bits() as i32)
            .open(&fifo)
        {
            Ok(file) => break file,
            Err(e) if e.raw_os_error() == Some(rustix::io::Errno::NXIO.raw_os_error()) => {
                assert!(Instant::now() < deadline, "serve never read its config");
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(e) => panic!("opening config FIFO for write: {e}"),
        }
    };
    std::fs::remove_file(&program).unwrap();
    if replaced {
        std::fs::hard_link(bin, &program).unwrap();
    }
    config
        .write_all(
            br#"{"users":[{"name":"carol","token":"tok-carol"}],
            "accounts":[{"id":"ACC-1","owner":"carol","currency":"USD","starting_balance":"1000"}],
            "instruments":[{"symbol":"AAA","tick_size":"0.05","size_increment":"5","quote_currency":"USD",
            "start_price":"50.00","top_size":"20"}]}"#,
        )
        .unwrap();
    drop(config);
    (serve, rx, (dir, scratch))
}

#[test]
fn a_program_replaced_by_an_update_still_starts_its_engine() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (mut serve, rx, _files) = serve_updated_before_its_engine_starts(true);
    wait_listening(&rx, Duration::from_secs(90));
    send_signal(serve.0.id(), "-TERM");
    let status = wait_exit(&mut serve.0, Duration::from_secs(15));
    assert_eq!(status.code(), Some(0), "{status}");
}

#[test]
fn a_program_missing_when_the_engine_is_started_is_retried_and_not_status_2() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (mut serve, _rx, _files) = serve_updated_before_its_engine_starts(false);
    let status = wait_exit(&mut serve.0, Duration::from_secs(30));
    assert_eq!(status.code(), Some(1), "{status}");
}
