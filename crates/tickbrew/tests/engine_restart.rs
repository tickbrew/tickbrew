//! Black-box integration tests for `tickbrew serve` engine supervision and restarts.

#![cfg(target_os = "linux")]

mod common;

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
    os::unix::{fs::PermissionsExt, net::UnixListener},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use common::children_of;

struct SupervisedServe {
    child: Child,
    addr: SocketAddr,
    dir: tempfile::TempDir,
    stderr_lines: Arc<Mutex<Vec<String>>>,
}

impl SupervisedServe {
    fn start(extra: &[String]) -> Self {
        Self::start_in(tempfile::tempdir().unwrap(), extra)
    }

    fn start_in(dir: tempfile::TempDir, extra: &[String]) -> Self {
        let no_spawn = extra.iter().any(|arg| arg == "--no-spawn-engine");
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_tickbrew"));
        cmd.arg("serve")
            .args(["--listen", "127.0.0.1:0"])
            .arg("--runtime-dir")
            .arg(dir.path().join("rt"))
            .arg("--engine-log")
            .arg(dir.path().join("engine.log"));
        if !no_spawn {
            cmd.arg("--state-dir").arg(dir.path().join("state"));
        }
        let mut child = cmd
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
        let stderr_lines = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&stderr_lines);
        std::thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                sink.lock().unwrap().push(line);
            }
        });

        let deadline = Instant::now() + Duration::from_secs(60);
        let addr = loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let line = rx.recv_timeout(left).unwrap_or_else(|_| {
                let err = stderr_lines.lock().unwrap().join("\n");
                panic!("serve never reported its address; stderr:\n{err}");
            });
            if let Some(addr) = line.strip_prefix("tickbrew: listening on http://") {
                break addr.parse().expect("parse listen addr");
            }
        };

        Self {
            child,
            addr,
            dir,
            stderr_lines,
        }
    }

    fn addr(&self) -> SocketAddr {
        self.addr
    }

    fn pid(&self) -> u32 {
        self.child.id()
    }

    fn runtime_dir(&self) -> PathBuf {
        self.dir.path().join("rt")
    }

    fn socket(&self) -> PathBuf {
        self.runtime_dir().join("engine.sock")
    }

    fn engine_log(&self) -> PathBuf {
        self.dir.path().join("engine.log")
    }

    fn previous_engine_log(&self) -> PathBuf {
        self.dir.path().join("engine.log.1")
    }

    fn stderr_snapshot(&self) -> Vec<String> {
        self.stderr_lines.lock().unwrap().clone()
    }

    fn wait_stderr(&self, timeout: Duration, pred: impl Fn(&str) -> bool) -> String {
        let deadline = Instant::now() + timeout;
        loop {
            {
                let lines = self.stderr_lines.lock().unwrap();
                if let Some(found) = lines.iter().find(|l| pred(l)) {
                    return found.clone();
                }
            }
            if Instant::now() >= deadline {
                let lines = self.stderr_snapshot().join("\n");
                panic!("timed out waiting for stderr match; stderr so far:\n{lines}");
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    fn terminate_and_wait(&mut self, timeout: Duration) -> std::process::ExitStatus {
        send_signal(self.pid(), "-TERM");
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            if Instant::now() >= deadline {
                let _ = self.child.kill();
                let status = self.child.wait().unwrap();
                panic!("serve did not exit after SIGTERM within {timeout:?} (killed: {status})");
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }
}

impl Drop for SupervisedServe {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            send_signal(self.pid(), "-TERM");
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                if self.child.try_wait().ok().flatten().is_some() {
                    return;
                }
                std::thread::sleep(Duration::from_millis(25));
            }
            let _ = self.child.kill();
            let _ = self.child.wait();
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

fn send_signal(pid: u32, signal: &str) {
    let status = Command::new("kill")
        .args([signal, &pid.to_string()])
        .status()
        .expect("run kill");
    assert!(status.success(), "kill {signal} {pid} failed: {status}");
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

fn cmdline_of(pid: u32) -> Vec<String> {
    let raw = std::fs::read(format!("/proc/{pid}/cmdline")).expect("read /proc/<pid>/cmdline");
    raw.split(|&b| b == 0)
        .filter(|s| !s.is_empty())
        .map(|s| String::from_utf8_lossy(s).into_owned())
        .collect()
}

fn mode(path: &Path) -> u32 {
    std::fs::symlink_metadata(path)
        .unwrap()
        .permissions()
        .mode()
        & 0o777
}

async fn socket_peer_pid_async(socket: &Path) -> Option<u32> {
    let stream = tokio::net::UnixStream::connect(socket).await.ok()?;
    let pid = stream.peer_cred().ok()?.pid()?;
    u32::try_from(pid).ok()
}

fn socket_peer_pid(socket: &Path) -> Option<u32> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .unwrap();
    rt.block_on(socket_peer_pid_async(socket))
}

fn wait_for_engine_pid(serve: &SupervisedServe, exclude: Option<u32>, timeout: Duration) -> u32 {
    let deadline = Instant::now() + timeout;
    loop {
        let kids: Vec<u32> = children_of(serve.pid())
            .into_iter()
            .filter(|&p| Some(p) != exclude && pid_alive(p))
            .collect();
        if let Some(&pid) = kids.first()
            && socket_peer_pid(&serve.socket()) == Some(pid)
        {
            return pid;
        }
        if Instant::now() >= deadline {
            let err = serve.stderr_snapshot().join("\n");
            panic!(
                "timed out waiting for listening engine child (exclude={exclude:?}, children={kids:?}); stderr:\n{err}"
            );
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn wait_until_no_children(serve: &SupervisedServe, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        if children_of(serve.pid()).is_empty() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "child still present under serve: {:?}",
            children_of(serve.pid())
        );
        std::thread::sleep(Duration::from_millis(25));
    }
}

#[test]
fn engine_killed_once_comes_back_with_new_pid_same_args_and_rotated_log() {
    let mut serve = SupervisedServe::start(&[
        "--engine-arg".into(),
        "--seed".into(),
        "--engine-arg".into(),
        "777".into(),
        "--engine-arg".into(),
        "--interval-ms".into(),
        "--engine-arg".into(),
        "150".into(),
    ]);
    let pid1 = wait_for_engine_pid(&serve, None, Duration::from_secs(10));
    let cmdline1 = cmdline_of(pid1);
    assert!(cmdline1.iter().any(|a| a == "--seed"), "{cmdline1:?}");
    assert!(cmdline1.iter().any(|a| a == "777"), "{cmdline1:?}");
    assert!(
        cmdline1.iter().any(|a| a == "--exit-on-stdin-eof"),
        "{cmdline1:?}"
    );
    let log1_before = std::fs::read_to_string(serve.engine_log()).unwrap();
    assert!(
        !log1_before.is_empty(),
        "first engine log should have output"
    );

    let killed_at = Instant::now();
    send_signal(pid1, "-KILL");

    let pid2 = wait_for_engine_pid(&serve, Some(pid1), Duration::from_secs(15));
    assert_ne!(pid2, pid1);
    assert!(
        killed_at.elapsed() >= Duration::from_millis(900),
        "first restart should wait ~1 s, elapsed={:?}",
        killed_at.elapsed()
    );
    assert_eq!(
        cmdline_of(pid2),
        cmdline1,
        "restarted engine must keep exact same arguments"
    );

    let prev_log = serve.previous_engine_log();
    assert!(prev_log.exists(), "previous log <engine log>.1 must exist");
    assert_eq!(mode(&prev_log), 0o600, "<engine log>.1 must be mode 0600");
    assert_eq!(mode(&serve.engine_log()), 0o600);
    let prev_content = std::fs::read_to_string(&prev_log).unwrap();
    assert!(
        prev_content.contains(&log1_before),
        "previous log should contain first engine's output"
    );

    let stderr = serve.stderr_snapshot().join("\n");
    assert!(
        stderr.contains("signal 9") && stderr.contains(&serve.engine_log().display().to_string()),
        "stderr should report exit status and log path:\n{stderr}"
    );

    // Shutting down serve removes the restarted child's socket and leaves no engine behind.
    let status = serve.terminate_and_wait(Duration::from_secs(10));
    assert!(status.success(), "serve exit status: {status}");
    assert!(!pid_alive(pid2), "restarted engine must not outlive serve");
    assert!(
        !serve.socket().exists(),
        "restarted engine's socket must be removed on serve shutdown"
    );
}

#[test]
fn four_kills_stop_automatic_restarts() {
    let mut serve = SupervisedServe::start(&[]);
    let pid1 = wait_for_engine_pid(&serve, None, Duration::from_secs(10));

    // Kill #1 -> restarts after 1 s.
    send_signal(pid1, "-KILL");
    let pid2 = wait_for_engine_pid(&serve, Some(pid1), Duration::from_secs(15));
    assert_ne!(pid2, pid1);

    // Kill #2 -> restarts after 5 s.
    let second_kill = Instant::now();
    send_signal(pid2, "-KILL");
    let pid3 = wait_for_engine_pid(&serve, Some(pid2), Duration::from_secs(20));
    assert_ne!(pid3, pid2);
    assert!(
        second_kill.elapsed() >= Duration::from_millis(4800),
        "second restart should wait ~5 s, elapsed={:?}",
        second_kill.elapsed()
    );

    // Only one rotated log (<log>.1), never <log>.2.
    assert!(serve.previous_engine_log().exists());
    assert_eq!(mode(&serve.previous_engine_log()), 0o600);
    let log2 = serve.dir.path().join("engine.log.2");
    assert!(!log2.exists(), "only one rotated log (.1) should be kept");

    // Kill #3 -> restarts after 30 s.
    let third_kill = Instant::now();
    send_signal(pid3, "-KILL");
    let pid4 = wait_for_engine_pid(&serve, Some(pid3), Duration::from_secs(45));
    assert_ne!(pid4, pid3);
    assert!(
        third_kill.elapsed() >= Duration::from_millis(29_800),
        "third restart should wait ~30 s, elapsed={:?}",
        third_kill.elapsed()
    );

    // Kill #4 -> stops automatic restarts.
    send_signal(pid4, "-KILL");
    let stop_line = serve.wait_stderr(Duration::from_secs(10), |line| line.contains("stopped"));
    assert!(stop_line.contains("4 times"), "{stop_line}");

    wait_until_no_children(&serve, Duration::from_secs(5));
    // Verify no 5th engine starts during a quiet window, and serve itself stays up.
    let quiet_until = Instant::now() + Duration::from_millis(1500);
    while Instant::now() < quiet_until {
        assert!(
            children_of(serve.pid()).is_empty(),
            "no engine should start after 4 exits"
        );
        assert!(
            serve.child.try_wait().unwrap().is_none(),
            "serve should stay alive while engine is stopped"
        );
        std::thread::sleep(Duration::from_millis(50));
    }

    let status = serve.terminate_and_wait(Duration::from_secs(10));
    assert!(status.success(), "{status}");
}

#[test]
fn exit_status_two_stops_immediately() {
    let mut serve = SupervisedServe::start(&[]);
    let pid1 = wait_for_engine_pid(&serve, None, Duration::from_secs(10));

    // Corrupt the engine config file so the restarted engine fails with configuration error (exit 2).
    std::fs::write(
        serve.runtime_dir().join("engine-config.json"),
        "{invalid json",
    )
    .unwrap();
    send_signal(pid1, "-KILL");

    let exit2_line = serve.wait_stderr(Duration::from_secs(15), |line| line.contains("exit 2"));
    assert!(
        exit2_line.contains(&serve.engine_log().display().to_string()),
        "exit line should name the log: {exit2_line}"
    );
    let stop_line = serve.wait_stderr(Duration::from_secs(5), |line| line.contains("stopped"));
    assert!(
        stop_line.contains('2') || stop_line.contains("configuration"),
        "{stop_line}"
    );

    wait_until_no_children(&serve, Duration::from_secs(5));
    let quiet_until = Instant::now() + Duration::from_millis(1500);
    while Instant::now() < quiet_until {
        assert!(
            children_of(serve.pid()).is_empty(),
            "exit status 2 must stop restarts at once"
        );
        assert!(serve.child.try_wait().unwrap().is_none());
        std::thread::sleep(Duration::from_millis(50));
    }

    let status = serve.terminate_and_wait(Duration::from_secs(10));
    assert!(status.success(), "{status}");
}

#[test]
fn foreign_listener_on_socket_stops_restarts_and_is_not_removed_on_shutdown() {
    let mut serve = SupervisedServe::start(&[]);
    let pid1 = wait_for_engine_pid(&serve, None, Duration::from_secs(10));

    // Take over the socket path before killing pid1 so this test never depends on racing the 1 s wait.
    let socket = serve.socket();
    let _ = std::fs::remove_file(&socket);
    let _foreign = UnixListener::bind(&socket).expect("bind foreign listener");

    send_signal(pid1, "-KILL");
    wait_until_no_children(&serve, Duration::from_secs(5));

    let expected_cause = format!("another engine is listening on {}", socket.display());
    let stop_line = serve.wait_stderr(Duration::from_secs(10), |line| {
        line.contains(&expected_cause)
    });
    assert!(stop_line.contains("stopped"), "{stop_line}");
    assert!(
        children_of(serve.pid()).is_empty(),
        "no engine child should start when a foreign listener holds the socket"
    );

    let status = serve.terminate_and_wait(Duration::from_secs(10));
    assert!(status.success(), "{status}");
    assert!(
        socket.exists(),
        "serve must not remove a foreign listener's socket on shutdown"
    );
    assert!(
        std::os::unix::net::UnixStream::connect(&socket).is_ok(),
        "foreign listener should still be reachable after serve shuts down"
    );
}

#[test]
fn sigterm_during_wait_leaves_no_engine_and_no_socket() {
    let mut serve = SupervisedServe::start(&[]);
    let pid1 = wait_for_engine_pid(&serve, None, Duration::from_secs(10));

    send_signal(pid1, "-KILL");
    // Wait until the supervisor logs the restart wait (we are inside the 1 s backoff window).
    serve.wait_stderr(Duration::from_secs(5), |line| {
        line.contains("restarting engine")
    });

    let status = serve.terminate_and_wait(Duration::from_secs(10));
    assert!(
        status.success(),
        "serve should exit cleanly on SIGTERM: {status}"
    );
    assert!(!pid_alive(pid1), "killed engine should be reaped");
    assert!(
        !serve.socket().exists(),
        "stale socket from our dead engine must be removed when SIGTERM arrives during the wait"
    );
    assert!(
        children_of(serve.pid()).is_empty(),
        "no engine child may be started after SIGTERM"
    );
}

#[test]
fn sigterm_while_restarted_child_starts_leaves_no_engine_and_no_socket() {
    let mut serve = SupervisedServe::start(&[]);
    let pid1 = wait_for_engine_pid(&serve, None, Duration::from_secs(10));

    send_signal(pid1, "-KILL");
    // Wait until the supervisor actually spawns the replacement engine (still starting up).
    serve.wait_stderr(Duration::from_secs(10), |line| {
        line.contains("starting engine")
    });
    let starting_kids = children_of(serve.pid());

    let status = serve.terminate_and_wait(Duration::from_secs(10));
    assert!(
        status.success(),
        "serve should exit cleanly on SIGTERM while child starts: {status}"
    );
    for kid in starting_kids {
        assert!(
            !pid_alive(kid),
            "starting engine child {kid} must not outlive serve"
        );
    }
    assert!(
        !serve.socket().exists(),
        "socket must be removed when SIGTERM arrives while child starts"
    );
    assert!(children_of(serve.pid()).is_empty());
}

#[test]
fn no_spawn_engine_starts_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("ext.sock");
    let settings = dir.path().join("settings.json");

    let mut ext_engine = KillOnDrop(
        Command::new(env!("CARGO_BIN_EXE_tickbrew"))
            .arg("engine")
            .arg("--socket")
            .arg(&socket)
            .arg("--settings-file")
            .arg(&settings)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn external engine"),
    );

    // Wait for the external engine to listen.
    let deadline = Instant::now() + Duration::from_secs(30);
    while std::os::unix::net::UnixStream::connect(&socket).is_err() {
        assert!(
            Instant::now() < deadline,
            "external engine never listened on {}",
            socket.display()
        );
        std::thread::sleep(Duration::from_millis(50));
    }

    let mut serve = SupervisedServe::start(&[
        "--no-spawn-engine".into(),
        "--engine-socket".into(),
        socket.to_str().unwrap().into(),
    ]);
    assert!(
        children_of(serve.pid()).is_empty(),
        "--no-spawn-engine must spawn no child"
    );

    // Kill the external engine and verify serve starts nothing.
    let _ = ext_engine.0.kill();
    let _ = ext_engine.0.wait();

    let quiet_until = Instant::now() + Duration::from_millis(1500);
    while Instant::now() < quiet_until {
        assert!(
            children_of(serve.pid()).is_empty(),
            "--no-spawn-engine must never restart a dead external engine"
        );
        assert!(
            std::os::unix::net::UnixStream::connect(&socket).is_err(),
            "no new listener should appear on external socket"
        );
        std::thread::sleep(Duration::from_millis(50));
    }

    let status = serve.terminate_and_wait(Duration::from_secs(10));
    assert!(status.success(), "{status}");
}

#[tokio::test]
async fn handle_start_restarts_stopped_engine_clears_count_refuses_running_and_deduplicates_concurrent_calls()
 {
    use tickbrew::engine_supervisor::{EngineSupervisor, RestartPolicy, SpawnSpec};
    use tickbrew_gateway::engine_process::{self, EngineProcess, EngineProcessState};

    const STOP_AFTER_ONE: RestartPolicy = RestartPolicy {
        waits: &[Duration::from_secs(1)],
        window: Duration::from_secs(600),
        max_exits: 1,
        start_warning: Duration::from_secs(30),
    };

    let dir = tempfile::tempdir().unwrap();
    let rt = dir.path().join("rt");
    let state = dir.path().join("state");
    std::fs::create_dir_all(&rt).unwrap();
    std::fs::create_dir_all(&state).unwrap();
    let socket = rt.join("engine.sock");
    let engine_config = rt.join("engine-config.json");
    let config = tickbrew_gateway::config::Config::dev(socket.clone());
    std::fs::write(&engine_config, config.engine_config_json()).unwrap();
    let log = dir.path().join("engine.log");

    let (sup_channels, control) = engine_process::channel(EngineProcess {
        state: EngineProcessState::Starting,
        cause: None,
        exits: Vec::new(),
        next_start_at: None,
        pid: None,
    });
    let spec = SpawnSpec {
        executable: PathBuf::from(env!("CARGO_BIN_EXE_tickbrew")),
        socket: socket.clone(),
        engine_config,
        settings_file: state.join("account-settings.json"),
        extra_args: Vec::new(),
        log: log.clone(),
    };

    let (mut supervisor, mut startup_exit_rx) =
        EngineSupervisor::start(spec, STOP_AFTER_ONE, sup_channels)
            .await
            .expect("start supervisor");

    // Wait for the initial engine to listen on its socket, then confirm startup.
    let deadline = Instant::now() + Duration::from_secs(30);
    while tokio::net::UnixStream::connect(&socket).await.is_err() {
        assert!(Instant::now() < deadline, "initial engine never listened");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    supervisor
        .confirm_started(&mut startup_exit_rx)
        .await
        .expect("confirm startup");

    let running = control.watch.borrow().clone();
    assert_eq!(running.state, EngineProcessState::Running);
    let pid1 = running.pid.expect("running engine has pid");
    let json = serde_json::to_value(&running).unwrap();
    assert!(
        json.get("pid").is_none(),
        "pid must never serialize: {json}"
    );

    // Refused while running.
    let err = control.handle.start().await.unwrap_err();
    assert!(err.reason.contains("running"), "{err}");

    // Kill once -> policy stops immediately (max_exits = 1).
    send_signal(pid1, "-KILL");
    let mut watch = control.watch.clone();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if watch.borrow().state == EngineProcessState::Stopped {
                break;
            }
            watch.changed().await.unwrap();
        }
    })
    .await
    .expect("timed out waiting for Stopped");

    let stopped = watch.borrow().clone();
    assert_eq!(stopped.exits.len(), 1);
    assert!(stopped.cause.is_some());
    assert_eq!(stopped.pid, None);

    // Two concurrent start() calls: only one succeeds and only one engine starts.
    let (r1, r2) = tokio::join!(control.handle.start(), control.handle.start());
    match (r1, r2) {
        (Ok(()), Err(refused)) | (Err(refused), Ok(())) => {
            assert!(!refused.reason.is_empty(), "refusal must carry a reason");
        }
        other => panic!("expected one Ok and one Err from concurrent start() calls, got {other:?}"),
    }

    // Wait for the newly started engine to become Running with exits cleared.
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if watch.borrow().state == EngineProcessState::Running {
                break;
            }
            watch.changed().await.unwrap();
        }
    })
    .await
    .expect("timed out waiting for restarted engine to run");

    let restarted = watch.borrow().clone();
    let pid2 = restarted.pid.expect("restarted engine has pid");
    assert_ne!(pid2, pid1);
    assert!(
        restarted.exits.is_empty(),
        "manual start() must clear the exit count: {:?}",
        restarted.exits
    );
    assert_eq!(restarted.cause, None);
    assert_eq!(restarted.next_start_at, None);
    assert_eq!(socket_peer_pid_async(&socket).await, Some(pid2));

    // Shut down supervisor: kills engine and removes socket.
    supervisor.shutdown().await;
    assert!(!pid_alive(pid2), "engine must be stopped on shutdown");
    assert!(!socket.exists(), "socket must be removed on shutdown");
}

fn http_get_whoami(addr: SocketAddr, timeout: Duration) -> std::io::Result<String> {
    let mut stream = TcpStream::connect_timeout(&addr, timeout)?;
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    stream.write_all(
        b"GET /v1/whoami HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer dev-alice\r\nConnection: close\r\n\r\n",
    )?;
    let mut response = String::new();
    stream.read_to_string(&mut response)?;
    Ok(response)
}

fn bind_full_backlog_listener(
    socket: &Path,
) -> (
    tokio::net::UnixListener,
    Vec<tokio::net::UnixStream>,
    tokio::runtime::Runtime,
) {
    let _ = std::fs::remove_file(socket);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (listener, fillers) = rt.block_on(async {
        let sock = tokio::net::UnixSocket::new_stream().expect("create unix socket");
        sock.bind(socket).expect("bind foreign listener");
        let listener = sock.listen(1).expect("listen with backlog 1");
        let mut conns = Vec::new();
        for _ in 0..32 {
            match tokio::time::timeout(
                Duration::from_millis(50),
                tokio::net::UnixStream::connect(socket),
            )
            .await
            {
                Ok(Ok(stream)) => conns.push(stream),
                Ok(Err(e)) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    return (listener, conns);
                }
                Err(_) => return (listener, conns),
                Ok(Err(e)) => panic!("unexpected error while filling socket backlog: {e}"),
            }
        }
        panic!("could not fill UnixListener(backlog=1) after 32 connections");
    });
    assert!(
        !fillers.is_empty(),
        "expected at least one queued connection to fill backlog"
    );
    (listener, fillers, rt)
}

fn write_sleep_script(dir: &Path) -> PathBuf {
    let script = dir.join("fake-engine.sh");
    std::fs::write(&script, "#!/bin/sh\nexec sleep 60\n").unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).unwrap();
    script
}

#[test]
fn foreign_listener_with_full_backlog_does_not_block_gateway_or_sigterm() {
    let mut serve = SupervisedServe::start(&[]);
    let pid1 = wait_for_engine_pid(&serve, None, Duration::from_secs(10));

    // Replace the socket before killing pid1 so this test never races the 1 s backoff wait.
    let socket = serve.socket();
    let (_foreign, _fillers, _rt) = bind_full_backlog_listener(&socket);

    send_signal(pid1, "-KILL");

    let expected_cause = format!("another engine is listening on {}", socket.display());
    let stop_line = serve.wait_stderr(Duration::from_secs(6), |line| {
        line.contains(&expected_cause)
    });
    assert!(stop_line.contains("stopped"), "{stop_line}");

    // The Gateway must still answer promptly on the single-threaded runtime.
    let whoami = http_get_whoami(serve.addr(), Duration::from_secs(2))
        .expect("Gateway must keep answering while foreign listener has full backlog");
    assert!(whoami.contains("200 OK"), "{whoami}");
    assert!(whoami.contains("alice"), "{whoami}");

    // SIGTERM must end serve cleanly.
    let status = serve.terminate_and_wait(Duration::from_secs(5));
    assert!(status.success(), "{status}");
    assert!(
        socket.exists(),
        "serve must not remove a foreign listener's socket on shutdown"
    );
}

#[tokio::test]
async fn starting_probes_socket_only_once_per_new_file_identity() {
    use tickbrew::engine_supervisor::{EngineSupervisor, RestartPolicy, SpawnSpec};
    use tickbrew_gateway::engine_process::{self, EngineProcess, EngineProcessState};

    const FAST_RESTART: RestartPolicy = RestartPolicy {
        waits: &[Duration::from_millis(50)],
        window: Duration::from_secs(600),
        max_exits: 3,
        start_warning: Duration::from_secs(30),
    };

    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let fake_exe = write_sleep_script(dir.path());
    let (sup_channels, control) = engine_process::channel(EngineProcess {
        state: EngineProcessState::Starting,
        cause: None,
        exits: Vec::new(),
        next_start_at: None,
        pid: None,
    });
    let spec = SpawnSpec {
        executable: fake_exe,
        socket: socket.clone(),
        engine_config: dir.path().join("engine-config.json"),
        settings_file: dir.path().join("settings.json"),
        extra_args: Vec::new(),
        log: dir.path().join("engine.log"),
    };
    let (mut supervisor, mut startup_exit_rx) =
        EngineSupervisor::start(spec, FAST_RESTART, sup_channels)
            .await
            .unwrap();
    supervisor
        .confirm_started(&mut startup_exit_rx)
        .await
        .unwrap();
    let pid1 = control.watch.borrow().pid.unwrap();

    // Kill initial child so supervisor restarts into Phase::Starting.
    send_signal(pid1, "-KILL");
    let mut watch = control.watch.clone();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let s = watch.borrow().clone();
            if s.state == EngineProcessState::Starting && s.pid.is_some() && s.pid != Some(pid1) {
                break;
            }
            watch.changed().await.unwrap();
        }
    })
    .await
    .expect("timed out waiting for restarted child to enter Starting");

    // Bind a counting listener on the socket while the restarted child is in Starting.
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let accepts = Arc::new(AtomicUsize::new(0));
    let accepts_task = Arc::clone(&accepts);
    let accept_handle = tokio::spawn(async move {
        while listener.accept().await.is_ok() {
            accepts_task.fetch_add(1, Ordering::SeqCst);
        }
    });

    tokio::time::sleep(Duration::from_millis(300)).await;
    let count = accepts.load(Ordering::SeqCst);
    accept_handle.abort();
    supervisor.shutdown().await;

    assert_eq!(
        count, 1,
        "Starting must probe a new socket file once and not again once its owner is known, got {count} connections"
    );
}

#[tokio::test]
async fn published_exits_are_pruned_on_later_state_change_without_exit() {
    use tickbrew::engine_supervisor::{EngineSupervisor, RestartPolicy, SpawnSpec};
    use tickbrew_gateway::engine_process::{self, EngineProcess, EngineProcessState};

    const SHORT_WINDOW: RestartPolicy = RestartPolicy {
        waits: &[Duration::from_millis(120)],
        window: Duration::from_millis(50),
        max_exits: 3,
        start_warning: Duration::from_secs(30),
    };

    let dir = tempfile::tempdir().unwrap();
    let rt = dir.path().join("rt");
    let state = dir.path().join("state");
    std::fs::create_dir_all(&rt).unwrap();
    std::fs::create_dir_all(&state).unwrap();
    let socket = rt.join("engine.sock");
    let engine_config = rt.join("engine-config.json");
    let config = tickbrew_gateway::config::Config::dev(socket.clone());
    std::fs::write(&engine_config, config.engine_config_json()).unwrap();

    let (sup_channels, control) = engine_process::channel(EngineProcess {
        state: EngineProcessState::Starting,
        cause: None,
        exits: Vec::new(),
        next_start_at: None,
        pid: None,
    });
    let spec = SpawnSpec {
        executable: PathBuf::from(env!("CARGO_BIN_EXE_tickbrew")),
        socket: socket.clone(),
        engine_config,
        settings_file: state.join("account-settings.json"),
        extra_args: Vec::new(),
        log: dir.path().join("engine.log"),
    };

    let (mut supervisor, mut startup_exit_rx) =
        EngineSupervisor::start(spec, SHORT_WINDOW, sup_channels)
            .await
            .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while tokio::net::UnixStream::connect(&socket).await.is_err() {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    supervisor
        .confirm_started(&mut startup_exit_rx)
        .await
        .unwrap();
    let pid1 = control.watch.borrow().pid.unwrap();

    // Kill initial child. Real engine restart takes > 300 ms, so by the time it transitions to
    // Running (a state change without an exit), the first exit is older than SHORT_WINDOW.
    send_signal(pid1, "-KILL");
    let mut watch = control.watch.clone();
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let s = watch.borrow().clone();
            if s.state == EngineProcessState::Running && s.pid.is_some() && s.pid != Some(pid1) {
                break;
            }
            watch.changed().await.unwrap();
        }
    })
    .await
    .expect("timed out waiting for restarted engine to run");

    let running = watch.borrow().clone();
    supervisor.shutdown().await;

    assert!(
        running.exits.is_empty(),
        "stale exits older than window must be pruned when state changes to Running: {:?}",
        running.exits
    );
}

#[tokio::test]
async fn engine_that_never_listens_stays_starting_with_cause_and_is_not_killed() {
    use tickbrew::engine_supervisor::{DEFAULT_POLICY, EngineSupervisor, RestartPolicy, SpawnSpec};
    use tickbrew_gateway::engine_process::{self, EngineProcess, EngineProcessState};

    assert_eq!(DEFAULT_POLICY.start_warning, Duration::from_secs(30));

    const SHORT_WARN: RestartPolicy = RestartPolicy {
        waits: &[Duration::from_millis(50)],
        window: Duration::from_secs(600),
        max_exits: 3,
        start_warning: Duration::from_millis(200),
    };

    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let fake_exe = write_sleep_script(dir.path());
    let (sup_channels, control) = engine_process::channel(EngineProcess {
        state: EngineProcessState::Starting,
        cause: None,
        exits: Vec::new(),
        next_start_at: None,
        pid: None,
    });
    let spec = SpawnSpec {
        executable: fake_exe,
        socket,
        engine_config: dir.path().join("engine-config.json"),
        settings_file: dir.path().join("settings.json"),
        extra_args: Vec::new(),
        log: dir.path().join("engine.log"),
    };
    let (mut supervisor, mut startup_exit_rx) =
        EngineSupervisor::start(spec, SHORT_WARN, sup_channels)
            .await
            .unwrap();
    supervisor
        .confirm_started(&mut startup_exit_rx)
        .await
        .unwrap();
    let pid1 = control.watch.borrow().pid.unwrap();

    send_signal(pid1, "-KILL");
    let mut watch = control.watch.clone();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let s = watch.borrow().clone();
            if s.state == EngineProcessState::Starting && s.cause.is_some() {
                break;
            }
            watch.changed().await.unwrap();
        }
    })
    .await
    .expect("timed out waiting for starting warning cause after start_warning");

    let warned = watch.borrow().clone();
    assert_eq!(warned.state, EngineProcessState::Starting);
    assert_eq!(
        warned.cause.as_deref(),
        Some("the engine has not opened its socket after 30 s")
    );
    let pid2 = warned.pid.expect("starting child must keep its pid");
    assert_ne!(pid2, pid1);
    assert!(pid_alive(pid2), "slow starting child must not be killed");

    // Stays Starting and child stays alive (no second transition / no kill).
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(pid_alive(pid2), "child must still not be killed");
    assert_eq!(watch.borrow().state, EngineProcessState::Starting);

    supervisor.shutdown().await;
    assert!(!pid_alive(pid2));
}

#[test]
fn full_backlog_foreign_listener_stops_supervisor_on_single_thread_runtime() {
    use tickbrew::engine_supervisor::{EngineSupervisor, RestartPolicy, SpawnSpec};
    use tickbrew_gateway::engine_process::{self, EngineProcess, EngineProcessState};

    const FAST_RESTART: RestartPolicy = RestartPolicy {
        waits: &[Duration::from_millis(50)],
        window: Duration::from_secs(600),
        max_exits: 3,
        start_warning: Duration::from_secs(30),
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("engine.sock");
        let fake_exe = write_sleep_script(dir.path());
        let (sup_channels, control) = engine_process::channel(EngineProcess {
            state: EngineProcessState::Starting,
            cause: None,
            exits: Vec::new(),
            next_start_at: None,
            pid: None,
        });
        let spec = SpawnSpec {
            executable: fake_exe,
            socket: socket.clone(),
            engine_config: dir.path().join("engine-config.json"),
            settings_file: dir.path().join("settings.json"),
            extra_args: Vec::new(),
            log: dir.path().join("engine.log"),
        };
        let (mut supervisor, mut startup_exit_rx) =
            EngineSupervisor::start(spec, FAST_RESTART, sup_channels)
                .await
                .unwrap();
        supervisor
            .confirm_started(&mut startup_exit_rx)
            .await
            .unwrap();
        let pid1 = control.watch.borrow().pid.unwrap();

        // Bind a full-backlog foreign listener on the socket before killing pid1.
        let sock = tokio::net::UnixSocket::new_stream().unwrap();
        sock.bind(&socket).unwrap();
        let _foreign = sock.listen(1).unwrap();
        let mut fillers = Vec::new();
        for _ in 0..32 {
            match tokio::time::timeout(
                Duration::from_millis(50),
                tokio::net::UnixStream::connect(&socket),
            )
            .await
            {
                Ok(Ok(s)) => fillers.push(s),
                Ok(Err(e)) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(_) => break,
                Ok(Err(e)) => panic!("unexpected error filling backlog: {e}"),
            }
        }
        assert!(!fillers.is_empty());

        // A concurrent task on this same current_thread runtime must keep ticking.
        let ticks = Arc::new(AtomicUsize::new(0));
        let ticks_bg = Arc::clone(&ticks);
        let ticker = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(10)).await;
                ticks_bg.fetch_add(1, Ordering::SeqCst);
            }
        });

        send_signal(pid1, "-KILL");
        let mut watch = control.watch.clone();
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if watch.borrow().state == EngineProcessState::Stopped {
                    break;
                }
                watch.changed().await.unwrap();
            }
        })
        .await
        .expect("supervisor must reach Stopped without blocking the current_thread runtime");

        let stopped = watch.borrow().clone();
        assert_eq!(stopped.state, EngineProcessState::Stopped);
        assert!(
            stopped
                .cause
                .as_deref()
                .is_some_and(|c| c.contains("another engine is listening")),
            "{stopped:?}"
        );
        assert!(
            ticks.load(Ordering::SeqCst) > 0,
            "concurrent task on the single-threaded runtime must keep making progress"
        );

        ticker.abort();
        supervisor.shutdown().await;
        assert!(socket.exists(), "foreign socket must not be removed");
    });
}

#[test]
fn sigkill_of_serve_during_wait_leaves_no_engine() {
    let mut serve = SupervisedServe::start(&[]);
    let pid1 = wait_for_engine_pid(&serve, None, Duration::from_secs(10));

    send_signal(pid1, "-KILL");
    serve.wait_stderr(Duration::from_secs(5), |line| {
        line.contains("restarting engine")
    });
    wait_until_no_children(&serve, Duration::from_secs(5));

    send_signal(serve.pid(), "-KILL");
    let status = serve.child.wait().unwrap();
    assert!(!status.success(), "SIGKILL must terminate serve: {status}");

    // Wait past the 1 s backoff window and confirm no engine started or listens.
    std::thread::sleep(Duration::from_millis(1300));
    assert!(!pid_alive(pid1), "original engine must be gone");
    assert_eq!(
        socket_peer_pid(&serve.socket()),
        None,
        "no engine may be listening after SIGKILL of serve during wait"
    );
}

#[test]
fn sigkill_of_serve_with_restarted_engine_leaves_no_engine() {
    let mut serve = SupervisedServe::start(&[]);
    let pid1 = wait_for_engine_pid(&serve, None, Duration::from_secs(10));

    send_signal(pid1, "-KILL");
    let pid2 = wait_for_engine_pid(&serve, Some(pid1), Duration::from_secs(15));
    assert_ne!(pid2, pid1);
    assert!(pid_alive(pid2));

    // SIGKILL of serve closes the stdin pipe; the restarted engine (`--exit-on-stdin-eof`) exits.
    send_signal(serve.pid(), "-KILL");
    let status = serve.child.wait().unwrap();
    assert!(!status.success(), "SIGKILL must terminate serve: {status}");

    let deadline = Instant::now() + Duration::from_secs(10);
    while pid_alive(pid2) {
        assert!(
            Instant::now() < deadline,
            "restarted engine {pid2} outlived SIGKILL of serve"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(!pid_alive(pid1));
    assert!(!pid_alive(pid2));
    assert_eq!(socket_peer_pid(&serve.socket()), None);
}

#[test]
fn busy_child_socket_probe_repeats_once_per_second_and_reaches_running() {
    const MARKER: &str = "TICKBREW_BUSY_SOCKET_CHILD_PATH";
    if let Ok(socket_path) = std::env::var(MARKER) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let socket = PathBuf::from(socket_path);
            let _ = std::fs::remove_file(&socket);
            let sock = tokio::net::UnixSocket::new_stream().unwrap();
            sock.bind(&socket).unwrap();
            let listener = sock.listen(1).unwrap();
            let mut fillers = Vec::new();
            for _ in 0..32 {
                match tokio::time::timeout(
                    Duration::from_millis(50),
                    tokio::net::UnixStream::connect(&socket),
                )
                .await
                {
                    Ok(Ok(s)) => fillers.push(s),
                    Ok(Err(e)) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                    Err(_) => break,
                    Ok(Err(e)) => panic!("unexpected backlog fill error: {e}"),
                }
            }
            // Hold backlog full long enough for the supervisor's initial probe to see BusyListener.
            tokio::time::sleep(Duration::from_millis(450)).await;
            drop(fillers);
            let until = Instant::now() + Duration::from_secs(10);
            while Instant::now() < until {
                if let Ok(Ok((stream, _))) =
                    tokio::time::timeout(Duration::from_millis(100), listener.accept()).await
                {
                    drop(stream);
                }
            }
        });
        return;
    }

    use tickbrew::engine_supervisor::{EngineSupervisor, RestartPolicy, SpawnSpec};
    use tickbrew_gateway::engine_process::{self, EngineProcess, EngineProcessState};

    const FAST_RESTART: RestartPolicy = RestartPolicy {
        waits: &[Duration::from_millis(50)],
        window: Duration::from_secs(600),
        max_exits: 3,
        start_warning: Duration::from_secs(30),
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("engine.sock");
        let marker_file = dir.path().join("first-spawn-done");
        let exe = std::env::current_exe().unwrap();
        let wrapper = dir.path().join("busy-engine.sh");
        let script = format!(
            "#!/bin/sh\nif [ ! -f '{marker}' ]; then\n  exec sleep 60\nfi\nexport {env_var}='{sock}'\nexec '{exe}' --exact busy_child_socket_probe_repeats_once_per_second_and_reaches_running --nocapture\n",
            marker = marker_file.display(),
            env_var = MARKER,
            sock = socket.display(),
            exe = exe.display(),
        );
        std::fs::write(&wrapper, script).unwrap();
        std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700)).unwrap();

        let (sup_channels, control) = engine_process::channel(EngineProcess {
            state: EngineProcessState::Starting,
            cause: None,
            exits: Vec::new(),
            next_start_at: None,
            pid: None,
        });
        let spec = SpawnSpec {
            executable: wrapper,
            socket: socket.clone(),
            engine_config: dir.path().join("engine-config.json"),
            settings_file: dir.path().join("settings.json"),
            extra_args: Vec::new(),
            log: dir.path().join("engine.log"),
        };
        let (mut supervisor, mut startup_exit_rx) =
            EngineSupervisor::start(spec, FAST_RESTART, sup_channels)
                .await
                .unwrap();
        supervisor
            .confirm_started(&mut startup_exit_rx)
            .await
            .unwrap();
        let pid1 = control.watch.borrow().pid.unwrap();

        // Switch the wrapper to the busy-socket child before killing pid1.
        std::fs::write(&marker_file, "ready").unwrap();
        // Kill initial child so supervisor spawns the 2nd child whose socket starts busy.
        send_signal(pid1, "-KILL");
        let mut watch = control.watch.clone();
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let s = watch.borrow().clone();
                if s.state == EngineProcessState::Starting && s.pid.is_some() && s.pid != Some(pid1) {
                    break;
                }
                watch.changed().await.unwrap();
            }
        })
        .await
        .expect("timed out waiting for restarted child to enter Starting");
        let pid2 = watch.borrow().pid.unwrap();
        let started_at = Instant::now();

        // Supervisor must repeat the busy probe (~1 s later) and reach Running.
        if tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if watch.borrow().state == EngineProcessState::Running {
                    break;
                }
                watch.changed().await.unwrap();
            }
        })
        .await
        .is_err()
        {
            let log = std::fs::read_to_string(dir.path().join("engine.log")).unwrap_or_default();
            let peer = socket_peer_pid_async(&socket).await;
            let state = watch.borrow().clone();
            supervisor.shutdown().await;
            panic!(
                "supervisor stayed Starting forever after a busy probe on the child's own socket; \
                 state={state:?} pid2={pid2} peer={peer:?} exists={} log:\n{log}",
                socket.exists()
            );
        }

        let elapsed = started_at.elapsed();
        assert!(
            elapsed >= Duration::from_millis(850),
            "busy probe must wait ~1 s before retrying, reached Running in {elapsed:?}"
        );
        assert_eq!(watch.borrow().pid, Some(pid2));
        supervisor.shutdown().await;
    });
}

#[test]
fn foreign_listener_published_cause_carries_no_path() {
    use tickbrew::engine_supervisor::{EngineSupervisor, RestartPolicy, SpawnSpec};
    use tickbrew_gateway::engine_process::{self, EngineProcess, EngineProcessState};

    const FAST_RESTART: RestartPolicy = RestartPolicy {
        waits: &[Duration::from_millis(50)],
        window: Duration::from_secs(600),
        max_exits: 3,
        start_warning: Duration::from_secs(30),
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("engine.sock");
        let fake_exe = write_sleep_script(dir.path());
        let (sup_channels, control) = engine_process::channel(EngineProcess {
            state: EngineProcessState::Starting,
            cause: None,
            exits: Vec::new(),
            next_start_at: None,
            pid: None,
        });
        let spec = SpawnSpec {
            executable: fake_exe,
            socket: socket.clone(),
            engine_config: dir.path().join("engine-config.json"),
            settings_file: dir.path().join("settings.json"),
            extra_args: Vec::new(),
            log: dir.path().join("engine.log"),
        };
        let (mut supervisor, mut startup_exit_rx) =
            EngineSupervisor::start(spec, FAST_RESTART, sup_channels)
                .await
                .unwrap();
        supervisor
            .confirm_started(&mut startup_exit_rx)
            .await
            .unwrap();
        let pid1 = control.watch.borrow().pid.unwrap();

        let _foreign = UnixListener::bind(&socket).unwrap();
        send_signal(pid1, "-KILL");

        let mut watch = control.watch.clone();
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if watch.borrow().state == EngineProcessState::Stopped {
                    break;
                }
                watch.changed().await.unwrap();
            }
        })
        .await
        .expect("timed out waiting for Stopped");

        let cause = watch.borrow().cause.clone().expect("stopped cause");
        assert!(
            !cause.contains('/') && !cause.contains(&socket.display().to_string()),
            "published cause must never contain a path: {cause:?}"
        );
        let refused = control.handle.start().await.unwrap_err();
        assert!(
            !refused.reason.contains('/')
                && !refused.reason.contains(&socket.display().to_string()),
            "start refusal must never contain a path: {:?}",
            refused.reason
        );
        supervisor.shutdown().await;
    });
}
