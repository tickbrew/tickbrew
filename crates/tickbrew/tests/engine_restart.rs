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

use common::{
    children_of, engine_child, pid_alive, send_signal, socket_peer_pid, socket_peer_pid_async,
};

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
                    break;
                }
                std::thread::sleep(Duration::from_millis(25));
            }
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        common::kill_engines(self.dir.path());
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

fn wait_for_engine_pid(serve: &SupervisedServe, exclude: Option<u32>, timeout: Duration) -> u32 {
    engine_child(serve.pid(), &serve.socket(), exclude, timeout).unwrap_or_else(|kids| {
        let err = serve.stderr_snapshot().join("\n");
        panic!(
            "timed out waiting for listening engine child (exclude={exclude:?}, children={kids:?}); stderr:\n{err}"
        );
    })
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
fn fourth_exit_does_not_stop_automatic_restarts() {
    let mut serve = SupervisedServe::start(&[]);
    let pid1 = wait_for_engine_pid(&serve, None, Duration::from_secs(10));

    // Kill #1 -> restarts after 1 s.
    let first_kill = Instant::now();
    send_signal(pid1, "-KILL");
    let pid2 = wait_for_engine_pid(&serve, Some(pid1), Duration::from_secs(15));
    assert_ne!(pid2, pid1);
    assert!(
        first_kill.elapsed() >= Duration::from_millis(800),
        "first restart should wait ~1 s, elapsed={:?}",
        first_kill.elapsed()
    );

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

    // Kill #4 -> no stop: the next start is announced 60 s later. That wait is not sat through here;
    // `engine_comes_back_after_more_exits_than_waits` shows the engine coming back with short waits.
    send_signal(pid4, "-KILL");
    serve.wait_stderr(Duration::from_secs(10), |line| {
        line.contains("restarting engine in 60s")
    });
    let published = http_get(serve.addr(), "/v1/ns/engine", Duration::from_secs(5)).unwrap();
    assert!(published.starts_with("HTTP/1.1 200"), "{published}");
    let body = published.split_once("\r\n\r\n").unwrap().1;
    let body: serde_json::Value = serde_json::from_str(body).unwrap();
    assert_eq!(body["state"], "starting", "{body}");
    assert!(body.get("cause").is_none(), "{body}");
    let exits = body["exits"].as_array().unwrap();
    assert_eq!(exits.len(), 4, "{body}");
    assert_eq!(
        body["next_start_at"].as_u64().unwrap() - exits[3]["at"].as_u64().unwrap(),
        60_000_000_000,
        "{body}"
    );

    wait_until_no_children(&serve, Duration::from_secs(5));
    let quiet_until = Instant::now() + Duration::from_millis(1500);
    while Instant::now() < quiet_until {
        assert!(
            children_of(serve.pid()).is_empty(),
            "no engine should start before the 60 s wait ends"
        );
        assert!(
            serve.child.try_wait().unwrap().is_none(),
            "serve should stay alive during the wait"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    let stderr = serve.stderr_snapshot().join("\n");
    assert!(!stderr.contains("engine stopped"), "{stderr}");

    let status = serve.terminate_and_wait(Duration::from_secs(10));
    assert!(status.success(), "{status}");
}

#[tokio::test]
async fn engine_comes_back_after_more_exits_than_waits() {
    use tickbrew::engine_supervisor::{EngineSupervisor, RestartPolicy, SpawnSpec};
    use tickbrew_gateway::engine_process::{self, EngineProcess, EngineProcessState};

    const SHORT_WAITS: RestartPolicy = RestartPolicy {
        waits: &[
            Duration::from_millis(10),
            Duration::from_millis(20),
            Duration::from_millis(30),
        ],
        window: Duration::from_secs(600),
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
        EngineSupervisor::start(spec, SHORT_WAITS, sup_channels)
            .await
            .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while tokio::net::UnixStream::connect(&socket).await.is_err() {
        assert!(Instant::now() < deadline, "initial engine never listened");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    supervisor
        .confirm_started(&mut startup_exit_rx)
        .await
        .unwrap();

    let mut watch = control.watch.clone();
    let mut pid = watch.borrow().pid.unwrap();
    for kill in 1..=6 {
        send_signal(pid, "-KILL");
        let next = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let s = watch.borrow().clone();
                assert_ne!(s.state, EngineProcessState::Stopped, "exit {kill}: {s:?}");
                if s.state == EngineProcessState::Running && s.pid != Some(pid) {
                    break s;
                }
                watch.changed().await.unwrap();
            }
        })
        .await
        .unwrap_or_else(|_| panic!("engine did not come back after exit {kill}"));
        assert_eq!(next.exits.len(), kill, "{next:?}");
        assert_eq!(next.cause, None);
        pid = next.pid.expect("running engine has pid");
        assert_eq!(socket_peer_pid_async(&socket).await, Some(pid));
    }

    supervisor.shutdown().await;
    assert!(!pid_alive(pid), "engine must be stopped on shutdown");
    assert!(!socket.exists(), "socket must be removed on shutdown");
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
fn foreign_listener_on_socket_blocks_starts_and_is_not_removed_on_shutdown() {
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

    const ONE_SECOND: RestartPolicy = RestartPolicy {
        waits: &[Duration::from_secs(1)],
        window: Duration::from_secs(600),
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
    let valid_config = engine_config.clone();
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
        EngineSupervisor::start(spec, ONE_SECOND, sup_channels)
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

    // Kill once with a broken config: the engine started again exits 2, which stops the restarts.
    std::fs::write(&valid_config, "{invalid json").unwrap();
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
    assert_eq!(stopped.exits.len(), 2);
    assert!(
        stopped
            .cause
            .as_deref()
            .is_some_and(|c| c.contains("configuration error")),
        "{stopped:?}"
    );
    assert_eq!(stopped.pid, None);
    std::fs::write(&valid_config, config.engine_config_json()).unwrap();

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
    http_get(addr, "/v1/whoami", timeout)
}

fn http_get(addr: SocketAddr, path: &str, timeout: Duration) -> std::io::Result<String> {
    let mut stream = TcpStream::connect_timeout(&addr, timeout)?;
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    stream.write_all(
        format!(
            "GET {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer dev-alice\r\nConnection: close\r\n\r\n"
        )
        .as_bytes(),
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

/// Writes an executable script from a child process. Were this process to open it for writing, a child that
/// another test thread forks meanwhile would inherit the descriptor, and running the script would then fail
/// with "Text file busy".
fn write_script(path: &Path, text: &str) {
    let mut writer = Command::new("sh")
        .args(["-c", r#"cat > "$1" && chmod 700 -- "$1""#, "sh"])
        .arg(path)
        .stdin(Stdio::piped())
        .spawn()
        .expect("spawn sh");
    let written = writer.stdin.take().unwrap().write_all(text.as_bytes());
    // Waited for before anything can fail, so no child is left behind.
    let status = writer.wait().expect("wait for sh");
    assert!(
        written.is_ok() && status.success(),
        "writing {path:?} failed: {written:?}, {status}"
    );
}

fn write_sleep_script(dir: &Path) -> PathBuf {
    let script = dir.join("fake-engine.sh");
    write_script(&script, "#!/bin/sh\nexec sleep 60\n");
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
fn sigkill_of_serve_with_restarted_engine_leaves_it_alive() {
    let mut serve = SupervisedServe::start(&[]);
    let pid1 = wait_for_engine_pid(&serve, None, Duration::from_secs(10));

    send_signal(pid1, "-KILL");
    let pid2 = wait_for_engine_pid(&serve, Some(pid1), Duration::from_secs(15));
    assert_ne!(pid2, pid1);
    serve.wait_stderr(Duration::from_secs(10), |line| {
        line.contains("engine listening on")
    });

    // The stdin pipe closes with serve; a restarted engine that listens goes on (`--outlive-parent`).
    send_signal(serve.pid(), "-KILL");
    let status = serve.child.wait().unwrap();
    assert!(!status.success(), "SIGKILL must terminate serve: {status}");

    std::thread::sleep(Duration::from_millis(1000));
    assert!(
        pid_alive(pid2),
        "restarted engine {pid2} must outlive serve"
    );
    assert_eq!(socket_peer_pid(&serve.socket()), Some(pid2));
    assert!(!pid_alive(pid1));
    common::kill_engines(serve.dir.path());
    assert!(!pid_alive(pid2));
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
        write_script(&wrapper, &script);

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

/// A supervisor over the real engine, started through a script that notes every start of it.
async fn supervisor_over_counted_engine(
    dir: &Path,
    policy: tickbrew::engine_supervisor::RestartPolicy,
) -> (
    tickbrew::engine_supervisor::EngineSupervisor,
    tickbrew_gateway::engine_process::EngineProcessControl,
) {
    use tickbrew::engine_supervisor::{EngineSupervisor, SpawnSpec};
    use tickbrew_gateway::engine_process::{self, EngineProcess, EngineProcessState};

    let socket = dir.join("engine.sock");
    let engine_config = dir.join("engine-config.json");
    let config = tickbrew_gateway::config::Config::dev(socket.clone());
    std::fs::write(&engine_config, config.engine_config_json()).unwrap();
    let wrapper = dir.join("engine.sh");
    write_script(
        &wrapper,
        &format!(
            "#!/bin/sh\necho start >> '{}'\nexec '{}' \"$@\"\n",
            dir.join("starts").display(),
            env!("CARGO_BIN_EXE_tickbrew")
        ),
    );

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
        engine_config,
        settings_file: dir.join("account-settings.json"),
        extra_args: Vec::new(),
        log: dir.join("engine.log"),
    };
    let (mut supervisor, mut startup_exit_rx) = EngineSupervisor::start(spec, policy, sup_channels)
        .await
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while tokio::net::UnixStream::connect(&socket).await.is_err() {
        assert!(Instant::now() < deadline, "initial engine never listened");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    supervisor
        .confirm_started(&mut startup_exit_rx)
        .await
        .unwrap();
    (supervisor, control)
}

fn starts_in(dir: &Path) -> usize {
    std::fs::read_to_string(dir.join("starts"))
        .unwrap()
        .lines()
        .count()
}

async fn wait_process(
    watch: &mut tokio::sync::watch::Receiver<tickbrew_gateway::engine_process::EngineProcess>,
    what: &str,
    pred: impl Fn(&tickbrew_gateway::engine_process::EngineProcess) -> bool,
) -> tickbrew_gateway::engine_process::EngineProcess {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let process = watch.borrow().clone();
            if pred(&process) {
                return process;
            }
            watch.changed().await.unwrap();
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}: {:?}", watch.borrow()))
}

const QUICK_RETRY: tickbrew::engine_supervisor::RestartPolicy =
    tickbrew::engine_supervisor::RestartPolicy {
        waits: &[Duration::from_millis(300)],
        window: Duration::from_secs(600),
        start_warning: Duration::from_secs(30),
    };

#[tokio::test]
async fn foreign_listener_is_tried_again_until_it_goes_away() {
    use tickbrew_gateway::engine_process::EngineProcessState;

    let dir = tempfile::tempdir().unwrap();
    let (supervisor, control) = supervisor_over_counted_engine(dir.path(), QUICK_RETRY).await;
    let mut watch = control.watch.clone();
    let pid1 = watch.borrow().pid.unwrap();

    let socket = dir.path().join("engine.sock");
    let _ = std::fs::remove_file(&socket);
    let foreign = UnixListener::bind(&socket).unwrap();
    send_signal(pid1, "-KILL");

    let mut last = None;
    for attempt in 0..3 {
        let stopped = wait_process(&mut watch, "a stop with the next try", |p| {
            p.state == EngineProcessState::Stopped && p.next_start_at != last
        })
        .await;
        assert_eq!(
            stopped.cause.as_deref(),
            Some("another engine is listening on the engine socket"),
            "attempt {attempt}"
        );
        assert!(stopped.next_start_at.is_some(), "{stopped:?}");
        assert_eq!(stopped.pid, None);
        assert_eq!(starts_in(dir.path()), 1, "no second engine is started");
        last = stopped.next_start_at;
    }
    assert!(control.handle.start().await.is_err());

    drop(foreign);
    let running = wait_process(&mut watch, "the engine to run", |p| {
        p.state == EngineProcessState::Running
    })
    .await;
    assert_eq!(starts_in(dir.path()), 2);
    assert_eq!(running.cause, None);
    assert_eq!(running.next_start_at, None);
    assert_eq!(socket_peer_pid_async(&socket).await, running.pid);
    supervisor.shutdown().await;
}

#[tokio::test]
async fn a_held_settings_file_is_waited_for_and_no_second_engine_is_started() {
    use tickbrew_gateway::engine_process::EngineProcessState;

    let dir = tempfile::tempdir().unwrap();
    let (supervisor, control) = supervisor_over_counted_engine(dir.path(), QUICK_RETRY).await;
    let mut watch = control.watch.clone();
    let pid1 = watch.borrow().pid.unwrap();

    // Another holder takes the settings file as the engine ends, as one that still closes would. The wait for the
    // lock blocks the only thread of this runtime, so the supervisor cannot start anything before it is held.
    let lock = std::fs::File::open(dir.path().join("account-settings.json.lock")).unwrap();
    send_signal(pid1, "-KILL");
    rustix::fs::flock(&lock, rustix::fs::FlockOperation::LockExclusive).unwrap();

    let mut last = None;
    for attempt in 0..3 {
        let stopped = wait_process(&mut watch, "a stop with the next try", |p| {
            p.state == EngineProcessState::Stopped && p.next_start_at != last
        })
        .await;
        assert_eq!(
            stopped.cause.as_deref(),
            Some("the settings file of the engine is in use by another process"),
            "attempt {attempt}"
        );
        assert!(stopped.next_start_at.is_some(), "{stopped:?}");
        assert_eq!(starts_in(dir.path()), 1, "no second engine is started");
        assert!(
            !dir.path().join("engine.log.1").exists(),
            "nor its log moved"
        );
        last = stopped.next_start_at;
    }
    assert!(control.handle.start().await.is_err());
    assert_eq!(starts_in(dir.path()), 1);

    drop(lock);
    let running = wait_process(&mut watch, "the engine to run", |p| {
        p.state == EngineProcessState::Running
    })
    .await;
    assert_eq!(starts_in(dir.path()), 2);
    assert_eq!(running.cause, None);
    supervisor.shutdown().await;
}

#[tokio::test]
async fn engine_that_cannot_be_created_is_tried_again() {
    use tickbrew_gateway::engine_process::EngineProcessState;

    let dir = tempfile::tempdir().unwrap();
    let (supervisor, control) = supervisor_over_counted_engine(dir.path(), QUICK_RETRY).await;
    let mut watch = control.watch.clone();
    let pid1 = watch.borrow().pid.unwrap();

    let wrapper = dir.path().join("engine.sh");
    let away = dir.path().join("engine.away");
    std::fs::rename(&wrapper, &away).unwrap();
    send_signal(pid1, "-KILL");

    let first = wait_process(&mut watch, "the failed start", |p| {
        p.state == EngineProcessState::Stopped
    })
    .await;
    assert_eq!(first.cause.as_deref(), Some("failed to start engine"));
    assert!(first.next_start_at.is_some(), "{first:?}");
    let again = wait_process(&mut watch, "the next failed start", |p| {
        p.next_start_at != first.next_start_at
    })
    .await;
    assert_eq!(again.state, EngineProcessState::Stopped, "{again:?}");

    std::fs::rename(&away, &wrapper).unwrap();
    let running = wait_process(&mut watch, "the engine to run", |p| {
        p.state == EngineProcessState::Running
    })
    .await;
    assert_eq!(starts_in(dir.path()), 2);
    assert_eq!(running.next_start_at, None);
    assert_eq!(
        socket_peer_pid_async(&dir.path().join("engine.sock")).await,
        running.pid
    );
    supervisor.shutdown().await;
}

#[tokio::test]
async fn start_by_hand_with_a_retry_armed() {
    use tickbrew_gateway::engine_process::EngineProcessState;

    // The armed try is far away, so it cannot meet the starts made by hand.
    const FAR_RETRY: tickbrew::engine_supervisor::RestartPolicy =
        tickbrew::engine_supervisor::RestartPolicy {
            waits: &[Duration::from_millis(50), Duration::from_secs(600)],
            window: Duration::from_secs(600),
            start_warning: Duration::from_secs(30),
        };

    let dir = tempfile::tempdir().unwrap();
    let (supervisor, control) = supervisor_over_counted_engine(dir.path(), FAR_RETRY).await;
    let mut watch = control.watch.clone();
    let pid1 = watch.borrow().pid.unwrap();

    let wrapper = dir.path().join("engine.sh");
    let away = dir.path().join("engine.away");
    std::fs::rename(&wrapper, &away).unwrap();
    send_signal(pid1, "-KILL");
    let blocked = wait_process(&mut watch, "the failed start", |p| {
        p.state == EngineProcessState::Stopped
    })
    .await;
    assert!(blocked.next_start_at.is_some(), "{blocked:?}");
    assert_eq!(blocked.exits.len(), 1);

    // A start by hand fails the same way and leaves the next try where it was.
    let refused = control.handle.start().await.unwrap_err();
    assert_eq!(refused.reason, "failed to start engine");
    assert_eq!(watch.borrow().next_start_at, blocked.next_start_at);

    // One that succeeds starts one engine at once.
    std::fs::rename(&away, &wrapper).unwrap();
    control.handle.start().await.unwrap();
    let starting = watch.borrow().clone();
    assert!(starting.exits.is_empty(), "{starting:?}");
    assert_eq!(starting.next_start_at, None);
    let running = wait_process(&mut watch, "the engine to run", |p| {
        p.state == EngineProcessState::Running
    })
    .await;
    assert_eq!(starts_in(dir.path()), 2);
    assert!(running.exits.is_empty(), "{running:?}");
    assert_eq!(running.cause, None);
    assert_eq!(running.next_start_at, None);
    supervisor.shutdown().await;
}
