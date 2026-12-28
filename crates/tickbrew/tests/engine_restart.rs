//! Black-box integration tests for `tickbrew serve` engine supervision and restarts.

#![cfg(target_os = "linux")]

use std::{
    io::{BufRead, BufReader},
    os::unix::{fs::PermissionsExt, net::UnixListener},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex, mpsc},
    time::{Duration, Instant},
};

struct SupervisedServe {
    child: Child,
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
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let line = rx.recv_timeout(left).unwrap_or_else(|_| {
                let err = stderr_lines.lock().unwrap().join("\n");
                panic!("serve never reported its address; stderr:\n{err}");
            });
            if line.starts_with("tickbrew: listening on http://") {
                break;
            }
        }

        Self {
            child,
            dir,
            stderr_lines,
        }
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

fn children_of(pid: u32) -> Vec<u32> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(format!("/proc/{pid}/task")) else {
        return out;
    };
    for entry in entries.flatten() {
        if let Ok(text) = std::fs::read_to_string(entry.path().join("children")) {
            for token in text.split_whitespace() {
                if let Ok(child_pid) = token.parse::<u32>() {
                    out.push(child_pid);
                }
            }
        }
    }
    out.sort_unstable();
    out.dedup();
    out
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
fn three_kills_stop_automatic_restarts() {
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

    // Kill #3 -> stops automatic restarts.
    send_signal(pid3, "-KILL");
    let stop_line = serve.wait_stderr(Duration::from_secs(10), |line| line.contains("stopped"));
    assert!(stop_line.contains('3'), "{stop_line}");

    wait_until_no_children(&serve, Duration::from_secs(5));
    // Verify no 4th engine starts during a quiet window, and serve itself stays up.
    let quiet_until = Instant::now() + Duration::from_millis(1500);
    while Instant::now() < quiet_until {
        assert!(
            children_of(serve.pid()).is_empty(),
            "no engine should start after 3 exits"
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

    send_signal(pid1, "-KILL");
    wait_until_no_children(&serve, Duration::from_secs(5));

    // Take over the socket path during the 1 s backoff wait with a foreign listener.
    let socket = serve.socket();
    let _ = std::fs::remove_file(&socket);
    let _foreign = UnixListener::bind(&socket).expect("bind foreign listener");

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
