//! Black-box tests of `tickbrew guard` with the real server and engine
//! (`docs/gateway-recovery.md` § The guard, § How it is proven).

#![cfg(target_os = "linux")]

mod common;

use std::{
    io::{BufRead, BufReader},
    net::{SocketAddr, TcpListener},
    os::unix::{
        fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
        process::CommandExt,
    },
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use common::{
    ALICE, Frozen, ID_A, ID_B, SERIAL, SIM_1, assert_no_command_twice, children_of, engines_of,
    http, pid_alive, send_signal, socket_peer_pid, wait_until,
};
use serde_json::{Value, json};
use tickbrew_client_core::{AccountFeed, Client, StreamStatus, Waits};

const BIN: &str = env!("CARGO_BIN_EXE_tickbrew");
const PREFIX: &str = "tickbrew guard: ";
const ACCOUNT: &str = "adapter:/sim/TickBrew/sim/SIM-001";
/// Longest wait for a server to be started and be ready.
const STARTUP: Duration = Duration::from_secs(90);

/// After a start of its own the guard asks every 500 ms until `ready`: after this, it has seen it.
const SEEN_READY: Duration = Duration::from_secs(3);

/// Every process whose command line names `dir`: the guard, its server and the engine all do.
fn processes_of(dir: &Path) -> Vec<u32> {
    let needle = dir.to_str().unwrap().as_bytes();
    let mut found = Vec::new();
    for entry in std::fs::read_dir("/proc").unwrap().flatten() {
        let Ok(pid) = entry.file_name().to_string_lossy().parse::<u32>() else {
            continue;
        };
        if let Ok(line) = std::fs::read(entry.path().join("cmdline"))
            && line.windows(needle.len()).any(|w| w == needle)
        {
            found.push(pid);
        }
    }
    found
}

/// The scratch directory of one test. When dropped, also by a failed test, nothing that names it stays alive.
/// Declare it before the guards, so they are killed first and start nothing again.
struct Sandbox {
    dir: tempfile::TempDir,
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let left = processes_of(self.dir.path());
            if left.is_empty() || Instant::now() >= deadline {
                return;
            }
            for pid in left {
                let _ = Command::new("kill")
                    .args(["-KILL", &pid.to_string()])
                    .stderr(Stdio::null())
                    .status();
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

impl Sandbox {
    fn new() -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
        }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn text(&self, name: &str) -> String {
        self.path(name).to_str().unwrap().to_owned()
    }

    fn rt(&self) -> PathBuf {
        self.path("rt")
    }

    /// A command of `program` that never reads or writes anything of the user's own directories.
    fn command(&self, program: &Path, subcommand: &str) -> Command {
        let mut cmd = Command::new(program);
        cmd.arg(subcommand)
            .env("HOME", self.dir.path())
            .env("XDG_STATE_HOME", self.path("xdg-state"))
            .env("XDG_RUNTIME_DIR", self.path("xdg-run"))
            .stdin(Stdio::null());
        cmd
    }

    /// Arguments of `serve`: a real engine replaying a flat series of `SYN`, with a command log.
    fn serve_args(&self, listen: SocketAddr) -> Vec<String> {
        let script = self.path("script.txt");
        if !script.exists() {
            std::fs::write(&script, "100.00\n".repeat(3000)).unwrap();
        }
        let mut args = vec![
            "--listen".to_owned(),
            listen.to_string(),
            "--state-dir".to_owned(),
            self.text("state"),
        ];
        for a in [
            "--script".to_owned(),
            format!("SYN={}", script.to_str().unwrap()),
            "--interval-ms".to_owned(),
            "100".to_owned(),
            "--command-log".to_owned(),
            self.text("commands.ndjson"),
        ] {
            args.extend(["--engine-arg".to_owned(), a]);
        }
        args
    }

    /// Starts `tickbrew guard --runtime-dir <rt> -- <serve_args>` in a process group of its own.
    fn guard(&self, serve_args: &[String]) -> Guard {
        self.guard_from(Path::new(BIN), serve_args)
    }

    fn guard_from(&self, program: &Path, serve_args: &[String]) -> Guard {
        let mut cmd = self.command(program, "guard");
        cmd.arg("--runtime-dir")
            .arg(self.rt())
            .arg("--")
            .args(serve_args);
        Guard::spawn(cmd)
    }

    fn health(&self) -> (Option<i32>, Value) {
        let out = self
            .command(Path::new(BIN), "health")
            .arg("--runtime-dir")
            .arg(self.rt())
            .output()
            .expect("run tickbrew health");
        let line = serde_json::from_slice(&out.stdout).unwrap_or(Value::Null);
        (out.status.code(), line)
    }

    /// Waits until a server, other than `not`, answers `ready`, and returns its process id.
    fn wait_ready(&self, not: Option<u32>) -> u32 {
        let deadline = Instant::now() + STARTUP;
        loop {
            let (code, line) = self.health();
            let pid = line["pid"].as_u64().map(|p| p as u32);
            if code == Some(0) && pid != not {
                return pid.expect("a health line with a pid");
            }
            assert!(
                Instant::now() < deadline,
                "no server became ready: {code:?} {line}"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn assert_no_process_left(&self) {
        wait_until("every process of the test to end", || {
            processes_of(self.dir.path()).is_empty()
        });
    }
}

/// A running `tickbrew guard`, with every line of its standard error (its server's included). Killed when
/// dropped, so it starts nothing more.
struct Guard {
    child: Child,
    lines: Arc<Mutex<Vec<String>>>,
    /// Every line of the standard error has been read: the guard and whoever inherited it closed it.
    read: Arc<AtomicBool>,
}

impl Drop for Guard {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Guard {
    fn spawn(mut cmd: Command) -> Self {
        let mut child = cmd
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .process_group(0)
            .spawn()
            .expect("spawn tickbrew guard");
        let lines = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&lines);
        let stderr = child.stderr.take().unwrap();
        let read = Arc::new(AtomicBool::new(false));
        let done = Arc::clone(&read);
        std::thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                sink.lock().unwrap().push(line);
            }
            done.store(true, Ordering::SeqCst);
        });
        Self { child, lines, read }
    }

    fn pid(&self) -> u32 {
        self.child.id()
    }

    fn all(&self) -> String {
        self.lines.lock().unwrap().join("\n")
    }

    /// Lines of the guard itself that contain `needle`.
    fn told(&self, needle: &str) -> Vec<String> {
        self.lines
            .lock()
            .unwrap()
            .iter()
            .filter(|l| l.starts_with(PREFIX) && l.contains(needle))
            .cloned()
            .collect()
    }

    fn wait_told(&self, needle: &str, count: usize, timeout: Duration) -> String {
        let deadline = Instant::now() + timeout;
        loop {
            let found = self.told(needle);
            if found.len() >= count {
                return found[count - 1].clone();
            }
            assert!(
                Instant::now() < deadline,
                "the guard never told {needle:?} {count} time(s); stderr:\n{}",
                self.all()
            );
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    fn running(&mut self) -> bool {
        self.child.try_wait().unwrap().is_none()
    }

    fn try_exit(&mut self) -> Option<Option<i32>> {
        let status = self.child.try_wait().unwrap()?;
        // Its last lines may still be on the way. A server left running keeps the pipe open: ask
        // for those lines with `wait_told`.
        let drained = Instant::now() + Duration::from_secs(2);
        while !self.read.load(Ordering::SeqCst) && Instant::now() < drained {
            std::thread::sleep(Duration::from_millis(10));
        }
        Some(status.code())
    }

    fn wait_exit(&mut self, timeout: Duration) -> Option<i32> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(code) = self.try_exit() {
                return code;
            }
            assert!(
                Instant::now() < deadline,
                "the guard did not end within {timeout:?}; stderr:\n{}",
                self.all()
            );
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    /// The last word of the first line, of the guard or of its server, that contains `needle`.
    fn said(&self, needle: &str) -> Vec<String> {
        self.lines
            .lock()
            .unwrap()
            .iter()
            .filter(|l| l.contains(needle))
            .filter_map(|l| l.rsplit(' ').next().map(str::to_owned))
            .collect()
    }

    fn stop(&mut self) -> Option<i32> {
        send_signal(self.pid(), "-TERM");
        self.wait_exit(Duration::from_secs(15))
    }
}

fn free_addr() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

/// The engine listening in the sandbox. It need not be a child of the present server: it outlives one.
fn engine_of(sandbox: &Sandbox) -> u32 {
    let socket = sandbox.rt().join("engine.sock");
    let deadline = Instant::now() + STARTUP;
    loop {
        let engines: Vec<u32> = engines_of(sandbox.dir.path())
            .into_iter()
            .filter(|&p| pid_alive(p))
            .collect();
        if let [engine] = engines[..]
            && socket_peer_pid(&socket) == Some(engine)
        {
            return engine;
        }
        assert!(
            Instant::now() < deadline,
            "no listening engine: {engines:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn post_order(addr: SocketAddr, id: &str, fields: Value) {
    let mut body =
        json!({"op":"submit","command_id":id,"instrument":"cfd/SYN","side":"buy","quantity":"1"});
    body.as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    let body = body.to_string();
    wait_until(&format!("{id} to be taken"), || {
        let (status, answer) = http(
            addr,
            "POST",
            &format!("{SIM_1}/orders"),
            Some(ALICE),
            Some(&body),
        );
        assert!(status == 202 || status == 503, "{status} {answer}");
        status == 202
    });
}

fn wait_order_state(addr: SocketAddr, id: &str, state: &str) {
    wait_until(&format!("order {id} {state}"), || {
        http(
            addr,
            "GET",
            &format!("{SIM_1}/orders/{id}"),
            Some(ALICE),
            None,
        )
        .1["order"]["state"]
            == state
    });
}

fn refused(sandbox: &Sandbox, args: &[&str]) -> Output {
    let mut cmd = sandbox.command(Path::new(BIN), "guard");
    cmd.args(args);
    // A guard that wrongly goes on would never end by itself.
    let mut child = cmd
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn tickbrew guard");
    let deadline = Instant::now() + Duration::from_secs(10);
    while child.try_wait().unwrap().is_none() {
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("tickbrew guard {args:?} did not end");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    child.wait_with_output().unwrap()
}

#[test]
fn guard_refuses_wrong_arguments_and_paths_with_2() {
    let sandbox = Sandbox::new();
    let rt = sandbox.text("rt");
    let missing = sandbox.text("missing/health.sock");
    let long = sandbox.text(&"h".repeat(200));
    std::fs::write(sandbox.path("file"), "").unwrap();
    let file = sandbox.text("file");
    let cases: [(&[&str], &str); 10] = [
        (&["--runtime-dir", &file], "is not a directory"),
        (&["--nonsense"], "unknown argument"),
        (&["serve"], "unknown argument"),
        (&["--runtime-dir"], "needs a value"),
        (
            &["--", "--runtime-dir", &rt],
            "--runtime-dir goes before `--`",
        ),
        (
            &["--", "--listen", "127.0.0.1:0", "--health-socket", &missing],
            "--health-socket goes before `--`",
        ),
        (
            &["--", "--health-socket=/x"],
            "--health-socket goes before `--`",
        ),
        (&["--health-socket", &missing], "missing"),
        (&["--health-socket", &long], "health socket"),
        (&["--health-socket", ""], "health socket"),
    ];
    for (args, message) in cases {
        let out = refused(&sandbox, args);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(2), "{args:?}: {stderr}");
        assert!(stderr.contains(message), "{args:?}: {stderr}");
        assert!(!stderr.contains("started the server"), "{args:?}: {stderr}");
    }

    let help = refused(&sandbox, &["--help"]);
    assert_eq!(help.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&help.stdout).starts_with("usage: tickbrew guard"));
    // After `--` it is the server that answers it, and its status 0 ends the guard.
    let served = refused(&sandbox, &["--", "--help"]);
    assert_eq!(served.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&served.stdout).starts_with("usage: tickbrew serve"));
    let top = sandbox.command(Path::new(BIN), "--help").output().unwrap();
    assert!(String::from_utf8_lossy(&top.stdout).contains("\n  guard "));
    sandbox.assert_no_process_left();
}

#[test]
fn a_health_socket_that_is_not_a_socket_is_2_before_the_lock_and_before_any_start() {
    let sandbox = Sandbox::new();
    std::fs::write(sandbox.path("file.sock"), "kept").unwrap();
    std::fs::create_dir(sandbox.path("dir.sock")).unwrap();
    std::os::unix::fs::symlink(sandbox.path("nowhere"), sandbox.path("link.sock")).unwrap();
    for name in ["file.sock", "dir.sock", "link.sock"] {
        let path = sandbox.text(name);
        let out = refused(&sandbox, &["--health-socket", &path]);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(2), "{name}: {stderr}");
        assert!(stderr.contains("is not a Unix socket"), "{name}: {stderr}");
        assert!(!stderr.contains("started the server"), "{name}: {stderr}");
        assert!(
            !sandbox.path(&format!("{name}.guard.lock")).exists(),
            "{name} left a lock file"
        );
    }
    assert_eq!(std::fs::read(sandbox.path("file.sock")).unwrap(), b"kept");
    sandbox.assert_no_process_left();
}

#[test]
fn a_wrong_configuration_or_an_engine_that_ends_with_2_stops_the_guard_with_2() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let sandbox = Sandbox::new();
    std::fs::write(sandbox.path("bad.json"), "not json").unwrap();
    let mut wrong_config = sandbox.serve_args(free_addr());
    wrong_config.extend(["--config".to_owned(), sandbox.text("bad.json")]);
    let mut wrong_engine = sandbox.serve_args(free_addr());
    wrong_engine.extend(["--engine-arg".to_owned(), "--nonsense".to_owned()]);

    for serve_args in [wrong_config, wrong_engine] {
        let mut guard = sandbox.guard(&serve_args);
        assert_eq!(guard.wait_exit(STARTUP), Some(2), "{}", guard.all());
        assert_eq!(guard.told("started the server").len(), 1, "{}", guard.all());
        assert_eq!(
            guard.told("ended with status 2").len(),
            1,
            "{}",
            guard.all()
        );
        assert!(
            guard.told("starting it again").is_empty(),
            "{}",
            guard.all()
        );
        sandbox.assert_no_process_left();
    }
}

#[test]
fn a_port_in_use_is_tried_again_and_a_server_started_by_hand_is_watched() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let sandbox = Sandbox::new();
    let held = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = held.local_addr().unwrap();
    let mut guard = sandbox.guard(&sandbox.serve_args(addr));
    guard.wait_told("ended with status 1; starting it again in 1s", 1, STARTUP);
    guard.wait_told("ended with status 1; starting it again in 5s", 1, STARTUP);

    // Started by hand during the wait, on the same runtime directory and another port.
    let by_hand_args = {
        let mut args = sandbox.serve_args(free_addr());
        args.extend(["--runtime-dir".to_owned(), sandbox.text("rt")]);
        args
    };
    let mut by_hand = sandbox.command(Path::new(BIN), "serve");
    by_hand
        .args(&by_hand_args)
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut by_hand = Kill(by_hand.spawn().unwrap());
    let hand_pid = sandbox.wait_ready(None);
    assert_eq!(hand_pid, by_hand.0.id());
    guard.wait_told(&format!("(process {hand_pid}); watching it"), 1, STARTUP);
    let starts = guard.told("started the server").len();

    let mut second = sandbox.guard(&sandbox.serve_args(free_addr()));
    assert_eq!(second.wait_exit(Duration::from_secs(10)), Some(1));
    assert_eq!(
        second.told("another tickbrew guard").len(),
        1,
        "{}",
        second.all()
    );

    // Longer than a question, with one server and one guard: nothing more is started.
    std::thread::sleep(Duration::from_secs(6));
    assert_eq!(
        guard.told("started the server").len(),
        starts,
        "{}",
        guard.all()
    );
    assert!(guard.running());

    drop(held);
    send_signal(hand_pid, "-TERM");
    by_hand.0.wait().unwrap();
    guard.wait_told("is gone; starting one", 1, STARTUP);
    let own = sandbox.wait_ready(Some(hand_pid));
    guard.wait_told("started the server", starts + 1, STARTUP);
    assert_eq!(guard.stop(), Some(0), "{}", guard.all());
    assert!(!pid_alive(own));
    sandbox.assert_no_process_left();
}

struct Kill(Child);

impl Drop for Kill {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn sigterm_leaves_no_process_while_the_server_runs_starts_or_is_waited_for() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let sandbox = Sandbox::new();

    // Running: the guard adds nothing of its own between the server and its standard error.
    let mut guard = sandbox.guard(&sandbox.serve_args(free_addr()));
    let server = sandbox.wait_ready(None);
    let engine = engine_of(&sandbox);
    guard.wait_told(
        &format!("started the server (process {server})"),
        1,
        STARTUP,
    );
    let group = |pid: u32| {
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
        stat.rsplit(')')
            .next()
            .unwrap()
            .split_whitespace()
            .nth(2)
            .unwrap()
            .to_owned()
    };
    assert_eq!(group(server), server.to_string(), "its own group");
    assert_eq!(group(engine), engine.to_string(), "a session of its own");
    assert_eq!(
        std::fs::read_link(format!("/proc/{server}/fd/0")).unwrap(),
        Path::new("/dev/null")
    );
    assert_eq!(
        std::fs::read_link(format!("/proc/{server}/fd/2")).unwrap(),
        std::fs::read_link(format!("/proc/{}/fd/2", guard.pid())).unwrap(),
        "no pipe between the guard and the server"
    );
    assert_eq!(guard.stop(), Some(0), "{}", guard.all());
    assert!(!pid_alive(server) && !pid_alive(engine));
    assert_eq!(sandbox.health().0, Some(4));
    sandbox.assert_no_process_left();

    // Starting: the engine blocks reading its script from a FIFO nobody writes to.
    let fifo = sandbox.path("script.fifo");
    rustix::fs::mknodat(
        rustix::fs::CWD,
        &fifo,
        rustix::fs::FileType::Fifo,
        rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
        0,
    )
    .unwrap();
    let mut args = sandbox.serve_args(free_addr());
    args.extend([
        "--engine-arg".to_owned(),
        "--script".to_owned(),
        "--engine-arg".to_owned(),
        format!("SYN={}", fifo.to_str().unwrap()),
    ]);
    let mut guard = sandbox.guard(&args);
    wait_until("the server to be starting", || {
        sandbox.health().0 == Some(3)
    });
    assert_eq!(guard.stop(), Some(0), "{}", guard.all());
    sandbox.assert_no_process_left();

    // During a wait: nothing to wait for, it ends at once.
    let held = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut guard = sandbox.guard(&sandbox.serve_args(held.local_addr().unwrap()));
    guard.wait_told("starting it again in 5s", 1, STARTUP);
    let asked = Instant::now();
    assert_eq!(guard.stop(), Some(0), "{}", guard.all());
    assert!(
        asked.elapsed() < Duration::from_secs(2),
        "{:?}",
        asked.elapsed()
    );
    sandbox.assert_no_process_left();
}

#[test]
fn a_killed_server_comes_back_and_an_open_client_recovers_with_no_command_twice() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let sandbox = Sandbox::new();
    let addr = free_addr();
    let mut guard = sandbox.guard(&sandbox.serve_args(addr));
    let first = sandbox.wait_ready(None);
    let first_engine = engine_of(&sandbox);

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _inside = runtime.enter();
    let client = Arc::new(Client::new(&format!("http://{addr}"), ALICE).unwrap());
    let feed = AccountFeed::start(client, ACCOUNT, Waits::default(), || {});
    wait_until("the client to be current", || {
        feed.view().orders.status == StreamStatus::Current
    });
    let limit = json!({"order_type":"limit","price":"90.00"});
    post_order(addr, ID_A, limit.clone());
    wait_until("the client to show the first order accepted", || {
        feed.view()
            .orders
            .items
            .iter()
            .any(|o| o.command_id == ID_A && o.state == "accepted")
    });

    send_signal(first, "-KILL");
    wait_until("the client to see the loss", || {
        feed.view().orders.status != StreamStatus::Current
    });
    guard.wait_told("ended by signal 9; starting it again in 1s", 1, STARTUP);
    sandbox.wait_ready(Some(first));
    let second_engine = engine_of(&sandbox);
    assert_eq!(first_engine, second_engine, "the engine is taken back");
    wait_until("the client to recover by itself", || {
        feed.view().orders.status == StreamStatus::Current
    });
    post_order(addr, ID_B, limit);
    wait_until("the client to show the new order accepted", || {
        feed.view()
            .orders
            .items
            .iter()
            .any(|o| o.command_id == ID_B && o.state == "accepted")
    });
    assert_no_command_twice(&sandbox.path("commands.ndjson"), &[ID_A, ID_B]);
    drop(feed);
    assert_eq!(guard.stop(), Some(0), "{}", guard.all());
    sandbox.assert_no_process_left();
}

#[test]
fn a_frozen_engine_is_neither_ended_nor_replaced_and_is_taken_back_when_it_wakes() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let sandbox = Sandbox::new();
    let mut guard = sandbox.guard(&sandbox.serve_args(free_addr()));
    let first = sandbox.wait_ready(None);
    // Stopped, it answers nobody: it keeps its socket and the lock of its settings.
    let engine = engine_of(&sandbox);
    let old = Frozen::new(engine);
    send_signal(first, "-KILL");
    guard.wait_told("ended with status 1; starting it again in 5s", 1, STARTUP);
    assert!(guard.told("status 2").is_empty(), "{}", guard.all());
    assert!(guard.running());
    assert_eq!(engines_of(sandbox.dir.path()), [engine], "no second engine");
    drop(old);
    let second = sandbox.wait_ready(Some(first));
    assert_ne!(first, second);
    assert_eq!(engine_of(&sandbox), engine);
    assert_eq!(guard.stop(), Some(0), "{}", guard.all());
    sandbox.assert_no_process_left();
}

#[test]
fn a_guard_that_died_leaves_the_server_and_the_next_one_watches_it() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let sandbox = Sandbox::new();
    let args = sandbox.serve_args(free_addr());
    let guard = sandbox.guard(&args);
    let server = sandbox.wait_ready(None);
    let engine = engine_of(&sandbox);
    // Also while it is stopped: a group orphaned with a stopped process is sent SIGHUP by the kernel.
    let frozen = Frozen::new(server);
    drop(guard); // SIGKILL
    std::thread::sleep(Duration::from_millis(500));
    assert!(pid_alive(server) && pid_alive(engine));
    drop(frozen);
    assert_eq!(sandbox.wait_ready(None), server, "the server goes on");

    // The second one watches it; asked to stop, it leaves it running.
    let mut second = sandbox.guard(&args);
    second.wait_told(&format!("(process {server}); watching it"), 1, STARTUP);
    assert_eq!(second.stop(), Some(0), "{}", second.all());
    second.wait_told("left running", 1, Duration::from_secs(5));
    assert_eq!(sandbox.wait_ready(None), server);

    // The same when the server is frozen as the next guard starts.
    let frozen = Frozen::new(server);
    let mut third = sandbox.guard(&args);
    third.wait_told("does not answer; watching it", 1, STARTUP);
    assert!(
        third.told("started the server").is_empty(),
        "{}",
        third.all()
    );
    drop(frozen);
    send_signal(server, "-KILL");
    third.wait_told("is gone; starting one", 1, STARTUP);
    let own = sandbox.wait_ready(Some(server));
    third.wait_told(&format!("started the server (process {own})"), 1, STARTUP);
    assert_eq!(third.stop(), Some(0), "{}", third.all());
    sandbox.assert_no_process_left();
}

// The frozen servers: the real 30 s and 60 s. These tests take a minute or more each and therefore do not
// wait for one another nor for the others (`SERIAL`).

/// Takes about 85 s: frozen for 45 s, and then the real 30 s limit of a stop.
#[test]
fn a_server_frozen_45_s_is_told_once_and_not_killed() {
    let sandbox = Sandbox::new();
    let addr = free_addr();
    let mut guard = sandbox.guard(&sandbox.serve_args(addr));
    let server = sandbox.wait_ready(None);
    let engine = engine_of(&sandbox);
    post_order(
        addr,
        ID_A,
        json!({"order_type":"stop","trigger_price":"150.00","custody":"local"}),
    );
    wait_order_state(addr, ID_A, "emulated");
    std::thread::sleep(SEEN_READY);

    let frozen = Frozen::new(server);
    let since = Instant::now();
    guard.wait_told(
        "has not answered for 30s; it is killed after 60s without an answer",
        1,
        Duration::from_secs(45),
    );
    assert!(
        since.elapsed() >= Duration::from_secs(29),
        "{:?}",
        since.elapsed()
    );
    std::thread::sleep(Duration::from_secs(45).saturating_sub(since.elapsed()));
    assert!(
        guard.told("killed the server").is_empty(),
        "{}",
        guard.all()
    );
    assert_eq!(guard.told("has not answered").len(), 1, "{}", guard.all());
    assert!(guard.running() && pid_alive(server) && pid_alive(engine));
    drop(frozen);
    guard.wait_told("answers again", 1, Duration::from_secs(20));
    assert_eq!(sandbox.wait_ready(None), server, "nothing was killed");
    assert_eq!(engine_of(&sandbox), engine);
    wait_order_state(addr, ID_A, "emulated");
    assert_eq!(guard.told("started the server").len(), 1, "{}", guard.all());

    // Ctrl-C reaches the group of the guard only: the engine behind a frozen server goes on.
    let frozen = Frozen::new(server);
    let asked = Instant::now();
    let status = Command::new("kill")
        .args(["-INT", "--", &format!("-{}", guard.pid())])
        .status()
        .unwrap();
    assert!(status.success());
    assert_eq!(
        guard.wait_exit(Duration::from_secs(45)),
        Some(1),
        "{}",
        guard.all()
    );
    assert!(
        asked.elapsed() >= Duration::from_secs(29),
        "{:?}",
        asked.elapsed()
    );
    guard.wait_told(
        &format!("(process {server}) is left running"),
        1,
        Duration::from_secs(5),
    );
    assert!(pid_alive(server) && pid_alive(engine));
    // It was asked to stop: it does when it wakes up, with its engine.
    drop(frozen);
    sandbox.assert_no_process_left();
}

/// A server frozen for good, the child of its guard or (`watched`) one that the guard only watches: killed,
/// and another one takes back the same engine with its orders.
fn frozen_for_good(watched: bool) {
    let sandbox = Sandbox::new();
    let addr = free_addr();
    let args = sandbox.serve_args(addr);
    let mut first = sandbox.guard(&args);
    let server = sandbox.wait_ready(None);
    let engine = engine_of(&sandbox);
    post_order(addr, ID_A, json!({"order_type":"limit","price":"90.00"}));
    wait_order_state(addr, ID_A, "accepted");
    let connected = "connected to the engine, run_id ";
    let run_id = first.said(connected).pop().expect("a run_id");

    let mut second;
    let guard = if watched {
        send_signal(first.pid(), "-KILL");
        first.wait_exit(Duration::from_secs(5));
        second = sandbox.guard(&args);
        second.wait_told(&format!("(process {server}); watching it"), 1, STARTUP);
        &mut second
    } else {
        std::thread::sleep(SEEN_READY);
        &mut first
    };

    // Never continued: whatever is left of it when the test fails, the sandbox kills.
    send_signal(server, "-STOP");
    let since = Instant::now();
    guard.wait_told(
        "has not answered for 30s; it is killed after 60s without an answer",
        1,
        Duration::from_secs(45),
    );
    guard.wait_told(
        &format!(
            "killed the server (process {server}) after 60s without an answer; its engine goes on"
        ),
        1,
        Duration::from_secs(45),
    );
    let took = since.elapsed();
    assert!(
        took >= Duration::from_secs(59) && took < Duration::from_secs(80),
        "{took:?}"
    );
    guard.wait_told(
        if watched {
            "the watched server is gone; starting one in 1s"
        } else {
            "the server ended by signal 9; starting it again in 1s"
        },
        1,
        Duration::from_secs(15),
    );
    let next = sandbox.wait_ready(Some(server));
    assert_ne!(next, server);
    assert!(!pid_alive(server));
    assert_eq!(engine_of(&sandbox), engine, "the same engine");
    wait_order_state(addr, ID_A, "accepted");
    assert_eq!(
        guard.said(connected).last(),
        Some(&run_id),
        "{}",
        guard.all()
    );
    assert_no_command_twice(&sandbox.path("commands.ndjson"), &[ID_A]);
    assert_eq!(guard.stop(), Some(0), "{}", guard.all());
    sandbox.assert_no_process_left();
}

#[test]
fn a_server_frozen_for_good_is_killed_at_60_s_and_the_next_one_takes_back_the_engine() {
    frozen_for_good(false);
}

#[test]
fn a_watched_server_frozen_for_good_is_killed_at_60_s_and_replaced() {
    frozen_for_good(true);
}

/// Takes about 80 s.
#[test]
fn a_server_frozen_before_the_guard_began_is_told_and_never_killed() {
    let sandbox = Sandbox::new();
    let args = sandbox.serve_args(free_addr());
    let first = sandbox.guard(&args);
    let server = sandbox.wait_ready(None);
    let engine = engine_of(&sandbox);
    drop(first); // SIGKILL
    let frozen = Frozen::new(server);

    let mut guard = sandbox.guard(&args);
    guard.wait_told("does not answer; watching it", 1, STARTUP);
    std::thread::sleep(Duration::from_secs(75));
    assert_eq!(
        guard.told("has not answered for"),
        [format!(
            "{PREFIX}the server on {} has not answered for 30s; it is not killed",
            sandbox.rt().join("health.sock").display()
        )]
    );
    assert!(
        guard.told("killed the server").is_empty(),
        "{}",
        guard.all()
    );
    assert!(guard.told("started the server").is_empty());
    assert!(guard.running() && pid_alive(server) && pid_alive(engine));

    drop(frozen);
    guard.wait_told("answers again", 1, Duration::from_secs(20));
    assert_eq!(sandbox.wait_ready(None), server);
    assert_eq!(guard.stop(), Some(0), "{}", guard.all());
    send_signal(server, "-TERM");
    sandbox.assert_no_process_left();
}

// The guard as the first process of a container.

/// Starts a process that the guard does not start, and then becomes the guard, which therefore has it as a
/// child.
const WITH_A_STRANGER: &str = "sleep 8 & exec \"$0\" \"$@\"";

const AS_FIRST: [&str; 6] = [
    "--user",
    "--map-root-user",
    "--pid",
    "--fork",
    "--mount-proc",
    "--kill-child",
];

/// The state letter of `/proc/<pid>/stat`; `None` once the process is collected.
fn state_of(pid: u32) -> Option<char> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    stat.rsplit(')').next()?.trim_start().chars().next()
}

/// The child of `parent` whose command line has `argument`.
fn child_with(parent: u32, argument: &str) -> u32 {
    let mut found = 0;
    wait_until(&format!("a child of {parent} with {argument}"), || {
        found = children_of(parent)
            .into_iter()
            .find(|pid| {
                std::fs::read(format!("/proc/{pid}/cmdline"))
                    .is_ok_and(|line| line.split(|&b| b == 0).any(|a| a == argument.as_bytes()))
            })
            .unwrap_or(0);
        found != 0
    });
    found
}

fn with_a_stranger(sandbox: &Sandbox, first_process: bool) -> Guard {
    let mut cmd = if first_process {
        let mut cmd = sandbox.command(Path::new("unshare"), AS_FIRST[0]);
        cmd.args(&AS_FIRST[1..]).arg("/bin/sh");
        cmd
    } else {
        let mut cmd = Command::new("/bin/sh");
        cmd.envs(
            sandbox
                .command(Path::new(BIN), "guard")
                .get_envs()
                .filter_map(|(key, value)| Some((key, value?))),
        )
        .stdin(Stdio::null());
        cmd
    };
    cmd.args(["-c", WITH_A_STRANGER, BIN, "guard", "--runtime-dir"])
        .arg(sandbox.rt())
        .arg("--")
        .args(sandbox.serve_args(free_addr()));
    Guard::spawn(cmd)
}

#[test]
fn as_the_first_process_it_collects_what_it_did_not_start_and_keeps_the_end_of_its_server() {
    let available = Command::new("unshare")
        .args(AS_FIRST)
        .arg("true")
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success());
    if !available {
        eprintln!(
            "DID NOT RUN: this machine does not allow `unshare` of a user and process namespace"
        );
        return;
    }
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let sandbox = Sandbox::new();
    let mut unshare = with_a_stranger(&sandbox, true);
    let guard = child_with(unshare.pid(), "guard");
    let stranger = child_with(guard, "8");
    sandbox.wait_ready(None);
    let server = child_with(guard, "serve");
    let engine = engine_of(&sandbox);
    wait_until("the stranger to be collected", || {
        state_of(stranger).is_none()
    });

    // The end of its own server is still its own to take; the engine is left to it, as to any first process.
    send_signal(server, "-KILL");
    unshare.wait_told("ended by signal 9; starting it again in 1s", 1, STARTUP);
    let next = child_with(guard, "serve");
    assert_ne!(next, server);
    sandbox.wait_ready(None);
    assert_eq!(engine_of(&sandbox), engine);
    send_signal(engine, "-KILL");
    wait_until("the engine to be collected", || state_of(engine).is_none());

    send_signal(guard, "-TERM");
    assert_eq!(
        unshare.wait_exit(Duration::from_secs(30)),
        Some(0),
        "{}",
        unshare.all()
    );
    sandbox.assert_no_process_left();
}

#[test]
fn a_guard_that_is_not_the_first_process_collects_nothing_of_others() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let sandbox = Sandbox::new();
    let mut guard = with_a_stranger(&sandbox, false);
    let stranger = child_with(guard.pid(), "8");
    sandbox.wait_ready(None);
    wait_until("the stranger to end", || state_of(stranger) == Some('Z'));
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(state_of(stranger), Some('Z'), "{}", guard.all());
    assert_eq!(guard.stop(), Some(0), "{}", guard.all());
    sandbox.assert_no_process_left();
}

#[test]
fn a_program_missing_for_a_while_is_tried_again_and_never_stops_the_guard() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let scratch = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let program = scratch.path().join("tickbrew");
    std::fs::hard_link(BIN, &program).unwrap();
    let sandbox = Sandbox::new();
    let mut guard = sandbox.guard_from(&program, &sandbox.serve_args(free_addr()));
    let first = sandbox.wait_ready(None);
    // As an update does: the guard's own file is gone for a moment.
    std::fs::remove_file(&program).unwrap();
    send_signal(first, "-KILL");
    guard.wait_told("cannot start the server", 1, STARTUP);
    assert!(guard.running());
    std::fs::hard_link(BIN, &program).unwrap();
    let second = sandbox.wait_ready(Some(first));
    assert_eq!(
        guard.told("cannot start the server").len(),
        1,
        "{}",
        guard.all()
    );
    guard.wait_told(
        &format!("started the server (process {second})"),
        1,
        STARTUP,
    );
    assert_eq!(guard.stop(), Some(0), "{}", guard.all());
    sandbox.assert_no_process_left();
}

#[test]
fn two_guards_at_once_leave_one_guard_and_one_server() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let sandbox = Sandbox::new();
    let args = sandbox.serve_args(free_addr());

    let mut first = sandbox.guard(&args);
    let mut second = sandbox.guard(&args);

    let deadline = Instant::now() + Duration::from_secs(15);
    let (loser, loser_code, mut winner) = loop {
        if let Some(code) = first.try_exit() {
            break (first, code, second);
        }
        if let Some(code) = second.try_exit() {
            break (second, code, first);
        }
        assert!(
            Instant::now() < deadline,
            "neither guard ended;\nfirst:\n{}\nsecond:\n{}",
            first.all(),
            second.all()
        );
        std::thread::sleep(Duration::from_millis(10));
    };

    assert_eq!(loser_code, Some(1), "{}", loser.all());
    assert_eq!(
        loser.told("another tickbrew guard already watches").len(),
        1,
        "{}",
        loser.all()
    );
    assert!(
        loser.told("started the server").is_empty(),
        "{}",
        loser.all()
    );
    assert!(
        winner.running(),
        "both guards ended;\nwinner:\n{}\nloser:\n{}",
        winner.all(),
        loser.all()
    );

    let server = sandbox.wait_ready(None);
    assert!(
        winner.running(),
        "survivor ended unexpectedly:\n{}",
        winner.all()
    );
    winner.wait_told(
        &format!("started the server (process {server})"),
        1,
        STARTUP,
    );
    assert_eq!(
        winner.told("started the server").len(),
        1,
        "{}",
        winner.all()
    );
    let (health_code, health_line) = sandbox.health();
    assert_eq!(health_code, Some(0), "{health_line}");
    assert_eq!(
        health_line["pid"].as_u64(),
        Some(u64::from(server)),
        "{health_line}"
    );
    let engine = engine_of(&sandbox);
    let mut alive = processes_of(sandbox.dir.path());
    alive.sort_unstable();
    let mut expected = vec![winner.pid(), server, engine];
    expected.sort_unstable();
    assert_eq!(alive, expected, "only one guard, one server and one engine");

    drop(loser);
    assert_eq!(winner.stop(), Some(0), "{}", winner.all());
    assert!(!pid_alive(server) && !pid_alive(engine));
    sandbox.assert_no_process_left();
}

#[test]
fn a_held_settings_lock_retries_with_status_1_and_recovers_when_released() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let sandbox = Sandbox::new();
    let state_dir = sandbox.path("state");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&state_dir)
        .unwrap();
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(state_dir.join("account-settings.json.lock"))
        .unwrap();
    rustix::fs::flock(&lock, rustix::fs::FlockOperation::NonBlockingLockExclusive).unwrap();
    assert!(!sandbox.rt().join("engine.sock").exists());

    let mut guard = sandbox.guard(&sandbox.serve_args(free_addr()));
    let deadline = Instant::now() + STARTUP;
    while guard
        .told("ended with status 1; starting it again in 5s")
        .is_empty()
    {
        assert!(
            guard.running(),
            "guard stopped instead of retrying:\n{}",
            guard.all()
        );
        assert!(
            Instant::now() < deadline,
            "guard never retried twice:\n{}",
            guard.all()
        );
        std::thread::sleep(Duration::from_millis(25));
    }
    assert_eq!(
        guard
            .told("ended with status 1; starting it again in 1s")
            .len(),
        1,
        "{}",
        guard.all()
    );
    assert!(guard.told("status 2").is_empty(), "{}", guard.all());
    assert!(guard.running(), "{}", guard.all());
    assert!(
        guard.all().contains("its settings file is in use"),
        "expected the server to tell what it waited for:\n{}",
        guard.all()
    );
    assert!(
        !sandbox.rt().join("engine.log").exists(),
        "no engine was started"
    );

    drop(lock);
    let server = sandbox.wait_ready(None);
    assert!(guard.told("status 2").is_empty(), "{}", guard.all());
    assert_eq!(guard.stop(), Some(0), "{}", guard.all());
    assert!(!pid_alive(server));
    sandbox.assert_no_process_left();
}

#[test]
fn guard_with_default_options_creates_private_xdg_dir_writes_options_and_uses_own_session() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let sandbox = Sandbox::new();
    let xdg = sandbox.path("xdg-run");
    std::fs::DirBuilder::new().mode(0o700).create(&xdg).unwrap();
    let runtime_dir = xdg.join("tickbrew");
    let health_socket = runtime_dir.join("health.sock");
    assert!(!runtime_dir.exists());

    let mut cmd = sandbox.command(Path::new(BIN), "guard");
    cmd.arg("--").args(sandbox.serve_args(free_addr()));
    let mut guard = Guard::spawn(cmd);

    let deadline = Instant::now() + STARTUP;
    let server = loop {
        let out = sandbox
            .command(Path::new(BIN), "health")
            .output()
            .expect("run tickbrew health");
        let line: Value = serde_json::from_slice(&out.stdout).unwrap_or(Value::Null);
        if out.status.code() == Some(0) {
            break line["pid"].as_u64().expect("a health line with a pid") as u32;
        }
        assert!(
            Instant::now() < deadline,
            "no server became ready: {:?} {line}; stderr:\n{}",
            out.status.code(),
            guard.all()
        );
        std::thread::sleep(Duration::from_millis(50));
    };

    let meta = std::fs::symlink_metadata(&runtime_dir).unwrap();
    assert!(
        meta.is_dir(),
        "{} is not a directory",
        runtime_dir.display()
    );
    assert_eq!(meta.mode() & 0o777, 0o700);

    let raw_cmdline = std::fs::read(format!("/proc/{server}/cmdline")).unwrap();
    let cmdline: Vec<String> = raw_cmdline
        .split(|&b| b == 0)
        .filter(|s| !s.is_empty())
        .map(|s| String::from_utf8_lossy(s).into_owned())
        .collect();
    let expected_rt = runtime_dir.to_str().unwrap();
    let expected_sock = health_socket.to_str().unwrap();
    assert!(
        cmdline
            .windows(2)
            .any(|w| w == ["--runtime-dir", expected_rt]),
        "missing --runtime-dir {expected_rt} in {cmdline:?}"
    );
    assert!(
        cmdline
            .windows(2)
            .any(|w| w == ["--health-socket", expected_sock]),
        "missing --health-socket {expected_sock} in {cmdline:?}"
    );

    let stat = std::fs::read_to_string(format!("/proc/{server}/stat")).unwrap();
    let session = stat
        .rsplit(')')
        .next()
        .unwrap()
        .split_whitespace()
        .nth(3)
        .unwrap();
    assert_eq!(session, server.to_string(), "its own session: {stat}");

    assert_eq!(guard.stop(), Some(0), "{}", guard.all());
    assert!(!pid_alive(server));
    sandbox.assert_no_process_left();
}

#[test]
fn guard_refuses_inline_runtime_dir_after_separator_and_allows_it_as_engine_arg_value() {
    let sandbox = Sandbox::new();
    let rt = sandbox.text("rt");

    let refused_out = refused(&sandbox, &["--", &format!("--runtime-dir={rt}")]);
    let stderr = String::from_utf8_lossy(&refused_out.stderr);
    assert_eq!(refused_out.status.code(), Some(2), "{stderr}");
    assert!(
        stderr.contains("--runtime-dir goes before `--`, as an option of the guard"),
        "{stderr}"
    );
    assert!(!stderr.contains("started the server"), "{stderr}");

    let allowed_out = refused(&sandbox, &["--", "--engine-arg", "--runtime-dir", "--help"]);
    let allowed_stderr = String::from_utf8_lossy(&allowed_out.stderr);
    assert_eq!(
        allowed_out.status.code(),
        Some(0),
        "stdout: {}\nstderr: {allowed_stderr}",
        String::from_utf8_lossy(&allowed_out.stdout)
    );
    assert!(
        String::from_utf8_lossy(&allowed_out.stdout).starts_with("usage: tickbrew serve"),
        "{}",
        String::from_utf8_lossy(&allowed_out.stdout)
    );
    assert!(!allowed_stderr.contains("goes before"), "{allowed_stderr}");
    sandbox.assert_no_process_left();
}
