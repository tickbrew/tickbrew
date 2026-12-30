//! Black-box tests of `tickbrew engine-stop`: it ends in order an engine that has no Gateway, and nothing else
//! (`docs/engine-outlives-gateway.md` § The Gateway).

#![cfg(target_os = "linux")]

mod common;

use std::{
    io::{Read, Write},
    os::unix::{
        fs::PermissionsExt,
        net::{UnixListener, UnixStream},
    },
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    time::{Duration, Instant},
};

use common::{
    ALICE, Frozen, ID_A, SERIAL, SIM_1, Server, assert_no_command_twice, engine_lines, engines_of,
    gateway_for, kill_engines, pid_alive, socket_peer_pid, submit, wait_state, wait_until,
};
use serde_json::json;

const BIN: &str = env!("CARGO_BIN_EXE_tickbrew");
/// Longer than every limit of the command: 5 s for a `hello` and then 15 s for the end.
const COMMAND_LIMIT: Duration = Duration::from_secs(45);

/// The directory of a test without a real server. No engine that names it outlives it, also when the test
/// fails.
struct Scratch(tempfile::TempDir);

impl Drop for Scratch {
    fn drop(&mut self) {
        kill_engines(self.0.path());
    }
}

impl Scratch {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    fn dir(&self) -> &Path {
        self.0.path()
    }
}

fn socket(dir: &Path) -> PathBuf {
    dir.join("rt/engine.sock")
}

fn settings(dir: &Path) -> PathBuf {
    dir.join("state/account-settings.json")
}

fn command(args: &[&str]) -> Command {
    let mut command = Command::new(BIN);
    command.arg("engine-stop").args(args);
    command
}

/// `engine-stop` on the directories of the server of `dir`.
fn stop_command(dir: &Path) -> Command {
    let mut command = command(&[]);
    command
        .arg("--runtime-dir")
        .arg(dir.join("rt"))
        .arg("--state-dir")
        .arg(dir.join("state"));
    command
}

/// `serve` with the runtime directory of `runtime` and the state directory of `state`.
fn serve_command(runtime: &Path, state: &Path) -> Command {
    let mut command = Command::new(BIN);
    command
        .args(["serve", "--listen", "127.0.0.1:0"])
        .arg("--runtime-dir")
        .arg(runtime.join("rt"))
        .arg("--state-dir")
        .arg(state.join("state"))
        .arg("--engine-log")
        .arg(runtime.join("engine.log"));
    command
}

/// A process that is killed if the test ends before it does.
struct Running(Option<Child>);

impl Drop for Running {
    fn drop(&mut self) {
        if let Some(child) = &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Running {
    fn start(mut command: Command) -> Self {
        let child = command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn tickbrew");
        Self(Some(child))
    }

    fn pid(&self) -> u32 {
        self.0.as_ref().unwrap().id()
    }

    fn running(&mut self) -> bool {
        self.0.as_mut().unwrap().try_wait().unwrap().is_none()
    }

    fn finish(mut self) -> Ended {
        let deadline = Instant::now() + COMMAND_LIMIT;
        while self.running() {
            assert!(
                Instant::now() < deadline,
                "did not end within {COMMAND_LIMIT:?}"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        let Output {
            status,
            stdout,
            stderr,
        } = self.0.take().unwrap().wait_with_output().unwrap();
        Ended {
            code: status.code(),
            out: String::from_utf8_lossy(&stdout).into_owned(),
            err: String::from_utf8_lossy(&stderr).into_owned(),
        }
    }
}

#[derive(Debug)]
struct Ended {
    code: Option<i32>,
    out: String,
    err: String,
}

impl Ended {
    /// It ended with `0` and one line on stdout, and nothing on stderr.
    fn done(&self) -> &str {
        assert_eq!(self.code, Some(0), "{self:?}");
        assert!(self.err.is_empty(), "{self:?}");
        assert_eq!(self.out.lines().count(), 1, "{self:?}");
        &self.out
    }

    /// It ended with `1` and one line on stderr, and nothing on stdout.
    fn failed(&self) -> &str {
        assert_eq!(self.code, Some(1), "{self:?}");
        assert!(self.out.is_empty(), "{self:?}");
        assert_eq!(self.err.lines().count(), 1, "{self:?}");
        assert!(self.err.starts_with("tickbrew engine-stop: "), "{self:?}");
        &self.err
    }
}

fn run(command: Command) -> Ended {
    Running::start(command).finish()
}

/// How many file locks `pid` holds, asked of the kernel: trying a lock to see would take it.
fn locks_of(pid: u32) -> usize {
    let pid = pid.to_string();
    std::fs::read_to_string("/proc/locks")
        .unwrap()
        .lines()
        .filter(|line| {
            let fields: Vec<&str> = line.split_whitespace().collect();
            fields.get(1) == Some(&"FLOCK") && fields.get(4) == Some(&pid.as_str())
        })
        .count()
}

/// Waits until `stop` holds the two locks of `serve`, and then sees that it goes on waiting.
fn waits(stop: &mut Running) {
    wait_until("engine-stop to hold the locks of serve", || {
        !stop.running() || locks_of(stop.pid()) >= 2
    });
    std::thread::sleep(Duration::from_secs(1));
    assert!(stop.running(), "it waits");
}

/// The lock of the settings file of `dir`, held as a living engine holds it.
fn hold_settings(dir: &Path) -> std::fs::File {
    std::fs::create_dir_all(dir.join("state")).unwrap();
    let lock = std::fs::File::create(dir.join("state/account-settings.json.lock")).unwrap();
    rustix::fs::flock(&lock, rustix::fs::FlockOperation::LockExclusive).unwrap();
    lock
}

/// Nobody holds the lock of the settings file.
fn settings_free(dir: &Path) -> bool {
    let lock = std::fs::File::open(dir.join("state/account-settings.json.lock")).unwrap();
    rustix::fs::flock(&lock, rustix::fs::FlockOperation::NonBlockingLockExclusive).is_ok()
}

fn engine_log(dir: &Path) -> String {
    std::fs::read_to_string(dir.join("engine.log")).unwrap()
}

/// The line the node writes at the end of an orderly stop.
const STOPPED_IN_ORDER: &str = "Event loop stopped";

fn engine_of(dir: &Path) -> u32 {
    let engines: Vec<u32> = engines_of(dir)
        .into_iter()
        .filter(|&p| pid_alive(p))
        .collect();
    assert_eq!(engines.len(), 1, "exactly one engine: {engines:?}");
    engines[0]
}

/// A real server with its real engine and a working order; then the server dies and leaves the engine alone.
fn engine_alone() -> (Server, u32) {
    let mut server = Server::real(None);
    let price = json!({"order_type":"limit","price":"90.00"});
    submit(&server, SIM_1, ALICE, ID_A, "buy", price);
    wait_state(&server, SIM_1, ALICE, ID_A, "accepted");
    let engine = engine_of(server.dir.path());
    server.child.kill().unwrap();
    server.child.wait().unwrap();
    assert!(pid_alive(engine), "the engine outlives its server");
    (server, engine)
}

#[test]
fn an_engine_alone_is_stopped_in_order() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (server, engine) = engine_alone();
    let dir = server.dir.path();
    assert!(!engine_log(dir).contains(STOPPED_IN_ORDER));

    let asked = Instant::now();
    let ended = run(stop_command(dir));
    eprintln!("TIMING {:?}", asked.elapsed());
    let line = ended.done();
    assert!(line.contains(&format!("process {engine}")), "{line}");
    assert!(!pid_alive(engine), "{line}");
    assert!(!socket(dir).exists(), "no socket file is left");
    assert!(settings_free(dir));
    let log = engine_log(dir);
    assert!(log.contains(STOPPED_IN_ORDER), "{log}");
    // The working order stays at the venue: nothing was canceled and nothing was sent.
    assert!(!log.contains("OrderCanceled"), "{log}");
    assert!(!log.contains("PendingCancel"), "{log}");
    assert_eq!(engine_lines(&server.command_log()).len(), 1);
    assert_no_command_twice(&server.command_log(), &[ID_A]);
}

/// One command to Valkey, as a line; the first line of the reply.
fn valkey(addr: &str, command: &str) -> String {
    let mut stream = std::net::TcpStream::connect(addr).expect("connecting to Valkey");
    stream
        .write_all(format!("{command}\r\n").as_bytes())
        .unwrap();
    let mut reply = [0u8; 64];
    let read = stream.read(&mut reply).unwrap();
    String::from_utf8_lossy(&reply[..read]).trim().to_owned()
}

#[test]
#[ignore = "requires an empty Valkey server; set TICKBREW_TEST_VALKEY=host:port and run with --ignored"]
fn a_working_order_is_still_there_after_the_engine_is_stopped() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let addr = std::env::var("TICKBREW_TEST_VALKEY")
        .expect("set TICKBREW_TEST_VALKEY=host:port to run against a Valkey server");
    let (host, port) = addr.rsplit_once(':').expect("host:port");
    assert_eq!(valkey(&addr, "DBSIZE"), ":0", "use an empty database");
    struct Keys<'a>(&'a str);
    impl Drop for Keys<'_> {
        fn drop(&mut self) {
            valkey(self.0, "FLUSHDB");
        }
    }
    let _keys = Keys(&addr);

    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("gateway.json");
    std::fs::write(
        &config,
        format!(
            r#"{{"users":[{{"name":"alice","token":"{ALICE}"}}],
                "accounts":[{{"id":"SIM-001","owner":"alice","currency":"USD","starting_balance":"1000000"}}],
                "instruments":[{{"symbol":"SYN","tick_size":"0.25","size_increment":"1","quote_currency":"USD",
                    "start_price":"100.00","top_size":"10"}}],
                "cache_database":{{"type":"redis","host":"{host}","port":{port}}}}}"#
        ),
    )
    .unwrap();
    let script = dir.path().join("script.txt");
    std::fs::write(&script, "100.00\n".repeat(2000)).unwrap();
    let mut args = vec!["--config".to_owned(), config.to_str().unwrap().to_owned()];
    for a in [
        "--script",
        &format!("SYN={}", script.display()),
        "--interval-ms",
        "100",
    ] {
        args.extend(["--engine-arg".to_owned(), a.to_owned()]);
    }
    let mut server = Server::start_in(dir, &args);
    let price = json!({"order_type":"limit","price":"90.00"});
    submit(&server, SIM_1, ALICE, ID_A, "buy", price);
    let order = wait_state(&server, SIM_1, ALICE, ID_A, "accepted");
    let engine = engine_of(server.dir.path());
    server.child.kill().unwrap();
    server.child.wait().unwrap();

    run(stop_command(server.dir.path())).done();
    assert!(!pid_alive(engine));

    let dir = std::mem::replace(&mut server.dir, tempfile::tempdir().unwrap());
    let next = Server::start_in(dir, &args);
    let back = wait_state(&next, SIM_1, ALICE, ID_A, "accepted");
    assert_eq!(back["client_order_id"], order["client_order_id"]);
    assert_ne!(engine_of(next.dir.path()), engine);
}

#[test]
fn with_no_engine_it_says_where_it_looked_and_ends_with_0() {
    let scratch = Scratch::new();
    let ended = run(stop_command(scratch.dir()));
    let line = ended.done();
    assert!(line.contains("no engine"), "{line}");
    let socket = socket(scratch.dir());
    assert!(line.contains(socket.to_str().unwrap()), "{line}");
    let settings = settings(scratch.dir());
    assert!(line.contains(settings.to_str().unwrap()), "{line}");
    assert!(
        !scratch.dir().join("state").exists(),
        "no state directory is created"
    );
}

#[test]
fn an_engine_that_is_closing_is_waited_for() {
    let scratch = Scratch::new();
    let held = hold_settings(scratch.dir());
    let mut stop = Running::start(stop_command(scratch.dir()));
    waits(&mut stop);
    // A server that starts meanwhile ends with 1, and no engine appears.
    let refused = run(serve_command(scratch.dir(), scratch.dir()));
    assert_eq!(refused.code, Some(1), "{refused:?}");
    assert!(refused.err.contains("already running"), "{refused:?}");
    assert!(engines_of(scratch.dir()).is_empty(), "no engine appears");
    assert!(stop.running(), "it was waiting while the server started");
    drop(held);
    let ended = stop.finish();
    assert!(ended.done().contains("no engine"), "{ended:?}");
}

#[test]
fn an_engine_that_closes_the_connection_before_its_hello_is_waited_for() {
    let scratch = Scratch::new();
    std::fs::create_dir_all(scratch.dir().join("rt")).unwrap();
    let listener = UnixListener::bind(socket(scratch.dir())).unwrap();
    listener.set_nonblocking(true).unwrap();
    let path = socket(scratch.dir());
    // It ends three tries before their hello, and only then goes away. A try is two connections: the one that
    // asks, and the one that checks who listens.
    let closing = std::thread::spawn(move || {
        let until = Instant::now() + COMMAND_LIMIT;
        let accept = || loop {
            match listener.accept() {
                Ok((stream, _)) => return Some(stream),
                Err(_) if Instant::now() < until => std::thread::sleep(Duration::from_millis(10)),
                Err(_) => return None,
            }
        };
        let mut tries = 0;
        while tries < 3 {
            let (Some(asking), Some(checking)) = (accept(), accept()) else {
                break;
            };
            drop((asking, checking));
            tries += 1;
        }
        std::fs::remove_file(path).unwrap();
        tries
    });
    let ended = run(stop_command(scratch.dir()));
    assert!(ended.done().contains("no engine"), "{ended:?}");
    assert_eq!(closing.join().unwrap(), 3, "it was asked again");
}

#[test]
fn a_settings_file_still_taken_after_the_limit_is_1() {
    let scratch = Scratch::new();
    let _held = hold_settings(scratch.dir());
    let asked = Instant::now();
    let ended = run(stop_command(scratch.dir()));
    assert!(asked.elapsed() >= Duration::from_secs(15), "{ended:?}");
    let line = ended.failed();
    let settings = settings(scratch.dir());
    assert!(line.contains(settings.to_str().unwrap()), "{line}");
    assert!(line.contains("15 s"), "{line}");
}

#[test]
fn an_engine_that_is_starting_is_stopped_once_it_listens() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let scratch = Scratch::new();
    let dir = scratch.dir();
    std::fs::create_dir_all(dir.join("rt")).unwrap();
    std::fs::create_dir_all(dir.join("state")).unwrap();
    let fifo = dir.join("script.fifo");
    rustix::fs::mknodat(
        rustix::fs::CWD,
        &fifo,
        rustix::fs::FileType::Fifo,
        rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
        0,
    )
    .unwrap();
    // It takes its settings file and then waits for its script, before it listens.
    let log = std::fs::File::create(dir.join("engine.log")).unwrap();
    let mut command = Command::new(BIN);
    command
        .arg("engine")
        .arg("--socket")
        .arg(socket(dir))
        .arg("--settings-file")
        .arg(settings(dir))
        .arg("--script")
        .arg(format!("SYN={}", fifo.display()))
        .args(["--interval-ms", "100"])
        .stdin(Stdio::null())
        .stdout(log.try_clone().unwrap())
        .stderr(log);
    let mut engine = Running(Some(command.spawn().unwrap()));
    let pid = engine.pid();
    wait_until("the engine to take its settings file", || {
        locks_of(pid) >= 1
    });

    let mut stop = Running::start(stop_command(dir));
    wait_until("engine-stop to hold the locks of serve", || {
        !stop.running() || locks_of(stop.pid()) >= 2
    });
    assert!(stop.running(), "it waits");
    // The engine goes on at once, so that it has nearly the whole wait to start.
    std::fs::write(&fifo, "100.00\n".repeat(100)).unwrap();

    let ended = stop.finish();
    let line = ended.done();
    assert!(line.contains(&format!("process {pid}")), "{line}");
    assert!(!engine.running(), "{line}");
    assert!(!socket(dir).exists());
    assert!(settings_free(dir));
}

#[test]
fn a_server_that_runs_or_is_frozen_keeps_its_engine() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut server = Server::real(None);
    let dir = server.dir.path().to_owned();
    let engine = engine_of(&dir);
    for frozen in [false, true] {
        let held = frozen.then(|| Frozen::new(server.pid()));
        let ended = run(stop_command(&dir));
        let line = ended.failed();
        assert!(line.contains("running"), "{line}");
        assert!(line.contains("frozen"), "{line}");
        assert!(line.contains("SIGTERM"), "{line}");
        assert!(pid_alive(engine), "{line}");
        assert!(server.child.try_wait().unwrap().is_none(), "{line}");
        drop(held);
    }
    assert_eq!(
        server.get("/v1/ns/engine", Some(ALICE)).1["state"],
        "running"
    );
    assert!(!engine_log(&dir).contains(STOPPED_IN_ORDER));
}

/// Whether SIGTERM waits for `pid` to go on.
fn sigterm_pending(pid: u32) -> bool {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
    status
        .lines()
        .filter_map(|line| {
            line.strip_prefix("ShdPnd:")
                .or_else(|| line.strip_prefix("SigPnd:"))
        })
        .filter_map(|mask| u64::from_str_radix(mask.trim(), 16).ok())
        .any(|mask| mask & (1 << 14) != 0)
}

#[test]
fn a_frozen_engine_is_named_left_alone_and_is_1() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (server, engine) = engine_alone();
    let dir = server.dir.path();
    let frozen = Frozen::new(engine);
    let asked = Instant::now();
    let ended = run(stop_command(dir));
    assert!(asked.elapsed() >= Duration::from_secs(5), "{ended:?}");
    let line = ended.failed();
    assert_names_a_silent_process(line, engine);
    // Asked while it is still frozen, when a signal sent to it would still be waiting.
    assert!(!sigterm_pending(engine), "nothing was signaled: {line}");

    drop(frozen);
    std::thread::sleep(Duration::from_secs(1));
    assert!(pid_alive(engine), "it goes on");
    assert!(!engine_log(dir).contains(STOPPED_IN_ORDER));
    // It answers again and is stopped as any other.
    run(stop_command(dir)).done();
    assert!(!pid_alive(engine));
}

/// What is told of a listener that says nothing: which process it is, and that it is left to a person.
fn assert_names_a_silent_process(line: &str, pid: u32) {
    assert!(line.contains(&format!("process {pid}")), "{line}");
    assert!(line.contains("did not answer in 5 s"), "{line}");
    assert!(line.contains("not signaled"), "{line}");
    assert!(line.contains("you know that it is the engine"), "{line}");
    assert!(line.contains("end it by its number"), "{line}");
}

/// The lock of the socket alone keeps them apart: the two have each a runtime directory of its own.
#[test]
fn a_stop_is_refused_while_a_server_uses_its_engine_socket() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let engine = engine_of(server.dir.path());
    let other = Scratch::new();
    let mut command = stop_command(other.dir());
    command
        .arg("--engine-socket")
        .arg(socket(server.dir.path()));
    let ended = run(command);
    let line = ended.failed();
    assert!(line.contains("uses the engine socket"), "{line}");
    assert!(line.contains("SIGTERM"), "{line}");
    assert!(pid_alive(engine), "{line}");
}

#[test]
fn a_server_is_refused_while_a_stop_holds_its_engine_socket() {
    let scratch = Scratch::new();
    let other = Scratch::new();
    let shared = scratch.dir().join("engine.sock");
    let _held = hold_settings(scratch.dir());
    let mut command = stop_command(scratch.dir());
    command.arg("--engine-socket").arg(&shared);
    let mut stop = Running::start(command);
    waits(&mut stop);

    let mut serve = serve_command(other.dir(), other.dir());
    serve.arg("--engine-socket").arg(&shared);
    let refused = run(serve);
    assert_eq!(refused.code, Some(1), "{refused:?}");
    assert!(
        refused.err.contains("uses the engine socket"),
        "{refused:?}"
    );
    assert!(engines_of(other.dir()).is_empty(), "no engine appears");
    assert!(stop.running(), "it was waiting while the server started");
}

/// Set for the process of [`a_fake_engine_process`]: the directory it serves.
const FAKE_ENGINE: &str = "TICKBREW_TEST_FAKE_ENGINE";

/// Not a test by itself: with [`FAKE_ENGINE`] set it is a process that says `hello` as an engine does and,
/// some time after SIGTERM, writes in `asked` whether the connection that asked it is still open, and ends.
#[test]
fn a_fake_engine_process() {
    let Some(dir) = std::env::var_os(FAKE_ENGINE).map(PathBuf::from) else {
        return;
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        use tokio::{io::AsyncWriteExt, signal::unix::SignalKind};
        let mut term = tokio::signal::unix::signal(SignalKind::terminate()).unwrap();
        let listener = tokio::net::UnixListener::bind(socket(&dir)).unwrap();
        let hello = concat!(
            r#"{"v":1,"type":"hello","engine":"tickbrew-engine","version":"0","nautilus":"0","#,
            r#""run_id":"0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0a","accounts":[],"instruments":[]}"#,
            "\n"
        );
        // The first connection is the one that asks; the next ones check who listens.
        let mut taken = Vec::new();
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let (mut stream, _) = accepted.unwrap();
                    let _ = stream.write_all(hello.as_bytes()).await;
                    taken.push(stream);
                }
                _ = term.recv() => break,
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
        let asked = match taken[0].try_read(&mut [0u8; 1]) {
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => "open",
            _ => "closed",
        };
        std::fs::write(dir.join("asked"), asked).unwrap();
        std::fs::remove_file(socket(&dir)).unwrap();
    });
}

#[test]
fn the_connection_that_asked_stays_open_until_the_engine_has_ended() {
    let scratch = Scratch::new();
    std::fs::create_dir_all(scratch.dir().join("rt")).unwrap();
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "a_fake_engine_process"])
        .env(FAKE_ENGINE, scratch.dir());
    let engine = Running::start(command);
    wait_until("the fake engine to listen", || {
        socket(scratch.dir()).exists()
    });

    let ended = run(stop_command(scratch.dir()));
    let line = ended.done();
    assert!(
        line.contains(&format!("process {}", engine.pid())),
        "{line}"
    );
    let asked = std::fs::read_to_string(scratch.dir().join("asked")).unwrap();
    assert_eq!(asked, "open", "{line}");
}

#[test]
fn an_engine_with_a_client_is_left_alone_and_one_without_is_stopped_wherever_it_listens() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // Started by this test: it does not outlive its parent, and its socket is in no runtime directory here.
    let engine = common::Engine::start(&"100.00\n".repeat(2000));
    let socket = engine.socket();
    let pid = socket_peer_pid(&socket).unwrap();
    // It listens once it has the engine link.
    let server = gateway_for(&socket);
    let link = || server.get(&format!("{SIM_1}/link"), Some(ALICE)).1;
    assert!(link()["state"].is_null(), "{}", link());
    let scratch = Scratch::new();
    let stop = || {
        let mut command = stop_command(scratch.dir());
        command.arg("--engine-socket").arg(&socket);
        run(command)
    };

    let asked = Instant::now();
    let ended = stop();
    assert!(asked.elapsed() >= Duration::from_secs(15), "{ended:?}");
    let line = ended.failed();
    assert!(line.contains("another program is using it"), "{line}");
    assert!(line.contains("--no-spawn-engine"), "{line}");
    assert!(line.contains("first"), "{line}");
    assert!(pid_alive(pid), "{line}");
    assert!(link()["state"].is_null(), "its client keeps it: {}", link());

    drop(server);
    let ended = stop();
    let line = ended.done();
    assert!(line.contains(&format!("process {pid}")), "{line}");
    assert!(!pid_alive(pid), "{line}");
    assert!(!socket.exists(), "{line}");
}

/// What listens on the engine socket of `scratch` in place of an engine: `answer` gets each connection. It is
/// this test process, so a signal sent to it would end the whole test.
fn fake(scratch: &Scratch, answer: impl Fn(&mut UnixStream) + Send + 'static) {
    std::fs::create_dir_all(scratch.dir().join("rt")).unwrap();
    let listener = UnixListener::bind(socket(scratch.dir())).unwrap();
    std::thread::spawn(move || {
        let mut kept = Vec::new();
        for mut stream in listener.incoming().map_while(Result::ok) {
            answer(&mut stream);
            kept.push(stream);
        }
    });
}

#[test]
fn what_is_not_an_engine_of_this_user_is_left_alone_with_1() {
    let scratch = Scratch::new();
    fake(&scratch, |s| {
        let _ = s.write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n");
    });
    let _held = hold_settings(scratch.dir());
    let ended = run(stop_command(scratch.dir()));
    let line = ended.failed();
    assert!(line.contains("not an engine"), "{line}");

    // One that cannot be asked: whose it is cannot be known. Root may ask any.
    if rustix::process::geteuid().is_root() {
        return;
    }
    std::fs::set_permissions(
        socket(scratch.dir()),
        std::fs::Permissions::from_mode(0o000),
    )
    .unwrap();
    let ended = run(stop_command(scratch.dir()));
    let line = ended.failed();
    assert!(line.contains("cannot tell whose process"), "{line}");
}

/// The listener is this test process: a signal to it would end the whole test.
#[test]
fn what_does_not_answer_is_not_signaled_also_with_the_settings_file_held() {
    let scratch = Scratch::new();
    fake(&scratch, |_| {});
    for held in [false, true] {
        let _held = held.then(|| hold_settings(scratch.dir()));
        let asked = Instant::now();
        let ended = run(stop_command(scratch.dir()));
        assert!(asked.elapsed() >= Duration::from_secs(5), "{ended:?}");
        assert_names_a_silent_process(ended.failed(), std::process::id());
    }
}

/// Fills the queue of a listener that takes nothing, so that the next connection is refused as full.
async fn fill(socket: &Path) -> Vec<tokio::net::UnixStream> {
    let mut queued = Vec::new();
    for _ in 0..32 {
        match tokio::net::UnixStream::connect(socket).await {
            Ok(stream) => queued.push(stream),
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => return queued,
            Err(e) => panic!("filling the queue: {e}"),
        }
    }
    panic!("the queue did not fill");
}

#[test]
fn a_full_queue_is_1_and_nothing_is_signaled() {
    let scratch = Scratch::new();
    std::fs::create_dir_all(scratch.dir().join("rt")).unwrap();
    let _held = hold_settings(scratch.dir());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let listener = tokio::net::UnixSocket::new_stream().unwrap();
        listener.bind(socket(scratch.dir())).unwrap();
        let _listener = listener.listen(1).unwrap();
        let _queued = fill(&socket(scratch.dir())).await;
        let asked = Instant::now();
        let ended = run(stop_command(scratch.dir()));
        assert!(asked.elapsed() >= Duration::from_secs(5), "{ended:?}");
        let line = ended.failed();
        assert!(line.contains("takes no connection"), "{line}");
        assert!(line.contains("nothing is signaled"), "{line}");
    });
}

#[test]
fn wrong_arguments_and_paths_that_serve_refuses_are_2() {
    let scratch = Scratch::new();
    let dir = scratch.dir();
    let refused = |mut command: Command, needle: &str| {
        let ended = Running::start({
            command.current_dir(dir);
            command
        })
        .finish();
        assert_eq!(ended.code, Some(2), "{ended:?}");
        assert!(ended.out.is_empty(), "{ended:?}");
        assert!(ended.err.starts_with("tickbrew engine-stop: "), "{ended:?}");
        assert!(ended.err.contains(needle), "{ended:?}");
    };
    refused(command(&["--nope"]), "unknown argument");
    refused(command(&["extra"]), "unknown argument");
    for flag in ["--runtime-dir", "--state-dir", "--engine-socket"] {
        refused(command(&[flag]), "needs a value");
        let needle = format!("{flag} needs a value");
        refused(command(&[flag, ""]), &needle);
        refused(command(&[&format!("{flag}=")]), &needle);
    }

    std::fs::write(dir.join("file"), "").unwrap();
    std::os::unix::fs::symlink(dir.join("nowhere"), dir.join("dangling")).unwrap();
    let with = |runtime_dir: &str, state_dir: &str| {
        command(&["--runtime-dir", runtime_dir, "--state-dir", state_dir])
    };
    refused(with("file", "state"), "file");
    refused(with("rt", "file"), "file");
    refused(with("rt", "dangling"), "dangling");
    refused(with("rt", "dangling/"), "dangling");
    let mut relative_home = command(&["--runtime-dir", "rt"]);
    relative_home
        .env_remove("XDG_STATE_HOME")
        .env("HOME", "relative");
    refused(relative_home, "HOME");
    assert!(!dir.join("nowhere").exists());
}

#[test]
fn the_defaults_are_those_of_serve() {
    let scratch = Scratch::new();
    let mut defaults = command(&[]);
    defaults
        .env("XDG_RUNTIME_DIR", scratch.dir().join("run"))
        .env("XDG_STATE_HOME", scratch.dir().join("states"));
    let ended = run(defaults);
    let line = ended.done();
    let socket = scratch.dir().join("run/tickbrew/engine.sock");
    assert!(line.contains(socket.to_str().unwrap()), "{line}");
    let settings = scratch.dir().join("states/tickbrew/account-settings.json");
    assert!(line.contains(settings.to_str().unwrap()), "{line}");
    assert!(!scratch.dir().join("states").exists());

    // Each option may also carry its value.
    let inline = format!("--runtime-dir={}", scratch.dir().join("rt2").display());
    let state = format!("--state-dir={}", scratch.dir().join("state2").display());
    let ended = run(command(&[&inline, &state]));
    assert!(ended.done().contains("rt2/engine.sock"), "{ended:?}");
}
