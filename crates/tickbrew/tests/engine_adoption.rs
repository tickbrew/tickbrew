//! Black-box tests of an engine that outlives its Gateway: `tickbrew serve` takes it back, refuses what is not
//! the engine configured, and ends it only when asked to stop (`docs/engine-outlives-gateway.md` § The Gateway).

#![cfg(target_os = "linux")]

mod common;

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener},
    os::unix::net::{UnixListener, UnixStream},
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex, mpsc},
    time::{Duration, Instant},
};

use common::{
    ALICE, Frozen, ID_A, ID_B, ID_C, LIMIT, SERIAL, SIM_1, Watch, assert_no_command_twice,
    engines_of, http, kill_engines, pid_alive, send_signal, wait_until,
};
use serde_json::{Value, json};

const BIN: &str = env!("CARGO_BIN_EXE_tickbrew");
const STARTUP: Duration = Duration::from_secs(90);

/// The directory of one test. No engine that names it outlives it, also when the test fails: declare it before
/// the servers, so they are killed first.
struct Scratch(tempfile::TempDir);

impl Drop for Scratch {
    fn drop(&mut self) {
        kill_engines(self.0.path());
    }
}

impl Scratch {
    fn new() -> Self {
        let scratch = Self(tempfile::tempdir().unwrap());
        std::fs::write(scratch.path("script.txt"), "100.00\n".repeat(3000)).unwrap();
        scratch
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.path().join(name)
    }

    fn text(&self, name: &str) -> String {
        self.path(name).to_str().unwrap().to_owned()
    }

    fn rt(&self) -> PathBuf {
        self.path("rt")
    }

    fn socket(&self) -> PathBuf {
        self.rt().join("engine.sock")
    }

    fn engines(&self) -> Vec<u32> {
        engines_of(self.0.path())
            .into_iter()
            .filter(|&p| pid_alive(p))
            .collect()
    }

    fn engine(&self) -> u32 {
        let engines = self.engines();
        assert_eq!(engines.len(), 1, "exactly one engine: {engines:?}");
        engines[0]
    }

    /// The arguments of a real engine replaying a flat series of `SYN`, with a command log.
    fn engine_args(&self) -> Vec<String> {
        let script = format!("SYN={}", self.text("script.txt"));
        let log = self.text("commands.ndjson");
        [
            "--script",
            &script,
            "--interval-ms",
            "100",
            "--command-log",
            &log,
        ]
        .iter()
        .flat_map(|a| ["--engine-arg".to_owned(), (*a).to_owned()])
        .collect()
    }

    fn command(&self, state: &str, extra: &[String]) -> Command {
        let mut command = Command::new(BIN);
        command
            .arg("serve")
            .arg("--runtime-dir")
            .arg(self.rt())
            .arg("--state-dir")
            .arg(self.path(state))
            .arg("--engine-log")
            .arg(self.path("engine.log"));
        if !extra.iter().any(|a| a == "--listen") {
            command.args(["--listen", "127.0.0.1:0"]);
        }
        command.args(extra);
        command
    }

    fn serve(&self, extra: &[String]) -> Serve {
        Serve::spawn(self.command("state", extra))
    }

    /// A ready server with the engine of [`Self::engine_args`].
    fn ready(&self) -> Serve {
        let mut serve = self.serve(&self.engine_args());
        serve.addr();
        serve
    }

    fn health(&self) -> (Option<i32>, Value) {
        let out = Command::new(BIN)
            .arg("health")
            .arg("--runtime-dir")
            .arg(self.rt())
            .output()
            .unwrap();
        let line = serde_json::from_slice(&out.stdout).unwrap_or(Value::Null);
        (out.status.code(), line)
    }

    /// Nobody holds the lock of the settings file.
    fn settings_free(&self) -> bool {
        let lock = self.path("state/account-settings.json.lock");
        let file = std::fs::OpenOptions::new().write(true).open(lock).unwrap();
        rustix::fs::flock(&file, rustix::fs::FlockOperation::NonBlockingLockExclusive).is_ok()
    }
}

struct Serve {
    child: Child,
    lines: Arc<Mutex<Vec<String>>>,
    listening: mpsc::Receiver<SocketAddr>,
    addr: Option<SocketAddr>,
    /// Reads stderr into `lines` until the server closes it.
    reader: Option<std::thread::JoinHandle<()>>,
}

impl Drop for Serve {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

impl Serve {
    fn spawn(mut command: Command) -> Self {
        let mut child = command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn tickbrew serve");
        let lines = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&lines);
        let stderr = child.stderr.take().unwrap();
        let reader = std::thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                sink.lock().unwrap().push(line);
            }
        });
        let (tx, listening) = mpsc::channel();
        let stdout = child.stdout.take().unwrap();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if let Some(addr) = line.strip_prefix("tickbrew: listening on http://") {
                    let _ = tx.send(addr.parse().unwrap());
                }
            }
        });
        Self {
            child,
            lines,
            listening,
            addr: None,
            reader: Some(reader),
        }
    }

    /// The address, waiting for the server to be ready.
    fn addr(&mut self) -> SocketAddr {
        if let Some(addr) = self.addr {
            return addr;
        }
        let addr = self
            .listening
            .recv_timeout(STARTUP)
            .unwrap_or_else(|_| panic!("serve is not listening; stderr:\n{}", self.said()));
        self.addr = Some(addr);
        addr
    }

    fn said(&self) -> String {
        self.lines.lock().unwrap().join("\n")
    }

    fn wait_said(&self, needle: &str) -> String {
        let deadline = Instant::now() + LIMIT;
        loop {
            let found = self
                .lines
                .lock()
                .unwrap()
                .iter()
                .find(|l| l.contains(needle))
                .cloned();
            if let Some(line) = found {
                return line;
            }
            assert!(
                Instant::now() < deadline,
                "serve never said {needle:?}; stderr:\n{}",
                self.said()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn run_id(&self) -> String {
        let line = self.wait_said("connected to the engine, run_id ");
        line.rsplit(' ').next().unwrap().to_owned()
    }

    fn kill(&mut self) {
        send_signal(self.child.id(), "-KILL");
        self.child.wait().unwrap();
    }

    fn wait_exit(&mut self, limit: Duration) -> Option<i32> {
        let deadline = Instant::now() + limit;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                // Every line it said is in once its stderr is read to the end.
                if let Some(reader) = self.reader.take() {
                    reader.join().unwrap();
                }
                return status.code();
            }
            assert!(
                Instant::now() < deadline,
                "serve did not end within {limit:?}; stderr:\n{}",
                self.said()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn stop(&mut self) -> Option<i32> {
        send_signal(self.child.id(), "-TERM");
        self.wait_exit(LIMIT)
    }
}

fn get(addr: SocketAddr, path: &str) -> Value {
    let (status, body) = http(addr, "GET", path, Some(ALICE), None);
    assert_eq!(status, 200, "{path}: {body}");
    body
}

fn submit(addr: SocketAddr, id: &str, fields: Value) {
    let mut body =
        json!({"op":"submit","command_id":id,"instrument":"cfd/SYN","side":"buy","quantity":"1"});
    body.as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    let body = body.to_string();
    let mut last = (0, Value::Null);
    wait_until(&format!("{id} to be taken"), || {
        last = http(
            addr,
            "POST",
            &format!("{SIM_1}/orders"),
            Some(ALICE),
            Some(&body),
        );
        last.0 != 503
    });
    assert_eq!(last.0, 202, "{}", last.1);
}

fn wait_order(addr: SocketAddr, id: &str, state: &str) {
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

fn limit_order() -> Value {
    json!({"order_type":"limit","price":"90.00"})
}

fn engine_status(addr: SocketAddr) -> Value {
    get(addr, "/v1/ns/engine")
}

#[test]
fn a_killed_server_is_replaced_and_takes_its_engine_back() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let scratch = Scratch::new();
    let mut first = scratch.ready();
    let addr = first.addr();
    submit(addr, ID_A, json!({"order_type":"market"}));
    wait_order(addr, ID_A, "filled");
    submit(addr, ID_B, limit_order());
    wait_order(addr, ID_B, "accepted");
    let run_id = first.run_id();
    let engine = scratch.engine();
    assert_eq!(scratch.health().1["engine_outlives"], true);
    let engine_log = std::fs::read_to_string(scratch.path("engine.log")).unwrap();

    first.kill();
    std::thread::sleep(Duration::from_millis(300));
    assert!(pid_alive(engine), "the engine outlives its server");

    let started = Instant::now();
    let mut second = scratch.serve(&scratch.engine_args());
    let addr = second.addr();
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "ready in {:?}",
        started.elapsed()
    );
    assert_eq!(scratch.engine(), engine);
    assert_eq!(second.run_id(), run_id);
    // The log of a living engine is neither rotated nor emptied.
    assert!(!scratch.path("engine.log.1").exists());
    let kept = std::fs::read_to_string(scratch.path("engine.log")).unwrap();
    assert!(kept.starts_with(&engine_log), "{kept}");
    let said = second.wait_said("taking back");
    assert!(said.contains(&format!("process {engine}")), "{said}");
    assert!(said.contains(&run_id), "{said}");
    let (code, line) = scratch.health();
    assert_eq!(code, Some(0), "{line}");
    assert_eq!(line["engine_outlives"], true, "{line}");
    assert_eq!(engine_status(addr)["state"], "running");

    wait_order(addr, ID_B, "accepted");
    let orders = get(addr, &format!("{SIM_1}/orders"))["orders"].clone();
    let listed = orders
        .as_array()
        .unwrap()
        .iter()
        .filter(|o| o["command_id"] == ID_B)
        .count();
    assert_eq!(listed, 1, "{orders}");
    let positions = get(addr, &format!("{SIM_1}/positions"))["positions"].clone();
    assert_eq!(positions.as_array().unwrap().len(), 1, "{positions}");
    assert_eq!(positions[0]["quantity"], "1", "{positions}");
    assert_no_command_twice(&scratch.path("commands.ndjson"), &[ID_A, ID_B]);
    assert_eq!(second.stop(), Some(0), "{}", second.said());
}

#[test]
fn three_kills_in_a_row_keep_the_same_engine() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let scratch = Scratch::new();
    let mut serve = scratch.ready();
    let engine = scratch.engine();
    let run_id = serve.run_id();
    for _ in 0..3 {
        serve.kill();
        serve = scratch.ready();
        assert_eq!(scratch.engine(), engine);
        assert_eq!(serve.run_id(), run_id);
    }
    assert_eq!(serve.stop(), Some(0), "{}", serve.said());
}

#[test]
fn a_server_killed_while_its_engine_starts_leaves_no_engine() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let scratch = Scratch::new();
    let fifo = scratch.path("script.fifo");
    rustix::fs::mknodat(
        rustix::fs::CWD,
        &fifo,
        rustix::fs::FileType::Fifo,
        rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
        0,
    )
    .unwrap();
    let mut serve = scratch.serve(&[
        "--engine-arg".into(),
        "--script".into(),
        "--engine-arg".into(),
        format!("SYN={}", fifo.display()),
    ]);
    wait_until("the engine to be starting", || scratch.engines().len() == 1);
    std::thread::sleep(Duration::from_millis(300));
    serve.kill();
    wait_until("no engine to be left", || scratch.engines().is_empty());
    assert!(!scratch.socket().exists());
}

#[test]
fn a_server_killed_as_the_engine_socket_opens_leaves_one_that_the_next_finds() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let scratch = Scratch::new();
    let mut first = scratch.serve(&scratch.engine_args());
    let deadline = Instant::now() + STARTUP;
    while !scratch.socket().exists() {
        assert!(Instant::now() < deadline, "{}", first.said());
        std::thread::sleep(Duration::from_millis(1));
    }
    first.kill();
    let engine = scratch.engine();
    let mut second = scratch.ready();
    assert_eq!(scratch.engine(), engine);
    second.wait_said("taking back");
    assert_eq!(second.stop(), Some(0), "{}", second.said());
}

#[test]
fn another_engine_configuration_is_refused_and_another_user_list_is_taken_back() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let scratch = Scratch::new();
    let mut first = scratch.ready();
    let engine = scratch.engine();
    let run_id = first.run_id();
    first.kill();

    let refused = |state: &str, extra: &[String]| {
        let mut serve = Serve::spawn(scratch.command(state, extra));
        assert_eq!(serve.wait_exit(LIMIT), Some(2), "{}", serve.said());
        let said = serve.said();
        assert!(said.contains("configuration"), "{said}");
        assert!(said.contains("tickbrew engine-stop"), "{said}");
        assert!(!said.contains("version"), "{said}");
        assert!(!said.contains("4815162342"), "no value is told: {said}");
        assert_eq!(scratch.engine(), engine, "the engine is left alone");
    };
    let mut other_seed = scratch.engine_args();
    other_seed.extend(["--engine-arg", "--seed", "--engine-arg", "4815162342"].map(str::to_owned));
    refused("state", &other_seed);
    refused("other-state", &scratch.engine_args());

    // The same engine part with other users and owners.
    let written = std::fs::read_to_string(scratch.rt().join("engine-config.json")).unwrap();
    let mut config: Value = serde_json::from_str(&written).unwrap();
    config["users"] = json!([{"name":"carol","token":"tok-carol"}]);
    config["administrators"] = json!(["carol"]);
    for account in config["accounts"].as_array_mut().unwrap() {
        account["owner"] = json!("carol");
    }
    std::fs::write(scratch.path("users.json"), config.to_string()).unwrap();
    let mut args = scratch.engine_args();
    args.extend(["--config".to_owned(), scratch.text("users.json")]);
    let mut serve = scratch.serve(&args);
    serve.addr();
    assert_eq!(serve.run_id(), run_id);
    assert_eq!(scratch.engine(), engine);
    assert_eq!(serve.stop(), Some(0), "{}", serve.said());
    assert!(scratch.engines().is_empty());
}

#[test]
fn the_engine_config_that_serve_writes_is_not_read_for_the_comparison_however_it_is_named() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // Another spelling of the file `serve` writes, and a symbolic link to it: what is in it now is not what an
    // engine started now would read.
    for link in [false, true] {
        let scratch = Scratch::new();
        let named = if link {
            let link = scratch.path("link.json");
            std::os::unix::fs::symlink(scratch.rt().join("engine-config.json"), &link).unwrap();
            link.display().to_string()
        } else {
            format!("{}/../rt/engine-config.json", scratch.rt().display())
        };
        let mut args = scratch.engine_args();
        args.extend(["--engine-arg", "--config", "--engine-arg", &named].map(str::to_owned));
        let mut first = scratch.serve(&args);
        first.addr();
        let engine = scratch.engine();
        first.kill();

        std::fs::write(
            scratch.rt().join("engine-config.json"),
            "not a configuration",
        )
        .unwrap();
        let mut second = scratch.serve(&args);
        second.addr();
        second.wait_said("taking back");
        assert_eq!(scratch.engine(), engine);
        assert_eq!(second.stop(), Some(0), "{}", second.said());
    }
}

/// What listens on the engine socket of `scratch` in place of an engine: `answer` gets each connection.
fn fake(scratch: &Scratch, answer: impl Fn(&mut UnixStream) + Send + 'static) {
    std::fs::create_dir_all(scratch.rt()).unwrap();
    let listener = UnixListener::bind(scratch.socket()).unwrap();
    std::thread::spawn(move || {
        let mut kept = Vec::new();
        for mut stream in listener.incoming().map_while(Result::ok) {
            answer(&mut stream);
            kept.push(stream);
        }
    });
}

fn hello(version: &str, outlives: bool) -> String {
    let mut hello = json!({"v":1,"type":"hello","engine":"tickbrew-engine","version":version,"nautilus":"x",
        "run_id":ID_C,"accounts":[],"instruments":[],"started_at":1,"config_digest":"0123456789abcdef"});
    if outlives {
        hello["outlives"] = json!(true);
    }
    format!("{hello}\n")
}

/// Runs a server against what listens there; returns its status and what it said. No engine is started.
fn refusal(scratch: &Scratch, least: Duration) -> (Option<i32>, String) {
    let asked = Instant::now();
    let mut serve = scratch.serve(&[]);
    let code = serve.wait_exit(Duration::from_secs(40));
    assert!(
        asked.elapsed() >= least,
        "{:?}: {}",
        asked.elapsed(),
        serve.said()
    );
    assert!(scratch.engines().is_empty(), "no engine is started");
    assert!(
        !scratch.path("engine.log").exists(),
        "no log of a new engine"
    );
    assert!(
        !scratch.rt().join("engine-config.json").exists(),
        "nothing is written before serve knows that it goes on"
    );
    assert!(scratch.socket().exists(), "the socket is left alone");
    (code, serve.said())
}

#[test]
fn an_engine_of_another_version_is_refused_with_2() {
    let scratch = Scratch::new();
    fake(&scratch, |s| {
        let _ = s.write_all(hello("9.9.9-other", true).as_bytes());
    });
    let (code, said) = refusal(&scratch, Duration::ZERO);
    assert_eq!(code, Some(2), "{said}");
    assert!(said.contains("version"), "{said}");
    assert!(said.contains("tickbrew engine-stop"), "{said}");
    assert!(!said.contains("9.9.9"), "no value is told: {said}");
    assert!(!said.contains("0123456789abcdef"), "nor the digest: {said}");
}

#[test]
fn an_engine_that_would_end_with_its_server_is_refused_with_2() {
    let scratch = Scratch::new();
    fake(&scratch, |s| {
        let _ = s.write_all(hello(env!("CARGO_PKG_VERSION"), false).as_bytes());
    });
    let (code, said) = refusal(&scratch, Duration::ZERO);
    assert_eq!(code, Some(2), "{said}");
    assert!(said.contains("outlive"), "{said}");
    assert!(said.contains("tickbrew engine-stop"), "{said}");
}

#[test]
fn what_is_not_an_engine_is_refused_with_2() {
    let scratch = Scratch::new();
    fake(&scratch, |s| {
        let _ = s.write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n");
    });
    let (code, said) = refusal(&scratch, Duration::ZERO);
    assert_eq!(code, Some(2), "{said}");
    assert!(said.contains("not an engine"), "{said}");
}

#[test]
fn an_engine_busy_with_another_client_is_waited_for_and_then_1() {
    let scratch = Scratch::new();
    fake(&scratch, |s| {
        let _ = s.write_all(
            b"{\"v\":1,\"type\":\"error\",\"code\":\"busy\",\"message\":\"another client\"}\n",
        );
        let _ = s.shutdown(std::net::Shutdown::Both);
    });
    let (code, said) = refusal(&scratch, Duration::from_secs(15));
    assert_eq!(code, Some(1), "{said}");
    assert!(said.contains("client"), "{said}");
}

/// Fills the queue of a listener that takes nothing, so that the next connection is refused as full.
async fn fill(socket: &std::path::Path) -> Vec<tokio::net::UnixStream> {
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

/// Takes every connection and says it serves another client, while `goes_on` says so.
async fn say_busy(listener: &tokio::net::UnixListener, mut goes_on: impl FnMut() -> bool) {
    while goes_on() {
        let next = tokio::time::timeout(Duration::from_millis(20), listener.accept()).await;
        if let Ok(Ok((stream, _))) = next {
            let _ = stream.try_write(
                b"{\"v\":1,\"type\":\"error\",\"code\":\"busy\",\"message\":\"another client\"}\n",
            );
        }
    }
}

#[test]
fn a_full_queue_is_timed_afresh_once_the_engine_has_taken_a_connection() {
    let scratch = Scratch::new();
    std::fs::create_dir_all(scratch.rt()).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let socket = tokio::net::UnixSocket::new_stream().unwrap();
        socket.bind(scratch.socket()).unwrap();
        let listener = socket.listen(1).unwrap();

        // Full for 3 s, taking connections for 3 s, full again for 3 s: never full for the 5 s of a frozen one.
        let filled = fill(&scratch.socket()).await;
        let mut serve = scratch.serve(&[]);
        wait_until("the search", || {
            scratch.health().1["doing"] == "looking for an engine"
        });
        std::thread::sleep(Duration::from_secs(3));
        let until = Instant::now() + Duration::from_secs(3);
        say_busy(&listener, || Instant::now() < until).await;
        let filled_again = fill(&scratch.socket()).await;
        std::thread::sleep(Duration::from_secs(3));
        let limit = Instant::now() + Duration::from_secs(30);
        say_busy(&listener, || {
            serve.child.try_wait().unwrap().is_none() && Instant::now() < limit
        })
        .await;

        assert_eq!(serve.wait_exit(LIMIT), Some(1), "{}", serve.said());
        let said = serve.said();
        assert!(said.contains("it serves another client"), "{said}");
        assert!(!said.contains("did not answer"), "{said}");
        drop((filled, filled_again));
    });
}

#[test]
fn an_engine_that_does_not_answer_is_left_alone_with_1() {
    let scratch = Scratch::new();
    fake(&scratch, |_| {});
    let (code, said) = refusal(&scratch, Duration::from_secs(5));
    assert_eq!(code, Some(1), "{said}");
    assert!(said.contains("did not answer"), "{said}");
}

#[test]
fn a_stop_during_the_search_leaves_the_engine_and_says_so() {
    let scratch = Scratch::new();
    fake(&scratch, |_| {});
    let mut serve = scratch.serve(&[]);
    wait_until("the search", || {
        scratch.health().1["doing"] == "looking for an engine"
    });
    assert_eq!(serve.stop(), Some(0), "{}", serve.said());
    let said = serve.said();
    assert!(said.contains("an engine is still running"), "{said}");
    assert!(said.contains("tickbrew engine-stop"), "{said}");
    assert!(UnixStream::connect(scratch.socket()).is_ok(), "left there");
}

#[test]
fn a_taken_settings_file_with_no_listener_is_waited_for_and_then_1() {
    let scratch = Scratch::new();
    std::fs::create_dir_all(scratch.path("state")).unwrap();
    let lock = std::fs::File::create(scratch.path("state/account-settings.json.lock")).unwrap();
    rustix::fs::flock(&lock, rustix::fs::FlockOperation::LockExclusive).unwrap();
    let asked = Instant::now();
    let mut serve = scratch.serve(&[]);
    wait_until("the search", || {
        scratch.health().1["doing"] == "looking for an engine"
    });
    assert_eq!(serve.wait_exit(Duration::from_secs(40)), Some(1));
    assert!(asked.elapsed() >= Duration::from_secs(15));
    assert!(serve.said().contains("settings"), "{}", serve.said());
    assert!(scratch.engines().is_empty());
    assert!(!scratch.path("engine.log").exists());

    // A stop asked during the wait is attended.
    let mut serve = scratch.serve(&[]);
    wait_until("the search", || {
        scratch.health().1["doing"] == "looking for an engine"
    });
    let asked = Instant::now();
    assert_eq!(serve.stop(), Some(0), "{}", serve.said());
    assert!(asked.elapsed() < Duration::from_secs(10));
    assert!(!serve.said().contains("still running"), "{}", serve.said());
}

#[test]
fn an_engine_that_is_closing_is_waited_for_and_then_a_new_one_is_started() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let scratch = Scratch::new();
    std::fs::create_dir_all(scratch.rt()).unwrap();
    let listener = UnixListener::bind(scratch.socket()).unwrap();
    listener.set_nonblocking(true).unwrap();
    let socket = scratch.socket();
    // It ends three tries before their hello, and only then goes away. A try is two connections: the one that
    // asks, and the one that checks who listens.
    let closing = std::thread::spawn(move || {
        let until = Instant::now() + STARTUP;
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
        std::fs::remove_file(socket).unwrap();
        tries
    });
    let mut serve = scratch.ready();
    assert_eq!(closing.join().unwrap(), 3, "it was asked again");
    scratch.engine();
    assert_eq!(serve.stop(), Some(0), "{}", serve.said());
}

#[test]
fn sigterm_ends_both_with_an_engine_of_its_own_and_with_one_taken_back() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let scratch = Scratch::new();
    for taken_back in [false, true] {
        let mut serve = scratch.ready();
        if taken_back {
            serve.kill();
            serve = scratch.ready();
            serve.wait_said("taking back");
        }
        let engine = scratch.engine();
        assert_eq!(serve.stop(), Some(0), "{}", serve.said());
        assert!(!pid_alive(engine), "no process is left");
        assert!(!scratch.socket().exists(), "no socket file is left");
        assert!(scratch.settings_free());
        assert!(!serve.said().contains("killing"), "{}", serve.said());
    }
    // The next new engine keeps the log of the one before.
    let mut serve = scratch.ready();
    assert!(scratch.path("engine.log.1").exists());
    assert_eq!(serve.stop(), Some(0), "{}", serve.said());
}

/// A pipe with no room left: whoever writes to it waits until it is read.
fn full_pipe() -> (std::io::PipeReader, std::io::PipeWriter) {
    use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
    let (reader, mut writer) = std::io::pipe().unwrap();
    let flags = fcntl_getfl(&writer).unwrap();
    fcntl_setfl(&writer, flags | OFlags::NONBLOCK).unwrap();
    for size in [4096, 1] {
        while writer.write(&vec![b'.'; size]).is_ok() {}
    }
    fcntl_setfl(&writer, flags).unwrap();
    (reader, writer)
}

#[test]
fn a_stop_after_the_engine_is_taken_back_and_before_ready_ends_both() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let scratch = Scratch::new();
    let mut first = scratch.ready();
    let engine = scratch.engine();
    first.kill();

    // The first line of a server that takes an engine back says so: with a full pipe it waits right there.
    let (mut said, stderr) = full_pipe();
    let mut command = scratch.command("state", &scratch.engine_args());
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(stderr);
    let child = command.spawn().unwrap();
    drop(command);
    let wchan = format!("/proc/{}/wchan", child.id());
    wait_until("the server to be saying it", || {
        std::fs::read_to_string(&wchan).is_ok_and(|w| w.contains("pipe_write"))
    });
    send_signal(child.id(), "-TERM");
    let mut text = String::new();
    said.read_to_string(&mut text).unwrap();
    let out = child.wait_with_output().unwrap();

    assert_eq!(out.status.code(), Some(0), "{text}");
    assert!(text.contains("taking back"), "{text}");
    assert!(
        out.stdout.is_empty(),
        "it was never ready: {:?}",
        out.stdout
    );
    assert!(!pid_alive(engine), "{text}");
    assert!(!scratch.socket().exists(), "no socket file is left");
    assert!(scratch.settings_free());
}

#[test]
fn an_engine_that_does_not_stop_is_killed_after_the_limit_and_it_is_said() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let scratch = Scratch::new();
    for taken_back in [false, true] {
        let mut serve = scratch.ready();
        if taken_back {
            serve.kill();
            serve = scratch.ready();
            serve.wait_said("taking back");
        }
        let engine = scratch.engine();
        let frozen = Frozen::new(engine);
        let asked = Instant::now();
        send_signal(serve.child.id(), "-TERM");
        wait_until("stopping", || scratch.health().1["state"] == "stopping");
        std::thread::sleep(Duration::from_secs(2));
        let (code, line) = scratch.health();
        assert_eq!((code, &line["state"]), (Some(3), &json!("stopping")));
        assert!(line.get("engine_outlives").is_none(), "{line}");
        assert_eq!(serve.wait_exit(LIMIT), Some(0), "{}", serve.said());
        assert!(asked.elapsed() >= Duration::from_secs(15));
        assert!(!pid_alive(engine), "{}", serve.said());
        assert!(serve.said().contains("killing it"), "{}", serve.said());
        assert!(!scratch.socket().exists(), "no socket file is left");
        assert!(scratch.settings_free());
        drop(frozen);
    }
}

#[test]
fn a_port_in_use_stops_a_new_engine_and_leaves_one_taken_back() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let scratch = Scratch::new();
    let held = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut busy = scratch.engine_args();
    busy.extend([
        "--listen".to_owned(),
        held.local_addr().unwrap().to_string(),
    ]);

    let mut serve = scratch.serve(&busy);
    assert_eq!(serve.wait_exit(STARTUP), Some(1), "{}", serve.said());
    assert!(scratch.engines().is_empty(), "{}", serve.said());
    assert!(!scratch.socket().exists());

    let mut first = scratch.ready();
    let engine = scratch.engine();
    first.kill();
    let mut serve = scratch.serve(&busy);
    assert_eq!(serve.wait_exit(STARTUP), Some(1), "{}", serve.said());
    serve.wait_said("taking back");
    assert_eq!(scratch.engine(), engine, "{}", serve.said());

    let mut next = scratch.ready();
    assert_eq!(scratch.engine(), engine);
    assert_eq!(next.stop(), Some(0), "{}", next.said());
}

#[test]
fn an_engine_taken_back_that_ends_is_replaced_and_its_status_is_not_known() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let scratch = Scratch::new();
    let mut first = scratch.ready();
    first.kill();
    let mut serve = scratch.ready();
    serve.wait_said("taking back");
    let addr = serve.addr();
    let engine = scratch.engine();
    let mut link = Watch::open(addr, &format!("{SIM_1}/link"), ALICE);

    let killed = Instant::now();
    send_signal(engine, "-KILL");
    link.lost_and_back();
    assert!(killed.elapsed() >= Duration::from_millis(900), "after 1 s");
    assert_ne!(scratch.engine(), engine);
    let status = engine_status(addr);
    assert_eq!(status["state"], "running", "{status}");
    assert_eq!(status["exits"][0]["status"], "unknown", "{status}");
    serve.wait_said("engine exited (unknown)");
    submit(addr, ID_A, limit_order());
    wait_order(addr, ID_A, "accepted");

    // A foreign engine that takes the place of one taken back is told as today.
    serve.kill();
    let mut serve = scratch.ready();
    serve.wait_said("taking back");
    let addr = serve.addr();
    let engine = scratch.engine();
    std::fs::remove_file(scratch.socket()).unwrap();
    let _foreign = UnixListener::bind(scratch.socket()).unwrap();
    send_signal(engine, "-KILL");
    serve.wait_said("another engine is listening on");
    let status = engine_status(addr);
    assert_eq!(status["state"], "stopped", "{status}");
    assert_eq!(serve.stop(), Some(0), "{}", serve.said());
    assert!(scratch.socket().exists(), "its socket is left alone");
    assert!(scratch.engines().is_empty());
}

#[test]
fn a_server_that_starts_no_engine_neither_says_engine_outlives_nor_stops_one() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let scratch = Scratch::new();
    let engine = common::Engine::start(&"100.00\n".repeat(2000));
    let mut serve = Serve::spawn({
        let mut command = Command::new(BIN);
        command
            .args(["serve", "--listen", "127.0.0.1:0", "--no-spawn-engine"])
            .arg("--runtime-dir")
            .arg(scratch.rt())
            .arg("--engine-socket")
            .arg(engine.socket());
        command
    });
    serve.addr();
    let (code, line) = scratch.health();
    assert_eq!(code, Some(0), "{line}");
    assert!(line.get("engine_outlives").is_none(), "{line}");
    assert_eq!(serve.stop(), Some(0), "{}", serve.said());
    assert!(UnixStream::connect(engine.socket()).is_ok(), "left running");
}
