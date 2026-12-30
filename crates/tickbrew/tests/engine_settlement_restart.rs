//! Real-program test of reading a previous server's filled order after SIGKILL
//! (`docs/engine-outlives-gateway.md` § An order of the previous server, S8 / V3b).

#![cfg(target_os = "linux")]

mod common;

use std::{
    io::{BufRead, BufReader},
    net::SocketAddr,
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex, mpsc},
    time::{Duration, Instant},
};

use common::{
    ALICE, ID_A, ID_B, LIMIT, SERIAL, SIM_1, assert_no_command_twice, engines_of, http,
    kill_engines, pid_alive, send_signal, wait_until,
};
use serde_json::{Value, json};

const BIN: &str = env!("CARGO_BIN_EXE_tickbrew");
const STARTUP: Duration = Duration::from_secs(90);

/// Declaring `Scratch` before any `Serve` ensures servers stop first and no engine outlives the test.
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

    fn engine(&self) -> u32 {
        let engines: Vec<u32> = engines_of(self.0.path())
            .into_iter()
            .filter(|&p| pid_alive(p))
            .collect();
        assert_eq!(engines.len(), 1, "exactly one engine: {engines:?}");
        engines[0]
    }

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

    fn serve(&self) -> Serve {
        let mut command = Command::new(BIN);
        command
            .arg("serve")
            .arg("--runtime-dir")
            .arg(self.rt())
            .arg("--state-dir")
            .arg(self.path("state"))
            .arg("--engine-log")
            .arg(self.path("engine.log"))
            .args(["--listen", "127.0.0.1:0"])
            .args(self.engine_args());
        Serve::spawn(command)
    }
}

struct Serve {
    child: Child,
    lines: Arc<Mutex<Vec<String>>>,
    listening: mpsc::Receiver<SocketAddr>,
    addr: Option<SocketAddr>,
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
        std::thread::spawn(move || {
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
        }
    }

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

    fn kill(&mut self) {
        send_signal(self.child.id(), "-KILL");
        self.child.wait().unwrap();
    }

    fn stop(&mut self) -> Option<i32> {
        send_signal(self.child.id(), "-TERM");
        let deadline = Instant::now() + LIMIT;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status.code();
            }
            assert!(
                Instant::now() < deadline,
                "serve did not stop; stderr:\n{}",
                self.said()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

fn submit_market(addr: SocketAddr, id: &str) {
    let body = json!({
        "op": "submit",
        "command_id": id,
        "instrument": "cfd/SYN",
        "side": "buy",
        "order_type": "market",
        "quantity": "1",
    })
    .to_string();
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

#[test]
fn filled_order_from_killed_server_is_read_by_command_id_and_listed_once() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let scratch = Scratch::new();
    let mut first = scratch.serve();
    let addr1 = first.addr();

    submit_market(addr1, ID_A);
    wait_until("order filled on first server", || {
        http(
            addr1,
            "GET",
            &format!("{SIM_1}/orders/{ID_A}"),
            Some(ALICE),
            None,
        )
        .1["order"]["state"]
            == "filled"
    });
    let engine = scratch.engine();

    // Kill the first server with SIGKILL: the engine keeps running.
    first.kill();
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        pid_alive(engine),
        "the engine must outlive SIGKILL of serve"
    );

    // Start a second server: it takes back the same engine. Replay brings only open orders.
    let mut second = scratch.serve();
    let addr2 = second.addr();
    assert_eq!(scratch.engine(), engine);

    // Before reading ID_A, the list does not have the finished order.
    let (status, before_list) = http(addr2, "GET", &format!("{SIM_1}/orders"), Some(ALICE), None);
    assert_eq!(status, 200, "{before_list}");
    assert!(
        before_list["orders"]
            .as_array()
            .unwrap()
            .iter()
            .all(|o| o["command_id"] != ID_A),
        "finished order should not be in startup replay: {before_list}"
    );

    // Reading ID_A asks the engine and returns the fill.
    let (status, filled) = http(
        addr2,
        "GET",
        &format!("{SIM_1}/orders/{ID_A}"),
        Some(ALICE),
        None,
    );
    assert_eq!(status, 200, "{filled}");
    assert_eq!(filled["order"]["command_id"], ID_A);
    assert_eq!(filled["order"]["state"], "filled");
    assert_eq!(filled["order"]["filled_quantity"], "1");

    // It now appears once in <account>/orders.
    let (status, after_list) = http(addr2, "GET", &format!("{SIM_1}/orders"), Some(ALICE), None);
    assert_eq!(status, 200, "{after_list}");
    let count = after_list["orders"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|o| o["command_id"] == ID_A)
        .count();
    assert_eq!(count, 1, "{after_list}");

    // Reading an unknown UUID returns 404 not_received with started_at from the engine.
    let (status, missing) = http(
        addr2,
        "GET",
        &format!("{SIM_1}/orders/{ID_B}"),
        Some(ALICE),
        None,
    );
    assert_eq!(status, 404, "{missing}");
    assert_eq!(missing["error"]["code"], "not_received");
    assert!(
        missing["error"]["started_at"].as_u64().is_some(),
        "real engine must report started_at: {missing}"
    );

    assert_no_command_twice(&scratch.path("commands.ndjson"), &[ID_A]);
    assert_eq!(second.stop(), Some(0));
    wait_until("engine exits on server stop", || !pid_alive(engine));
}
