//! A fake Gateway on 127.0.0.1:0 that records every `POST`, for the tests of the panic close. Nothing here leaves the
//! loopback.

// Each test binary uses its part.
#![allow(dead_code)]

use std::{
    collections::VecDeque,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use serde_json::{Value, json};

pub const A: &str = "adapter:/sim/TickBrew/sim/SIM-001";
pub const B: &str = "adapter:/sim/TickBrew/sim/SIM-002";
pub const BOUND: Duration = Duration::from_secs(10);

/// What the Gateway does with one `POST`. `$ID` and `$ACCOUNT` in a body are the request's.
pub enum Answer {
    Reply(u16, String),
    /// Answers once the test sends.
    Held(mpsc::Receiver<()>, String),
    /// Ends the connection without an answer.
    Drop,
}

#[derive(Default)]
struct Script {
    stopped: AtomicBool,
    settings: Mutex<Option<String>>,
    /// The next read of the settings answers once the test sends.
    held_settings: Mutex<Option<mpsc::Receiver<()>>>,
    /// Sessions that finished their discovery of the accounts.
    sessions: AtomicUsize,
    answers: Mutex<VecDeque<Answer>>,
    posts: Mutex<Vec<(String, Value)>>,
}

pub struct Gateway {
    address: SocketAddr,
    pub url: String,
    script: Arc<Script>,
}

impl Gateway {
    pub fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let url = format!("http://{address}");
        let script = Arc::new(Script::default());
        let shared = Arc::clone(&script);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                if shared.stopped.load(Ordering::SeqCst) {
                    break;
                }
                let script = Arc::clone(&shared);
                std::thread::spawn(move || serve(stream.unwrap(), &script));
            }
        });
        Self {
            address,
            url,
            script,
        }
    }

    /// Stops listening: the next connection is refused.
    pub fn stop(&self) {
        self.script.stopped.store(true, Ordering::SeqCst);
        let deadline = Instant::now() + BOUND;
        while TcpStream::connect(self.address).is_ok() {
            assert!(
                Instant::now() < deadline,
                "the fake Gateway keeps listening"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    pub fn settings(&self, confirm: &str, authority: &str) {
        *self.script.settings.lock().unwrap() = Some(
            json!({"settings": {"warnings_confirm": {"value": confirm},
                                "authority": {"value": authority}}})
            .to_string(),
        );
    }

    pub fn hold_settings(&self) -> mpsc::Sender<()> {
        let (release, held) = mpsc::channel();
        *self.script.held_settings.lock().unwrap() = Some(held);
        release
    }

    pub fn sessions(&self) -> usize {
        self.script.sessions.load(Ordering::SeqCst)
    }

    pub fn answer(&self, answer: Answer) {
        self.script.answers.lock().unwrap().push_back(answer);
    }

    /// An answer that waits for the returned sender.
    pub fn hold(&self, body: String) -> mpsc::Sender<()> {
        let (release, held) = mpsc::channel();
        self.answer(Answer::Held(held, body));
        release
    }

    pub fn posts(&self) -> Vec<(String, Value)> {
        self.script.posts.lock().unwrap().clone()
    }
}

fn serve(stream: TcpStream, script: &Script) {
    let mut reader = BufReader::new(stream);
    let mut first = String::new();
    if reader.read_line(&mut first).unwrap_or(0) == 0 {
        return;
    }
    let mut length = 0;
    let mut upgrade = false;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
            break;
        }
        let lower = line.to_ascii_lowercase();
        if let Some(value) = lower.strip_prefix("content-length:") {
            length = value.trim().parse().unwrap();
        }
        upgrade |= lower.starts_with("upgrade:");
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).unwrap();
    let mut words = first.split(' ');
    let method = words.next().unwrap();
    let path = words.next().unwrap().strip_prefix("/v1/ns/").unwrap();
    let not_found = json!({"error": {"code": "not_found", "message": "no such path"}}).to_string();

    let (status, reply) = if method == "POST" {
        let request: Value = serde_json::from_slice(&body).unwrap();
        let id = request["command_id"].as_str().unwrap().to_owned();
        let account = path.replacen("adapter/", "adapter:/", 1);
        script
            .posts
            .lock()
            .unwrap()
            .push((account.clone(), request));
        let fill = |body: String| body.replace("$ID", &id).replace("$ACCOUNT", &account);
        match script.answers.lock().unwrap().pop_front() {
            Some(Answer::Reply(status, body)) => (status, fill(body)),
            Some(Answer::Held(held, body)) => {
                if held.recv_timeout(BOUND * 3).is_err() {
                    return;
                }
                (200, fill(body))
            }
            Some(Answer::Drop) => return,
            None => (200, fill(report(json!({})))),
        }
    } else if upgrade {
        (404, not_found)
    } else if path == "users/me" {
        (200, json!({"user": "alice"}).to_string())
    } else if path.starts_with("search?") {
        let account = |path: &str, title: &str| {
            json!({"path": path, "kind": "account", "title": title, "adapter": "sim",
                   "broker": "TickBrew", "environment": "sim"})
        };
        (
            200,
            json!({"results": [account(A, "SIM-001"), account(B, "SIM-002")]}).to_string(),
        )
    } else if path.ends_with("/settings") {
        let held = script.held_settings.lock().unwrap().take();
        if let Some(held) = held
            && held.recv_timeout(BOUND).is_err()
        {
            return;
        }
        match script.settings.lock().unwrap().clone() {
            Some(settings) => (200, settings),
            None => (404, not_found),
        }
    } else {
        // The record of the last account is the last read of a session's discovery.
        if path == "adapter/sim/TickBrew/sim/SIM-002" {
            script.sessions.fetch_add(1, Ordering::SeqCst);
        }
        (404, not_found)
    };
    let _ = write!(
        reader.get_mut(),
        "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
        reply.len()
    );
}

pub fn report(extra: Value) -> String {
    let mut body =
        json!({"command_id": "$ID", "accounts": ["$ACCOUNT"], "complete": true, "results": []});
    body.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    body.to_string()
}

pub fn row(target: &str, target_id: &str, outcome: &str) -> Value {
    json!({"account": "$ACCOUNT", "target": target, "target_id": target_id, "symbol": "SYN",
           "outcome": outcome})
}
