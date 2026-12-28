//! `engine:/` store, feed and `start_engine` operation, through the public interface and a fake
//! Gateway on 127.0.0.1:0.

mod fake;

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use serde_json::{Value, json};
use tickbrew_client_core::{
    ApiError, Client, ClientError, EngineExit, EngineFeed, EngineState, EngineStatus, EngineStore,
    StartEngineOutcome, StreamStatus, Waits, WatchEvent,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Notify,
};

fn engine_snapshot(
    state: &str,
    cause: Option<&str>,
    exits: Value,
    next_start_at: Option<u64>,
    can_start: bool,
) -> Value {
    let mut obj = json!({
        "path": "engine:/",
        "state": state,
        "exits": exits,
        "next_start_at": next_start_at,
        "can_start": can_start,
    });
    if let Some(cause) = cause {
        obj["cause"] = json!(cause);
    }
    obj
}

#[test]
fn engine_store_tracks_typed_state_unknown_state_and_404_not_known() {
    let mut store = EngineStore::new();
    let initial = store.view();
    assert_eq!(initial.path, "engine:/");
    assert_eq!(initial.status, StreamStatus::Loading);
    assert!(initial.engine.is_none());
    assert!(initial.current().is_none());

    // Running snapshot.
    assert!(store.apply(WatchEvent::Message(engine_snapshot(
        "running",
        None,
        json!([]),
        None,
        false,
    ))));
    let v = store.view();
    assert_eq!(v.status, StreamStatus::Current);
    let eng = v.current().expect("current engine status");
    assert_eq!(eng.state, EngineState::Running);
    assert!(eng.state.is_running());
    assert_eq!(eng.cause, None);
    assert!(eng.exits.is_empty());
    assert_eq!(eng.next_start_at, None);
    assert!(!eng.can_start);

    // Starting with next_start_at and exits.
    assert!(store.apply(WatchEvent::Message(engine_snapshot(
        "starting",
        None,
        json!([{"at": 1000, "status": "signal 9"}]),
        Some(6000),
        true,
    ))));
    let v = store.view();
    let eng = v.current().unwrap();
    assert_eq!(eng.state, EngineState::Starting);
    assert!(!eng.state.is_running());
    assert_eq!(
        eng.exits,
        vec![EngineExit {
            at: 1000,
            status: "signal 9".to_owned(),
        }]
    );
    assert_eq!(eng.next_start_at, Some(6000));
    assert!(eng.can_start);

    // Stopped with cause.
    assert!(store.apply(WatchEvent::Message(engine_snapshot(
        "stopped",
        Some("engine exited 4 times within 10 minutes"),
        json!([
            {"at": 1000, "status": "exit 1"},
            {"at": 2000, "status": "signal 9"},
        ]),
        None,
        true,
    ))));
    let v = store.view();
    let eng = v.current().unwrap();
    assert_eq!(eng.state, EngineState::Stopped);
    assert_eq!(
        eng.cause.as_deref(),
        Some("engine exited 4 times within 10 minutes")
    );
    assert_eq!(eng.exits.len(), 2);
    assert!(eng.can_start);

    // External.
    assert!(store.apply(WatchEvent::Message(engine_snapshot(
        "external",
        None,
        json!([]),
        None,
        false,
    ))));
    assert_eq!(store.view().current().unwrap().state, EngineState::External);

    // Unknown state string is kept verbatim and NEVER taken for Running.
    assert!(store.apply(WatchEvent::Message(engine_snapshot(
        "draining",
        Some("rolling restart"),
        json!([]),
        None,
        false,
    ))));
    let eng = store.view().current().unwrap().clone();
    assert_eq!(eng.state, EngineState::Other("draining".to_owned()));
    assert_eq!(eng.state.as_str(), "draining");
    assert!(!eng.state.is_running());

    // Gateway without `engine:/` (`404`): means "not known" and clears any cached state.
    assert!(store.apply(WatchEvent::NotAvailable {
        cause: ClientError::NotFound(ApiError {
            code: "not_found".to_owned(),
            message: "unknown scheme".to_owned(),
        }),
        wait: Duration::from_secs(10),
    }));
    let v = store.view();
    assert!(v.engine.is_none());
    assert!(v.current().is_none());
    assert!(matches!(
        v.status,
        StreamStatus::NotAvailable {
            cause: ClientError::NotFound(_)
        }
    ));

    // Malformed message -> Failed, current() is None.
    assert!(store.apply(WatchEvent::Message(json!({"path": "engine:/"}))));
    let v = store.view();
    assert!(matches!(v.status, StreamStatus::Failed { .. }));
    assert!(v.current().is_none());
}

#[tokio::test]
async fn engine_feed_watches_engine_resource_and_treats_404_as_not_known() {
    let gate = Arc::new(Notify::new());
    let mut server = fake::serve(vec![fake::ws(vec![
        fake::text(engine_snapshot("running", None, json!([]), None, true)),
        fake::Step::Gate(Arc::clone(&gate)),
        fake::text(engine_snapshot(
            "stopped",
            Some("engine exited with status 2"),
            json!([{"at": 42, "status": "exit 2"}]),
            None,
            true,
        )),
    ])])
    .await;

    let client = Arc::new(Client::new(&server.url, "dev-alice").unwrap());
    let changes = Arc::new(AtomicUsize::new(0));
    let notify = Arc::new(Notify::new());
    let c = Arc::clone(&changes);
    let n = Arc::clone(&notify);
    let waits = Waits {
        first: Duration::from_millis(5),
        longest: Duration::from_millis(20),
    };
    let feed = EngineFeed::start(client, waits, move || {
        c.fetch_add(1, Ordering::SeqCst);
        n.notify_waiters();
    });

    assert_eq!(server.request().await, "/v1/ns/engine");
    fake::within(async {
        loop {
            if feed
                .view()
                .current()
                .is_some_and(|e| e.state == EngineState::Running)
            {
                break;
            }
            notify.notified().await;
        }
    })
    .await;
    assert!(changes.load(Ordering::SeqCst) >= 1);

    gate.notify_one();
    fake::within(async {
        loop {
            if feed
                .view()
                .current()
                .is_some_and(|e| e.state == EngineState::Stopped)
            {
                break;
            }
            notify.notified().await;
        }
    })
    .await;
    let stopped = feed.view();
    let eng = stopped.current().unwrap();
    assert_eq!(eng.cause.as_deref(), Some("engine exited with status 2"));
    assert!(eng.can_start);
    drop(feed);

    // Gateway without `engine:/` (404) -> not known.
    let mut old_gw = fake::serve(vec![fake::Conn::Reply(
        404,
        json!({"error": {"code": "not_found", "message": "unknown path"}}).to_string(),
    )])
    .await;
    let client = Arc::new(Client::new(&old_gw.url, "dev-alice").unwrap());
    let notify = Arc::new(Notify::new());
    let n = Arc::clone(&notify);
    let feed = EngineFeed::start(client, waits, move || {
        n.notify_waiters();
    });
    assert_eq!(old_gw.request().await, "/v1/ns/engine");
    fake::within(async {
        loop {
            if matches!(feed.view().status, StreamStatus::NotAvailable { .. }) {
                break;
            }
            notify.notified().await;
        }
    })
    .await;
    assert!(feed.view().engine.is_none());
    assert!(feed.view().current().is_none());
}

#[derive(Clone)]
enum PostAct {
    Reply(u16, String),
    ReadThenClose,
    Partial,
    Never,
}

#[derive(Debug)]
struct SeenPost {
    line: String,
    head: String,
    body: String,
}

#[derive(Clone, Default)]
struct PostRecorder {
    connections: Arc<Mutex<usize>>,
    requests: Arc<Mutex<Vec<SeenPost>>>,
}

impl PostRecorder {
    fn connections(&self) -> usize {
        *self.connections.lock().unwrap()
    }
}

async fn serve_post(act: PostAct) -> (String, PostRecorder) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let rec = PostRecorder::default();
    let shared = rec.clone();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            *shared.connections.lock().unwrap() += 1;
            tokio::spawn(handle_post(stream, act.clone(), shared.clone()));
        }
    });
    (url, rec)
}

async fn read_http(stream: &mut TcpStream) -> Option<SeenPost> {
    let mut raw = Vec::new();
    let mut buf = [0u8; 1024];
    loop {
        if let Some(end) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&raw[..end]).into_owned();
            let length: usize = head
                .lines()
                .filter_map(|l| l.split_once(':'))
                .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                .map_or(0, |(_, v)| v.trim().parse().unwrap());
            let body = &raw[end + 4..];
            if body.len() >= length {
                return Some(SeenPost {
                    line: head.lines().next().unwrap_or_default().to_owned(),
                    body: String::from_utf8_lossy(body).into_owned(),
                    head,
                });
            }
        }
        let n = stream.read(&mut buf).await.ok()?;
        if n == 0 {
            return None;
        }
        raw.extend_from_slice(&buf[..n]);
    }
}

async fn handle_post(mut stream: TcpStream, act: PostAct, rec: PostRecorder) {
    let Some(req) = read_http(&mut stream).await else {
        return;
    };
    rec.requests.lock().unwrap().push(req);
    match act {
        PostAct::Reply(status, body) => {
            let reply = format!(
                "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(reply.as_bytes()).await;
            let _ = stream.shutdown().await;
        }
        PostAct::Partial => {
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 200\r\n\r\n{\"path\":")
                .await;
            let _ = stream.shutdown().await;
        }
        PostAct::Never => {
            let mut buf = [0u8; 64];
            while matches!(stream.read(&mut buf).await, Ok(n) if n > 0) {}
        }
        PostAct::ReadThenClose => {}
    }
}

#[tokio::test]
async fn start_engine_started_refused_unknown_and_never_retried() {
    // 1. Started (200)
    let ok_body = engine_snapshot("starting", None, json!([]), None, true);
    let (url, rec) = serve_post(PostAct::Reply(200, ok_body.to_string())).await;
    let client = Client::new(&url, "dev-alice").unwrap();
    let outcome = fake::within(client.start_engine()).await;
    assert_eq!(rec.connections(), 1);
    {
        let reqs = rec.requests.lock().unwrap();
        assert_eq!(reqs.len(), 1);
        assert_eq!(reqs[0].line, "POST /v1/ns/engine HTTP/1.1");
        assert!(
            reqs[0]
                .head
                .to_ascii_lowercase()
                .contains("authorization: bearer dev-alice")
        );
        assert_eq!(
            serde_json::from_str::<Value>(&reqs[0].body).unwrap(),
            json!({"op": "start"})
        );
    }
    assert_eq!(
        outcome,
        StartEngineOutcome::Started(EngineStatus {
            path: "engine:/".to_owned(),
            state: EngineState::Starting,
            cause: None,
            exits: Vec::new(),
            next_start_at: None,
            can_start: true,
        })
    );

    // 2. Refused (403 forbidden, 409 conflict, 503 engine_unavailable) — never retried.
    for (status, code, msg) in [
        (403, "forbidden", "administrator required"),
        (409, "conflict", "another engine listens on the socket"),
        (503, "engine_unavailable", "engine not available"),
    ] {
        let body = json!({"error": {"code": code, "message": msg}}).to_string();
        let (url, rec) = serve_post(PostAct::Reply(status, body)).await;
        let client = Client::new(&url, "dev-alice").unwrap();
        let outcome = fake::within(client.start_engine()).await;
        assert_eq!(rec.connections(), 1, "must not retry {status}");
        assert_eq!(
            outcome,
            StartEngineOutcome::Refused {
                code: code.to_owned(),
                message: msg.to_owned(),
            }
        );
    }

    // 3. Unknown when the connection drops after reading, partial reply, or invalid 200 payload.
    for act in [
        PostAct::ReadThenClose,
        PostAct::Partial,
        PostAct::Reply(
            200,
            json!({"path": "wrong:/", "state": "starting"}).to_string(),
        ),
        PostAct::Reply(502, "bad gateway".to_owned()),
    ] {
        let (url, rec) = serve_post(act).await;
        let client = Client::new(&url, "dev-alice").unwrap();
        let outcome = fake::within(client.start_engine()).await;
        assert_eq!(rec.connections(), 1, "unknown outcome must not retry");
        assert!(
            matches!(outcome, StartEngineOutcome::Unknown { ref cause } if !cause.is_empty()),
            "expected Unknown, got {outcome:?}"
        );
    }

    // 4. Unreachable server -> Unknown, never retried.
    let (_guard, refusing_url) = fake::refusing();
    let client = Client::new(&refusing_url, "dev-alice").unwrap();
    let outcome = fake::within(client.start_engine()).await;
    assert!(
        matches!(outcome, StartEngineOutcome::Unknown { ref cause } if !cause.is_empty()),
        "expected Unknown for refusing server, got {outcome:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn start_engine_timeout_is_unknown_and_never_retried_without_real_clock_wait() {
    let (url, rec) = serve_post(PostAct::Never).await;
    let client = Client::new(&url, "dev-alice").unwrap();
    let outcome = client
        .start_engine_with_limit(Duration::from_secs(10))
        .await;
    assert_eq!(rec.connections(), 1);
    assert!(
        matches!(outcome, StartEngineOutcome::Unknown { ref cause } if !cause.is_empty()),
        "expected Unknown on timeout, got {outcome:?}"
    );
}
