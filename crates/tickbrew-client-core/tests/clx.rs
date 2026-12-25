//! The panic close against a fake server on 127.0.0.1:0 that counts every connection and request it sees. Nothing
//! here leaves the loopback.

mod fake;

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use serde_json::{Value, json};
use tickbrew_client_core::{
    Authority, Client, ClientError, CloseVerdict, ClxSettings, PanicClose, PanicCloseOutcome,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpSocket, TcpStream},
};

const ACCOUNT: &str = "adapter:/sim/TickBrew/sim/SIM-001";

/// What the server does with every connection it accepts. `$ID` in a body is the request's `command_id`.
#[derive(Clone)]
enum Act {
    Reply(u16, String),
    /// Closes before reading a byte.
    CloseAtOnce,
    ReadThenClose,
    /// Half of an announced reply, then the end of the connection.
    Partial,
    Never,
}

#[derive(Debug)]
struct Request {
    line: String,
    head: String,
    body: String,
}

#[derive(Clone, Default)]
struct Seen {
    connections: Arc<Mutex<usize>>,
    requests: Arc<Mutex<Vec<Request>>>,
}

impl Seen {
    fn connections(&self) -> usize {
        *self.connections.lock().unwrap()
    }

    fn requests(&self) -> usize {
        self.requests.lock().unwrap().len()
    }
}

async fn serve(act: Act) -> (String, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Seen::default();
    let shared = seen.clone();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            *shared.connections.lock().unwrap() += 1;
            tokio::spawn(answer(stream, act.clone(), shared.clone()));
        }
    });
    (url, seen)
}

async fn read_request(stream: &mut TcpStream) -> Option<Request> {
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
                return Some(Request {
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

async fn answer(mut stream: TcpStream, act: Act, seen: Seen) {
    if matches!(act, Act::CloseAtOnce) {
        return;
    }
    let Some(request) = read_request(&mut stream).await else {
        return;
    };
    let id = serde_json::from_str::<Value>(&request.body)
        .ok()
        .and_then(|v| v["command_id"].as_str().map(str::to_owned))
        .unwrap_or_default();
    seen.requests.lock().unwrap().push(request);
    match act {
        Act::Reply(status, body) => {
            let body = body.replace("$ID", &id);
            let reply = format!(
                "HTTP/1.1 {status} X\r\nLocation: /v1/ns/elsewhere\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(reply.as_bytes()).await;
            let _ = stream.shutdown().await;
        }
        Act::Partial => {
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 400\r\n\r\n{\"command_id\":")
                .await;
            let _ = stream.shutdown().await;
        }
        Act::Never => {
            let mut buf = [0u8; 64];
            while matches!(stream.read(&mut buf).await, Ok(n) if n > 0) {}
        }
        Act::CloseAtOnce | Act::ReadThenClose => {}
    }
}

fn report(extra: Value) -> Value {
    let mut body =
        json!({"command_id": "$ID", "accounts": [ACCOUNT], "complete": true, "results": []});
    body.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    body
}

fn result(target: &str, target_id: &str, outcome: &str) -> Value {
    json!({"account": ACCOUNT, "target": target, "target_id": target_id, "symbol": "SYN",
           "child_command_id": "c.1", "outcome": outcome})
}

/// Sends one panic close to a server that does `act`, and checks that nothing was sent twice.
async fn clx(act: Act, limit: Duration) -> (PanicCloseOutcome, Seen, String) {
    let (url, seen) = serve(act).await;
    let client = Client::new(&url, "dev-alice").unwrap();
    let request = PanicClose::new(ACCOUNT).unwrap().with_limit(limit);
    let id = request.command_id().to_owned();
    let outcome = fake::within(client.panic_close(request)).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(seen.connections() <= 1, "nothing is resent: {outcome:?}");
    (outcome, seen, id)
}

async fn reply(status: u16, body: Value) -> (PanicCloseOutcome, Seen, String) {
    clx(Act::Reply(status, body.to_string()), Duration::from_secs(5)).await
}

fn assert_unknown(outcome: &PanicCloseOutcome, id: &str) {
    match outcome {
        PanicCloseOutcome::Unknown { command_id, cause } => {
            assert_eq!(command_id, id);
            assert!(!cause.is_empty());
            assert!(!cause.contains("dev-alice"), "{cause}");
        }
        other => panic!("expected unknown, got {other:?}"),
    }
}

#[test]
fn the_command_id_is_a_new_uuid_known_before_sending() {
    let one = PanicClose::new(ACCOUNT).unwrap();
    let two = PanicClose::new(ACCOUNT).unwrap();
    assert_ne!(one.command_id(), two.command_id());
    let id = uuid::Uuid::parse_str(one.command_id()).expect("a UUID");
    assert_eq!(id.get_version_num(), 4);
    assert_eq!(one.account(), ACCOUNT);
}

#[test]
fn only_an_account_path_is_accepted() {
    for bad in [
        "adapter:/",
        "adapter",
        "adapter:/sim",
        "adapter:/sim/TickBrew",
        "adapter:/sim/TickBrew/sim",
        "adapter:/sim/TickBrew/sim/SIM-001/orders",
        "adapter:/sim/TickBrew/sim/SIM-001/positions/P-1",
        "adapter:/sim/TickBrew/sim/",
        "adapter:/sim/TickBrew/sim/SIM-001/",
        "adapter:/sim/TickBrew/sim/..",
        "adapter:/sim/TickBrew/sim/SIM-001?x=1",
        "adapter:/sim/TickBrew/sim/SIM 001",
        "users:/me",
        "",
    ] {
        assert!(
            matches!(PanicClose::new(bad), Err(ClientError::InvalidPath(_))),
            "{bad:?}"
        );
    }
    assert!(PanicClose::new("adapter:/cTrader/Fusion%20Markets/demo/49906084").is_ok());
}

#[tokio::test]
async fn one_post_with_the_exact_body_reaches_the_account_and_the_report_is_unchanged() {
    let body = report(json!({
        "complete": false,
        "reason": "accounts not checked: SIM-001",
        "results": [
            {"account": ACCOUNT, "target": "order", "target_id": "O-1", "symbol": "SYN",
             "child_command_id": "c.1", "order_command_id": "o", "outcome": "canceled"},
            {"account": ACCOUNT, "target": "position", "target_id": "P-1", "symbol": "SYN",
             "child_command_id": "c.2", "outcome": "unknown", "reason": "no terminal answer by the deadline"}],
        "incomplete_accounts": [{"account": ACCOUNT, "reason": "catching_up"}]
    }));
    let (outcome, seen, id) = reply(200, body).await;

    assert_eq!(seen.requests(), 1);
    assert_eq!(seen.connections(), 1);
    let requests = seen.requests.lock().unwrap();
    let request = &requests[0];
    assert_eq!(
        request.line,
        "POST /v1/ns/adapter/sim/TickBrew/sim/SIM-001 HTTP/1.1"
    );
    let head = request.head.to_ascii_lowercase();
    assert!(head.contains("authorization: bearer dev-alice"), "{head}");
    assert!(head.contains("content-type: application/json"), "{head}");
    assert_eq!(
        serde_json::from_str::<Value>(&request.body).unwrap(),
        json!({"op": "panic_close", "command_id": id})
    );

    let PanicCloseOutcome::Answered(report) = outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(report.command_id, id);
    assert_eq!(report.accounts, [ACCOUNT]);
    assert!(!report.complete);
    assert_eq!(
        report.reason.as_deref(),
        Some("accounts not checked: SIM-001")
    );
    assert_eq!(report.results.len(), 2);
    let order = &report.results[0];
    assert_eq!(
        (
            &*order.target,
            &*order.target_id,
            &*order.symbol,
            &*order.outcome
        ),
        ("order", "O-1", "SYN", "canceled")
    );
    assert_eq!(order.account, ACCOUNT);
    assert_eq!(order.child_command_id, "c.1");
    assert_eq!(order.order_command_id.as_deref(), Some("o"));
    assert_eq!(report.results[1].child_command_id, "c.2");
    assert_eq!(report.results[1].order_command_id, None);
    assert_eq!(order.reason, None);
    assert_eq!(
        report.results[1].reason.as_deref(),
        Some("no terminal answer by the deadline")
    );
    assert_eq!(report.incomplete_accounts.len(), 1);
    assert_eq!(report.incomplete_accounts[0].account, ACCOUNT);
    assert_eq!(report.incomplete_accounts[0].reason, "catching_up");
}

#[tokio::test]
async fn a_server_that_cannot_be_reached_is_not_sent() {
    let (_socket, url) = fake::refusing();
    let client = Client::new(&url, "dev-alice").unwrap();
    let outcome = fake::within(client.panic_close(PanicClose::new(ACCOUNT).unwrap())).await;
    let PanicCloseOutcome::NotSent { cause } = outcome else {
        panic!("{outcome:?}");
    };
    assert!(cause.contains("cannot connect"), "{cause}");
    assert!(!cause.contains("dev-alice"), "{cause}");
}

/// A listener that never accepts, with its backlog full: the next connection does not finish (Linux drops its SYN).
async fn unconnectable() -> (TcpListener, Vec<TcpStream>, String) {
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let listener = socket.listen(0).unwrap();
    let address = listener.local_addr().unwrap();
    let mut held = Vec::new();
    while let Ok(stream) =
        tokio::time::timeout(Duration::from_millis(200), TcpStream::connect(address)).await
    {
        held.push(stream.unwrap());
        assert!(held.len() < 16, "the backlog never filled");
    }
    (listener, held, format!("http://{address}"))
}

#[tokio::test]
async fn a_limit_that_passes_while_connecting_is_not_sent() {
    let (_listener, _held, url) = unconnectable().await;
    let client = Client::new(&url, "dev-alice").unwrap();
    let request = PanicClose::new(ACCOUNT)
        .unwrap()
        .with_limit(Duration::from_millis(300));
    let outcome = fake::within(client.panic_close(request)).await;
    let PanicCloseOutcome::NotSent { cause } = outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(cause, ClientError::Timeout.to_string());
}

#[tokio::test]
async fn a_server_that_closes_before_reading_is_unknown() {
    let (outcome, seen, id) = clx(Act::CloseAtOnce, Duration::from_secs(5)).await;
    assert_unknown(&outcome, &id);
    assert_eq!((seen.connections(), seen.requests()), (1, 0));
}

#[tokio::test]
async fn a_server_that_closes_after_reading_is_unknown() {
    let (outcome, seen, id) = clx(Act::ReadThenClose, Duration::from_secs(5)).await;
    assert_unknown(&outcome, &id);
    assert_eq!((seen.connections(), seen.requests()), (1, 1));
}

#[tokio::test]
async fn a_server_that_closes_in_the_middle_of_the_answer_is_unknown() {
    let (outcome, seen, id) = clx(Act::Partial, Duration::from_secs(5)).await;
    assert_unknown(&outcome, &id);
    assert_eq!((seen.connections(), seen.requests()), (1, 1));
}

#[tokio::test]
async fn a_server_that_never_answers_is_unknown_when_the_limit_passes() {
    let (outcome, seen, id) = clx(Act::Never, Duration::from_millis(300)).await;
    assert_unknown(&outcome, &id);
    assert_eq!((seen.connections(), seen.requests()), (1, 1));
}

fn error(code: &str) -> Value {
    json!({"error": {"code": code, "message": "said so"}})
}

#[tokio::test]
async fn a_contract_refusal_proves_that_nothing_was_done() {
    for (status, code) in [
        (400, "invalid"),
        (401, "unauthenticated"),
        (403, "forbidden"),
        (404, "not_found"),
        (409, "conflict"),
        (500, "settings_not_saved"),
        (503, "engine_unavailable"),
    ] {
        let (outcome, seen, _) = reply(status, error(code)).await;
        assert_eq!(
            outcome,
            PanicCloseOutcome::Refused {
                code: code.to_owned(),
                message: "said so".to_owned()
            },
            "{status}"
        );
        assert_eq!(seen.requests(), 1);
    }
}

#[tokio::test]
async fn a_result_without_an_account_is_still_the_answer() {
    let body = report(
        json!({"results": [{"target": "order", "target_id": "O-1", "outcome": "canceled"}]}),
    );
    let (outcome, _, _) = reply(200, body).await;
    match outcome {
        PanicCloseOutcome::Answered(report) => {
            assert_eq!(report.results.len(), 1);
            assert_eq!(report.results[0].account, "");
            assert_eq!(report.verdict(), CloseVerdict::Done { left_external: 0 });
        }
        other => panic!("expected an answer, got {other:?}"),
    }
}

#[tokio::test]
async fn an_answer_that_is_not_the_contracts_is_unknown() {
    let other = "adapter:/sim/TickBrew/sim/SIM-002";
    let mut cases: Vec<(u16, String)> = vec![
        (500, error("internal").to_string()),
        (500, "oops".to_owned()),
        (502, error("invalid").to_string()),
        (503, error("busy").to_string()),
        (302, String::new()),
        (307, String::new()),
        // A status alone, from something that is not the Gateway, proves nothing.
        (403, "<html>blocked</html>".to_owned()),
        (404, String::new()),
        (200, "not json".to_owned()),
        (200, "[]".to_owned()),
    ];
    for body in [
        report(json!({"command_id": "another"})),
        report(json!({"command_id": 7})),
        report(json!({"accounts": [other]})),
        report(json!({"accounts": [ACCOUNT, other]})),
        report(json!({"accounts": []})),
        report(json!({"accounts": "x"})),
        report(json!({"complete": "true"})),
        report(json!({"results": null})),
        report(json!({"results": [result("order", "O-1", "canceled"),
                                   {"account": other, "outcome": "canceled"}]})),
        report(json!({"results": [{"account": "", "outcome": "canceled"}]})),
        report(json!({"results": [{"account": 7, "outcome": "canceled"}]})),
        report(json!({"results": [{"account": null, "outcome": "canceled"}]})),
        report(json!({"incomplete_accounts": "all"})),
        report(json!({"incomplete_accounts": [{"account": ACCOUNT}]})),
        report(json!({"incomplete_accounts": [{"account": other, "reason": "x"}]})),
    ] {
        cases.push((200, body.to_string()));
    }
    for (status, body) in cases {
        let (outcome, seen, id) =
            clx(Act::Reply(status, body.clone()), Duration::from_secs(5)).await;
        assert!(
            matches!(&outcome, PanicCloseOutcome::Unknown { command_id, .. } if *command_id == id),
            "{status} {body}: {outcome:?}"
        );
        assert_eq!(seen.requests(), 1, "{status} {body}");
    }
}

#[tokio::test]
async fn the_verdict_follows_the_outcomes_with_unknown_first() {
    let done = |left_external| CloseVerdict::Done { left_external };
    let results = |outcomes: &[&str]| {
        let rows: Vec<Value> = outcomes
            .iter()
            .enumerate()
            .map(|(n, o)| result("position", &format!("P-{n}"), o))
            .collect();
        report(json!({ "results": rows }))
    };
    for (body, want) in [
        (results(&[]), done(0)),
        (results(&["canceled", "closed", "filled"]), done(0)),
        (
            results(&["closed", "left_external", "left_external"]),
            done(2),
        ),
        (
            results(&["closed", "rejected"]),
            CloseVerdict::NotEverythingClosed,
        ),
        (results(&["not_closed"]), CloseVerdict::NotEverythingClosed),
        (
            results(&["left_unknown_owner", "closed"]),
            CloseVerdict::NotEverythingClosed,
        ),
        (results(&["rejected", "unknown"]), CloseVerdict::Unknown),
        (results(&["closed", "vanished"]), CloseVerdict::Unknown),
        (results(&[""]), CloseVerdict::Unknown),
        (report(json!({"results": [7]})), CloseVerdict::Unknown),
        (report(json!({"complete": false})), CloseVerdict::Unknown),
        (
            report(json!({"incomplete_accounts": [{"account": ACCOUNT, "reason": "unknown"}]})),
            CloseVerdict::Unknown,
        ),
        (report(json!({"incomplete_accounts": []})), done(0)),
    ] {
        let (outcome, ..) = reply(200, body.clone()).await;
        let PanicCloseOutcome::Answered(report) = outcome else {
            panic!("{body}: {outcome:?}");
        };
        assert_eq!(report.verdict(), want, "{body}");
    }
}

async fn settings(act: Act) -> (ClxSettings, Seen) {
    let (url, seen) = serve(act).await;
    let client = Client::new(&url, "dev-alice").unwrap();
    let settings = fake::within(client.clx_settings(ACCOUNT)).await;
    (settings, seen)
}

fn settings_body(confirm: Value, authority: Value) -> Act {
    Act::Reply(
        200,
        json!({"path": ACCOUNT, "persisted": true, "settings": {
            "warnings_confirm": {"value": confirm, "default": false},
            "authority": {"value": authority, "default": false}}})
        .to_string(),
    )
}

#[tokio::test]
async fn only_explicit_values_skip_the_confirmation_or_name_the_authority() {
    let s = |confirm, authority| ClxSettings { confirm, authority };
    for (act, want) in [
        (
            settings_body(json!("off"), json!("full")),
            s(false, Authority::Full),
        ),
        (
            settings_body(json!("off"), json!("own")),
            s(false, Authority::Own),
        ),
        (
            settings_body(json!("on"), json!("full")),
            s(true, Authority::Full),
        ),
        (
            settings_body(json!("on"), json!("own")),
            s(true, Authority::Own),
        ),
        (
            settings_body(json!("OFF"), json!("Full")),
            s(true, Authority::Unspecified),
        ),
        (
            settings_body(json!(false), json!("all")),
            s(true, Authority::Unspecified),
        ),
        (
            Act::Reply(200, "{}".to_owned()),
            s(true, Authority::Unspecified),
        ),
        (
            Act::Reply(200, "no".to_owned()),
            s(true, Authority::Unspecified),
        ),
        (
            Act::Reply(404, error("not_found").to_string()),
            s(true, Authority::Unspecified),
        ),
        (
            Act::Reply(500, String::new()),
            s(true, Authority::Unspecified),
        ),
        (Act::ReadThenClose, s(true, Authority::Unspecified)),
    ] {
        let (got, seen) = settings(act).await;
        assert_eq!(got, want);
        assert_eq!(seen.requests(), 1);
        assert_eq!(
            seen.requests.lock().unwrap()[0].line,
            "GET /v1/ns/adapter/sim/TickBrew/sim/SIM-001/settings HTTP/1.1"
        );
    }
}

#[tokio::test]
async fn reading_the_settings_is_bounded_to_a_second() {
    let started = std::time::Instant::now();
    let (got, seen) = settings(Act::Never).await;
    assert_eq!(got, ClxSettings::default());
    assert!(started.elapsed() >= Duration::from_secs(1));
    assert!(started.elapsed() < Duration::from_secs(3));
    assert_eq!(seen.requests(), 1);
}
