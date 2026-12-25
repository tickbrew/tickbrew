//! The supervised watch of `tickbrew-client-core` against the real Gateway and the simulator.

mod common;

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    process::Command,
    sync::Arc,
    time::Duration,
};

use common::{ID_A, SERIAL, Server};
use serde_json::{Value, json};
use tickbrew_client_core::{
    AccountFeed, AccountLink, Client, CloseVerdict, Follow, PanicClose, PanicCloseOutcome,
    QuoteFeed, StreamStatus, TokioTransport, Waits, WatchEvent, follow, types::OrderCustody,
};
use tokio::{
    sync::Notify,
    time::{sleep, timeout},
};

const ACCOUNT: &str = "adapter:/sim/TickBrew/sim/SIM-001";
const ACCOUNT_URL: &str = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001";
const BOUND: Duration = Duration::from_secs(20);

/// Runs `test` against a real engine whose bid rises by one tick (0.25) every 100 ms, with its account already announced.
fn with_gateway(test: impl AsyncFnOnce(&Server)) {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let script: String = (0..2000)
        .map(|n| format!("{}.{:02}\n", 100 + n / 4, n % 4 * 25))
        .collect();
    let server = Server::scripted(&script, None);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        timeout(BOUND, async {
            while server.get(ACCOUNT_URL, Some("dev-alice")).0 != 200 {
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the engine announces the account");
        test(&server).await;
    });
}

fn watch(server: &Server, token: &str, path: &str, transport: TokioTransport) -> Follow {
    let url = format!("http://{}", server.addr);
    let client = Client::with_transport(&url, token, transport).unwrap();
    follow(Arc::new(client), path, Some(ACCOUNT), Waits::default())
}

async fn next(watch: &mut Follow) -> Option<WatchEvent> {
    timeout(BOUND, watch.next())
        .await
        .expect("the wait is bounded")
}

async fn message(watch: &mut Follow) -> Value {
    match next(watch).await {
        Some(WatchEvent::Message(value)) => value,
        other => panic!("expected a message, got {other:?}"),
    }
}

fn bid_cents(quote: &Value) -> u64 {
    let bid = quote["bid"].as_str().expect("a quote has a bid");
    let (units, cents) = bid.split_once('.').unwrap();
    units.parse::<u64>().unwrap() * 100 + cents.parse::<u64>().unwrap()
}

fn quotes() -> String {
    format!("{ACCOUNT}/instruments/cfd/SYN/quotes")
}

#[test]
fn quotes_arrive_through_the_supervised_watch_in_order() {
    with_gateway(async |server| {
        let mut watch = watch(server, "dev-alice", &quotes(), TokioTransport::default());
        let mut bids = Vec::new();
        while bids.len() < 20 {
            bids.push(bid_cents(&message(&mut watch).await));
        }
        // The first message is the last quote, which may also be the first live one.
        bids.dedup();
        assert!(bids.len() >= 19, "{bids:?}");
        assert!(bids.windows(2).all(|w| w[1] == w[0] + 25), "{bids:?}");
    });
}

#[test]
fn a_revoked_grant_is_forbidden_and_nothing_follows() {
    with_gateway(async |server| {
        let grant = json!({"op": "grant", "user": "bob", "rights": ["read"]});
        assert_eq!(server.post(ACCOUNT_URL, "dev-alice", &grant).0, 200);
        let mut watch = watch(server, "dev-bob", &quotes(), TokioTransport::default());
        message(&mut watch).await;
        let revoke = json!({"op": "revoke", "user": "bob"});
        assert_eq!(server.post(ACCOUNT_URL, "dev-alice", &revoke).0, 200);
        loop {
            match next(&mut watch).await {
                Some(WatchEvent::Message(value)) => assert_eq!(value["type"], "quote"),
                Some(WatchEvent::Forbidden) => break,
                other => panic!("expected forbidden, got {other:?}"),
            }
        }
        assert_eq!(next(&mut watch).await, None);
    });
}

#[test]
fn a_quiet_stream_outlives_the_silence_limit_thanks_to_pings() {
    with_gateway(async |server| {
        let transport = TokioTransport {
            ping_after: Duration::from_millis(300),
            silence_limit: Duration::from_millis(1200),
        };
        let mut watch = watch(server, "dev-alice", &format!("{ACCOUNT}/orders"), transport);
        message(&mut watch).await;
        let quiet = timeout(transport.silence_limit * 3, watch.next()).await;
        assert!(quiet.is_err(), "nothing happens on the stream: {quiet:?}");
        assert_eq!(server.submit("dev-alice", "SIM-001", ID_A, "99.00").0, 202);
        assert_eq!(message(&mut watch).await["order"]["command_id"], ID_A);
    });
}

const INSTRUMENT: &str = "adapter:/sim/TickBrew/sim/SIM-001/instruments/cfd/SYN";

/// Runs `test` against `Server::real(None)` with its account already announced.
fn with_real_gateway(test: impl AsyncFnOnce(&mut Server)) {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut server = Server::real(None);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        timeout(BOUND, async {
            while server.get(ACCOUNT_URL, Some("dev-alice")).0 != 200 {
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the engine announces the account");
        test(&mut server).await;
    });
}

fn client_for(server: &Server, token: &str) -> Arc<Client> {
    Arc::new(Client::new(&format!("http://{}", server.addr), token).unwrap())
}

async fn wait_until(notify: &Notify, mut check: impl FnMut() -> bool) {
    timeout(BOUND, async {
        loop {
            let notified = notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if check() {
                return;
            }
            notified.await;
        }
    })
    .await
    .expect("the wait is bounded");
}

#[test]
fn account_feed_tracks_order_fill_position_balance_and_sim_link() {
    with_real_gateway(async |server| {
        let notify = Arc::new(Notify::new());
        let n = notify.clone();
        let feed = AccountFeed::start(
            client_for(server, "dev-alice"),
            ACCOUNT,
            Waits::default(),
            move || n.notify_waiters(),
        );

        wait_until(&notify, || {
            let v = feed.view();
            v.orders.status == StreamStatus::Current
                && v.external_orders.status == StreamStatus::Current
                && v.positions.status == StreamStatus::Current
                && v.balance.status == StreamStatus::Current
                && v.instruments.status == StreamStatus::Current
        })
        .await;

        let initial = feed.view();
        assert!(initial.instruments.items.iter().any(|i| i.symbol == "SYN"));
        assert_eq!(initial.account_link(), AccountLink::NoneReported);
        assert_eq!(initial.account_link().label(), "no link reported");
        assert!(!initial.account_link().is_fault());
        assert!(!initial.account_link().is_stale());
        let start_balance = initial.balance.value.as_ref().unwrap().balance.clone();

        // Buy limit at the ask (100.25) fills immediately, opens a position, and changes the balance.
        assert_eq!(server.submit("dev-alice", "SIM-001", ID_A, "100.25").0, 202);

        wait_until(&notify, || {
            let v = feed.view();
            let filled = v
                .orders
                .items
                .iter()
                .any(|o| o.command_id == ID_A && o.state == "filled");
            let open_pos = v
                .positions
                .items
                .iter()
                .any(|p| p.symbol == "SYN" && p.state == "open");
            let balance_changed = v
                .balance
                .value
                .as_ref()
                .is_some_and(|b| b.balance != start_balance);
            filled && open_pos && balance_changed
        })
        .await;

        let v = feed.view();
        let order = v
            .orders
            .items
            .iter()
            .find(|o| o.command_id == ID_A)
            .unwrap();
        assert_eq!(order.fills.len(), 1);
        assert_eq!(order.custody_mark(), OrderCustody::Venue);
        assert_eq!(order.outcome_mark(), None);
        let pos = v
            .positions
            .items
            .iter()
            .find(|p| p.symbol == "SYN" && p.state == "open")
            .unwrap();
        assert_eq!(pos.side, "long");
        assert_eq!(pos.quantity, "1");
        assert_ne!(v.balance.value.as_ref().unwrap().balance, start_balance);
    });
}

#[test]
fn quote_feed_counts_quotes_and_readers_do_not_steal_counts() {
    with_gateway(async |server| {
        let notify = Arc::new(Notify::new());
        let n = notify.clone();
        let feed = QuoteFeed::start(
            client_for(server, "dev-alice"),
            INSTRUMENT,
            Waits::default(),
            move || n.notify_waiters(),
        );

        let parse_cents = |bid: &str| -> u64 {
            let (units, cents) = bid.split_once('.').unwrap();
            units.parse::<u64>().unwrap() * 100 + cents.parse::<u64>().unwrap()
        };

        // Wait for the first live bid step so any initial cached quote repeat is behind us.
        wait_until(&notify, || feed.view().quote.is_some()).await;
        let first_bid = parse_cents(&feed.view().quote.unwrap().bid);
        wait_until(&notify, || {
            feed.view()
                .quote
                .is_some_and(|q| parse_cents(&q.bid) > first_bid)
        })
        .await;

        let base = feed.view();
        let base_bid = parse_cents(&base.quote.as_ref().unwrap().bid);
        let base_total = base.total;
        let mut reader_a = base_total;
        let mut reader_b = base_total;

        // Advance at least 4 ticks; reader A reads midway, reader B skips ahead.
        wait_until(&notify, || {
            feed.view()
                .quote
                .is_some_and(|q| parse_cents(&q.bid) >= base_bid + 4 * 25)
        })
        .await;
        let mid = feed.view();
        let folded_a1 = mid.folded(&mut reader_a);
        assert!(folded_a1 >= 4);

        wait_until(&notify, || {
            feed.view()
                .quote
                .is_some_and(|q| parse_cents(&q.bid) >= base_bid + 8 * 25)
        })
        .await;
        let end = feed.view();
        let end_bid = parse_cents(&end.quote.as_ref().unwrap().bid);
        let expected_steps = (end_bid - base_bid) / 25;
        assert_eq!(end.total - base_total, expected_steps);
        let folded_a2 = end.folded(&mut reader_a);
        let folded_b = end.folded(&mut reader_b);
        assert_eq!(folded_a1 + folded_a2, expected_steps);
        assert_eq!(folded_b, expected_steps);
    });
}

#[test]
fn server_terminate_marks_every_stream_link_lost_and_keeps_records() {
    with_real_gateway(async |server| {
        let notify = Arc::new(Notify::new());
        let n1 = notify.clone();
        let n2 = notify.clone();
        let account = AccountFeed::start(
            client_for(server, "dev-alice"),
            ACCOUNT,
            Waits::default(),
            move || n1.notify_waiters(),
        );
        let quotes = QuoteFeed::start(
            client_for(server, "dev-alice"),
            INSTRUMENT,
            Waits::default(),
            move || n2.notify_waiters(),
        );

        assert_eq!(server.submit("dev-alice", "SIM-001", ID_A, "100.25").0, 202);

        wait_until(&notify, || {
            let v = account.view();
            let q = quotes.view();
            v.orders
                .items
                .iter()
                .any(|o| o.command_id == ID_A && o.state == "filled")
                && !v.positions.items.is_empty()
                && v.balance.value.is_some()
                && !v.instruments.items.is_empty()
                && v.external_orders.status == StreamStatus::Current
                && q.status == StreamStatus::Current
                && q.quote.is_some()
        })
        .await;

        server.terminate();

        wait_until(&notify, || {
            let v = account.view();
            let q = quotes.view();
            matches!(v.orders.status, StreamStatus::LinkLost { .. })
                && matches!(v.external_orders.status, StreamStatus::LinkLost { .. })
                && matches!(v.positions.status, StreamStatus::LinkLost { .. })
                && matches!(v.balance.status, StreamStatus::LinkLost { .. })
                && matches!(v.link.status, StreamStatus::LinkLost { .. })
                && matches!(v.instruments.status, StreamStatus::LinkLost { .. })
                && matches!(q.status, StreamStatus::LinkLost { .. })
        })
        .await;

        let v = account.view();
        let q = quotes.view();
        assert!(v.orders.items.iter().any(|o| o.command_id == ID_A));
        assert!(!v.positions.items.is_empty());
        assert!(v.balance.value.is_some());
        assert!(v.instruments.items.iter().any(|i| i.symbol == "SYN"));
        assert!(q.quote.is_some());
        assert!(q.total >= 1);
    });
}

#[test]
fn revoked_grant_empties_grantee_view_and_shows_forbidden() {
    with_real_gateway(async |server| {
        let grant = json!({"op": "grant", "user": "bob", "rights": ["read"]});
        assert_eq!(server.post(ACCOUNT_URL, "dev-alice", &grant).0, 200);
        assert_eq!(server.submit("dev-alice", "SIM-001", ID_A, "100.25").0, 202);

        let notify = Arc::new(Notify::new());
        let n1 = notify.clone();
        let n2 = notify.clone();
        let account = AccountFeed::start(
            client_for(server, "dev-bob"),
            ACCOUNT,
            Waits::default(),
            move || n1.notify_waiters(),
        );
        let quotes = QuoteFeed::start(
            client_for(server, "dev-bob"),
            INSTRUMENT,
            Waits::default(),
            move || n2.notify_waiters(),
        );

        wait_until(&notify, || {
            let v = account.view();
            let q = quotes.view();
            v.orders
                .items
                .iter()
                .any(|o| o.command_id == ID_A && o.state == "filled")
                && !v.positions.items.is_empty()
                && v.balance.value.is_some()
                && !v.instruments.items.is_empty()
                && v.external_orders.status == StreamStatus::Current
                && q.status == StreamStatus::Current
                && q.quote.is_some()
        })
        .await;

        let revoke = json!({"op": "revoke", "user": "bob"});
        assert_eq!(server.post(ACCOUNT_URL, "dev-alice", &revoke).0, 200);

        wait_until(&notify, || {
            let v = account.view();
            let q = quotes.view();
            v.orders.status == StreamStatus::Forbidden
                && v.external_orders.status == StreamStatus::Forbidden
                && v.positions.status == StreamStatus::Forbidden
                && v.balance.status == StreamStatus::Forbidden
                && v.link.status == StreamStatus::Forbidden
                && v.instruments.status == StreamStatus::Forbidden
                && q.status == StreamStatus::Forbidden
        })
        .await;

        let v = account.view();
        let q = quotes.view();
        assert!(v.orders.items.is_empty());
        assert!(v.external_orders.items.is_empty());
        assert!(v.positions.items.is_empty());
        assert!(v.balance.value.is_none());
        assert!(v.link.value.is_none());
        assert!(v.instruments.items.is_empty());
        assert!(q.quote.is_none());
    });
}

#[test]
fn dropped_feeds_end_and_release_their_callbacks() {
    with_real_gateway(async |server| {
        let notify = Arc::new(Notify::new());
        let acc_guard = Arc::new(());
        let acc_weak = Arc::downgrade(&acc_guard);
        let q_guard = Arc::new(());
        let q_weak = Arc::downgrade(&q_guard);

        let n1 = notify.clone();
        let account = AccountFeed::start(
            client_for(server, "dev-alice"),
            ACCOUNT,
            Waits::default(),
            move || {
                let _keep = &acc_guard;
                n1.notify_waiters();
            },
        );
        let n2 = notify.clone();
        let quotes = QuoteFeed::start(
            client_for(server, "dev-alice"),
            INSTRUMENT,
            Waits::default(),
            move || {
                let _keep = &q_guard;
                n2.notify_waiters();
            },
        );

        wait_until(&notify, || {
            let v = account.view();
            v.orders.status == StreamStatus::Current
                && v.instruments.status == StreamStatus::Current
                && quotes.view().status == StreamStatus::Current
        })
        .await;

        drop(account);
        drop(quotes);

        timeout(BOUND, async {
            while acc_weak.upgrade().is_some() || q_weak.upgrade().is_some() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("dropped feeds release their callbacks promptly");
    });
}

/// A server that answers every request with `status` and `body`, `$ID` standing for the request's `command_id`.
fn answering(status: u16, body: String) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut reader = BufReader::new(stream.unwrap());
            let mut length = 0;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut request = vec![0; length];
            reader.read_exact(&mut request).unwrap();
            let id = serde_json::from_slice::<Value>(&request).unwrap()["command_id"]
                .as_str()
                .unwrap()
                .to_owned();
            let body = body.replace("$ID", &id);
            let _ = write!(
                reader.get_mut(),
                "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    url
}

/// The exit code `tickbrew clx` gives for what the core made of the same answer.
fn as_exit_code(outcome: &PanicCloseOutcome) -> i32 {
    match outcome {
        PanicCloseOutcome::NotSent { .. } => 4,
        PanicCloseOutcome::Refused { code, .. } if code == "engine_unavailable" => 4,
        PanicCloseOutcome::Refused { .. } => 3,
        PanicCloseOutcome::Unknown { .. } => 5,
        PanicCloseOutcome::Answered(report) => match report.verdict() {
            CloseVerdict::Done { .. } => 0,
            CloseVerdict::NotEverythingClosed => 6,
            CloseVerdict::Unknown => 5,
        },
    }
}

/// `(the exit code of `tickbrew clx`, what the core made of it)` for one answer.
fn both(status: u16, body: &str) -> (i32, i32) {
    let url = answering(status, body.to_owned());
    let cli = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .args(["clx", "--yes", "--server", &url, ACCOUNT])
        .env("TICKBREW_TOKEN", "dev-alice")
        .output()
        .unwrap()
        .status
        .code()
        .unwrap();
    let url = answering(status, body.to_owned());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let outcome = runtime.block_on(async {
        let client = Client::new(&url, "dev-alice").unwrap();
        let request = PanicClose::new(ACCOUNT).unwrap();
        timeout(BOUND, client.panic_close(request))
            .await
            .expect("the wait is bounded")
    });
    (cli, as_exit_code(&outcome))
}

#[test]
fn the_core_and_tickbrew_clx_give_the_same_verdict_for_the_same_answer() {
    let report = |extra: Value| {
        let mut body =
            json!({"command_id": "$ID", "accounts": [ACCOUNT], "complete": true, "results": []});
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        body.to_string()
    };
    let results = |outcomes: &[&str]| {
        let rows: Vec<Value> = outcomes
            .iter()
            .map(|o| json!({"account": ACCOUNT, "target": "order", "target_id": "O-1", "outcome": o}))
            .collect();
        report(json!({ "results": rows }))
    };
    let error = |code: &str| json!({"error": {"code": code, "message": "m"}}).to_string();
    let table: Vec<(u16, String, i32)> = vec![
        (200, results(&[]), 0),
        (200, results(&["canceled", "closed", "filled"]), 0),
        (200, results(&["closed", "left_external"]), 0),
        (200, results(&["rejected"]), 6),
        (200, results(&["closed", "not_closed"]), 6),
        (200, results(&["left_unknown_owner"]), 6),
        (200, results(&["unknown"]), 5),
        (200, results(&["rejected", "unknown"]), 5),
        (200, results(&["vanished"]), 5),
        (200, report(json!({"results": [{}]})), 5),
        (200, report(json!({"complete": false, "reason": "r"})), 5),
        (200, report(json!({"incomplete_accounts": []})), 0),
        (
            200,
            report(json!({"incomplete_accounts": [{"account": ACCOUNT, "reason": "r"}]})),
            5,
        ),
        (200, report(json!({"incomplete_accounts": [{}]})), 5),
        (200, report(json!({"incomplete_accounts": null})), 5),
        (200, report(json!({"results": null})), 5),
        (200, report(json!({"complete": null})), 5),
        (200, report(json!({"command_id": "other"})), 5),
        (200, "not json".to_owned(), 5),
        (400, error("invalid"), 3),
        (401, error("unauthenticated"), 3),
        (403, error("forbidden"), 3),
        (404, error("not_found"), 3),
        (409, error("conflict"), 3),
        (500, error("settings_not_saved"), 3),
        (503, error("engine_unavailable"), 4),
        (500, error("internal"), 5),
        (503, error("busy"), 5),
        (502, "bad gateway".to_owned(), 5),
    ];
    for (status, body, want) in table {
        assert_eq!(both(status, &body), (want, want), "{status} {body}");
    }

    // The core only ever differs towards unknown: a status without the Gateway's error body proves nothing, and the
    // answer for one account names that account.
    assert_eq!(both(403, "<html>blocked</html>"), (3, 5));
    assert_eq!(both(200, &report(json!({"accounts": []}))), (0, 5));
}
