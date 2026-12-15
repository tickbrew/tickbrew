//! The read-only broker end to end, through a fake `Transport` that routes by the end of the request path and logs
//! every request. Nothing opens a window or a socket; the demo account is empty, so every order and position case
//! is a fake.

use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use egui_charts::{
    data::{FeedError, ReplyReader},
    model::{OrderId, OrderRequest, OrderSide, OrderStatus, OrderType},
    services::{AccountEvent, Broker, EventsReader},
};
use tickbrew_client::{Client, ClientError, HttpReply, MessageStream, Target, Transport};

use super::TickbrewBroker;
use crate::{
    adapter::feed::{Cmd, Event, TickbrewFeed, spawn_worker},
    status::{AccountBoard, AccountState, Mark, PartState, StatusBoard},
};

const ACCOUNT: &str = "adapter:/ctrader/Fusion/demo/49906084";

enum Step {
    Frame(String),
    Fail(ClientError),
    End,
    Hang,
}

struct FakeStream {
    steps: VecDeque<Step>,
    dropped: Arc<AtomicBool>,
}

impl Drop for FakeStream {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

impl MessageStream for FakeStream {
    async fn next_text(&mut self) -> Result<Option<String>, ClientError> {
        match self.steps.pop_front() {
            Some(Step::Frame(text)) => Ok(Some(text)),
            Some(Step::Fail(e)) => Err(e),
            Some(Step::End) => Ok(None),
            Some(Step::Hang) | None => std::future::pending().await,
        }
    }
}

#[derive(Clone, Default)]
struct Fake {
    /// (end of the path, status, body)
    gets_for: Arc<Mutex<Vec<(String, u16, String)>>>,
    watches_for: Arc<Mutex<Vec<(String, Vec<Step>)>>>,
    gets: Arc<Mutex<Vec<String>>>,
    opens: Arc<Mutex<Vec<String>>>,
    dropped: Arc<AtomicBool>,
    /// A GET whose path ends with this waits until the gate is cleared.
    gate: Arc<Mutex<Option<String>>>,
}

impl Fake {
    fn get(&self, end: &str, status: u16, body: &str) {
        let mut routes = self.gets_for.lock().unwrap();
        routes.retain(|(e, _, _)| e != end);
        routes.push((end.to_owned(), status, body.to_owned()));
    }

    fn watch(&self, end: &str, steps: Vec<Step>) {
        self.watches_for
            .lock()
            .unwrap()
            .push((end.to_owned(), steps));
    }

    fn requests(&self) -> usize {
        self.gets.lock().unwrap().len() + self.opens.lock().unwrap().len()
    }

    fn opened(&self, end: &str) -> usize {
        self.opens
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p.ends_with(end))
            .count()
    }
}

impl Transport for Fake {
    type Stream = FakeStream;

    async fn get(&self, target: &Target<'_>) -> Result<HttpReply, ClientError> {
        self.gets.lock().unwrap().push(target.path.to_owned());
        loop {
            let held = self
                .gate
                .lock()
                .unwrap()
                .as_deref()
                .is_some_and(|end| target.path.ends_with(end));
            if !held {
                break;
            }
            tokio::task::yield_now().await;
        }
        let routes = self.gets_for.lock().unwrap();
        Ok(
            match routes
                .iter()
                .find(|(end, _, _)| target.path.ends_with(end.as_str()))
            {
                Some((_, status, body)) => HttpReply {
                    status: *status,
                    body: body.clone().into_bytes(),
                },
                None => HttpReply {
                    status: 404,
                    body: br#"{"error":{"code":"not_found","message":"no route"}}"#.to_vec(),
                },
            },
        )
    }

    async fn open(&self, target: &Target<'_>) -> Result<FakeStream, ClientError> {
        self.opens.lock().unwrap().push(target.path.to_owned());
        let mut routes = self.watches_for.lock().unwrap();
        match routes
            .iter_mut()
            .find(|(end, _)| target.path.ends_with(end.as_str()))
        {
            Some((_, steps)) => Ok(FakeStream {
                steps: std::mem::take(steps).into(),
                dropped: self.dropped.clone(),
            }),
            None => Err(ClientError::Connect("no route".into())),
        }
    }
}

struct Rig {
    feed: TickbrewFeed,
    broker: TickbrewBroker,
    board: AccountBoard,
    #[allow(dead_code)]
    worker_events: mpsc::Receiver<Event>,
}

fn rig(fake: &Fake) -> Rig {
    let fake = fake.clone();
    let (tx, worker_events) = mpsc::channel();
    let feed = spawn_worker(
        move || Client::with_transport("http://127.0.0.1:1", "tok", fake).unwrap(),
        StatusBoard::default(),
        Arc::new(|| {}),
        tx,
    );
    let board = AccountBoard::default();
    let broker = TickbrewBroker::new(feed.clone(), ACCOUNT, board.clone());
    Rig {
        feed,
        broker,
        board,
        worker_events,
    }
}

fn wait_for(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Collects events until `done` holds.
fn pump(
    reader: &EventsReader<AccountEvent>,
    all: &mut Vec<AccountEvent>,
    what: &str,
    done: impl Fn(&[AccountEvent]) -> bool,
) {
    wait_for(what, || {
        all.extend(reader.take());
        done(all)
    });
}

fn describe(e: &AccountEvent) -> String {
    match e {
        AccountEvent::Status(s) => format!("status:{s:?}"),
        AccountEvent::Account(a) => format!("account:{}{}", a.balance, a.currency),
        AccountEvent::Order(o) => format!("order:{}:{:?}", o.id.0, o.status),
        AccountEvent::Position(p) => format!("position:{}:{}", p.symbol, p.quantity),
        other => format!("other:{other:?}"),
    }
}

fn names(events: &[AccountEvent]) -> Vec<String> {
    events.iter().map(describe).collect()
}

fn part(board: &AccountBoard, f: impl Fn(&AccountState) -> PartState) -> PartState {
    f(&board.snapshot())
}

const ACCOUNT_JSON: &str = r#"{"path":"adapter:/ctrader/Fusion/demo/49906084","adapter":"ctrader","broker":"Fusion","environment":"demo","account":"49906084","owner":"alice","oms":"netting","currency":"USD"}"#;
const INSTRUMENTS_JSON: &str = r#"{"instruments":[{"path":"adapter:/ctrader/Fusion/demo/49906084/instruments/cfd/EURUSD","symbol":"EURUSD","kind":"cfd","quote_currency":"USD","price_precision":5,"tick_size":"0.00001","size_increment":"1000"}]}"#;

fn balance(amount: &str) -> String {
    format!(
        r#"{{"path":"{ACCOUNT}","currency":"USD","balance":"{amount}","ts_event":1765000000000000000}}"#
    )
}

fn order_json(id: &str, state: &str, commands: &str) -> String {
    format!(
        r#"{{"command_id":"{id}","path":"{ACCOUNT}","symbol":"EURUSD","side":"buy","order_type":"limit","quantity":"10",
        "price":"1.08","trigger_price":null,"state":"{state}","unknown_reason":"engine_link_lost","commands":[{commands}]}}"#
    )
}

fn position_json(id: &str, state: &str, side: &str, qty: &str) -> String {
    format!(
        r#"{{"position_id":"{id}","path":"{ACCOUNT}","symbol":"EURUSD","state":"{state}","side":"{side}","quantity":"{qty}",
        "avg_px_open":"1.08","avg_px_close":null,"realized_pnl":"0.00","currency":"USD","ts_opened":1,"ts_closed":null,"ts_event":1}}"#
    )
}

fn orders_body(orders: &[String]) -> String {
    format!(r#"{{"orders":[{}]}}"#, orders.join(","))
}

fn snapshot_frame(orders: &[String]) -> Step {
    Step::Frame(format!(
        r#"{{"type":"snapshot","orders":[{}]}}"#,
        orders.join(",")
    ))
}

fn update_frame(order: &str) -> Step {
    Step::Frame(format!(r#"{{"type":"order_update","order":{order}}}"#))
}

/// A Gateway with an account, a balance, one working order and one open short.
fn full() -> Fake {
    let fake = Fake::default();
    fake.get("/49906084/instruments", 200, INSTRUMENTS_JSON);
    fake.get("/49906084/balance", 200, &balance("1000.5"));
    fake.get(
        "/49906084/orders",
        200,
        &orders_body(&[order_json("c1", "accepted", "")]),
    );
    fake.get(
        "/49906084/positions",
        200,
        &format!(
            r#"{{"positions":[{}]}}"#,
            position_json("P1", "open", "short", "3")
        ),
    );
    fake.get("/49906084", 200, ACCOUNT_JSON);
    fake
}

#[test]
fn connect_pushes_the_reads_then_keeps_them_current_from_the_three_watches() {
    let fake = full();
    fake.watch(
        "/balance",
        vec![
            Step::Frame(format!(r#"{{"type":"balance","path":"{ACCOUNT}","currency":"USD","balance":"1100.25","ts_event":2}}"#)),
            Step::Hang,
        ],
    );
    fake.watch(
        "/orders",
        vec![
            snapshot_frame(&[order_json("c1", "accepted", "")]),
            update_frame(&order_json("c1", "partially_filled", "")),
            update_frame(&order_json("c2", "filled", "")),
            Step::Hang,
        ],
    );
    fake.watch(
        "/positions",
        vec![
            Step::Frame(format!(
                r#"{{"type":"snapshot","positions":[{}]}}"#,
                position_json("P1", "open", "short", "3")
            )),
            Step::Frame(format!(
                r#"{{"type":"position_update","position":{}}}"#,
                position_json("P1", "closed", "flat", "0")
            )),
            Step::Hang,
        ],
    );
    let rig = rig(&fake);
    let (reader, events) = EventsReader::new();
    rig.broker.connect(events);
    let mut all = Vec::new();
    pump(&reader, &mut all, "the watch updates", |all| {
        names(all).contains(&"position:EURUSD:0".to_owned())
            && names(all).contains(&"account:1100.25USD".to_owned())
            && names(all).contains(&"order:c2:Filled".to_owned())
    });
    let n = names(&all);
    // The reads first, in order, then Live; the watches only add what changed.
    assert_eq!(
        n[..5],
        [
            "status:Connecting",
            "account:1000.5USD",
            "order:c1:Working",
            "position:EURUSD:-3",
            "status:Live"
        ],
        "{n:?}"
    );
    assert!(n.contains(&"order:c1:Working".to_owned()));
    let o = all
        .iter()
        .find_map(|e| match e {
            AccountEvent::Order(o) if o.id.0 == "c1" && o.filled == 0.0 => Some(o),
            _ => None,
        })
        .expect("the working order");
    assert_eq!(o.request.order_type, OrderType::Limit(1.08));
    assert_eq!(o.request.side, OrderSide::Buy);

    wait_for("every watch live", || {
        let p = rig.board.snapshot().parts;
        [p.balance, p.orders, p.positions] == [PartState::Live, PartState::Live, PartState::Live]
    });
    let state = rig.board.snapshot();
    assert_eq!(state.balance, Some(("1100.25".into(), "USD".into())));
    assert_eq!(
        (state.owner.as_deref(), state.oms.as_deref()),
        (Some("alice"), Some("netting"))
    );
    assert_eq!(
        state.tick_sizes.get("EURUSD").map(String::as_str),
        Some("0.00001")
    );
    assert_eq!(
        state
            .orders
            .iter()
            .map(|r| (r.id.as_str(), r.state.as_str()))
            .collect::<Vec<_>>(),
        [("c1", "partially_filled"), ("c2", "filled")]
    );
    assert_eq!(state.positions.len(), 1);
    assert_eq!(state.positions[0].state, "closed");
    let gets = fake.gets.lock().unwrap().clone();
    assert!(
        gets.iter()
            .all(|p| p.starts_with("/v1/ns/adapter/ctrader/Fusion/demo/49906084")),
        "{gets:?}"
    );
    assert_eq!(
        gets.len(),
        5,
        "account, instruments, balance, orders, positions: {gets:?}"
    );
    for end in ["/balance", "/orders", "/positions"] {
        assert_eq!(fake.opened(end), 1, "{end} watched once");
    }
}

#[test]
fn place_cancel_and_modify_answer_an_error_at_once_and_reach_no_transport() {
    let fake = full();
    fake.watch("/orders", vec![Step::Hang]);
    let rig = rig(&fake);
    // Before and after a connection: the request count must never move because of these calls.
    for connected in [false, true] {
        if connected {
            let (reader, events) = EventsReader::new();
            rig.broker.connect(events);
            wait_for("the account to be read", || {
                rig.board.snapshot().parts.positions != PartState::Loading
            });
            std::mem::forget(reader);
        }
        let before = fake.requests();
        let request = OrderRequest::new("EURUSD", OrderSide::Buy, 1.0, OrderType::Market);

        let (answer, reply) = ReplyReader::<OrderId>::new();
        rig.broker.place(request.clone(), reply);
        assert_eq!(
            answer.take().expect("answered at once"),
            Err(FeedError::NotSupported)
        );

        let (answer, reply) = ReplyReader::<()>::new();
        rig.broker.cancel(OrderId::new("c1"), reply);
        assert_eq!(
            answer.take().expect("answered at once"),
            Err(FeedError::NotSupported)
        );

        let (answer, reply) = ReplyReader::<()>::new();
        rig.broker.modify(OrderId::new("c1"), request, reply);
        assert_eq!(
            answer.take().expect("answered at once"),
            Err(FeedError::NotSupported)
        );

        assert_eq!(fake.requests(), before, "connected: {connected}");
    }
    assert_eq!(rig.broker.account_id(), ACCOUNT);
}

#[test]
fn an_unknown_or_in_flight_order_is_never_pushed_and_stays_visible_in_the_panel() {
    let fake = full();
    let cancel_in_flight = r#"{"command_id":"k1","op":"cancel","state":"forwarded","late":false}"#;
    let orders = [
        order_json("w", "accepted", ""),
        order_json("u", "unknown", ""),
        order_json("f", "forwarded", ""),
        order_json("pc", "pending_cancel", ""),
        order_json("cf", "accepted", cancel_in_flight),
        order_json("done", "filled", ""),
    ];
    fake.get("/49906084/orders", 200, &orders_body(&orders));
    fake.watch(
        "/orders",
        vec![
            snapshot_frame(&orders),
            update_frame(&order_json("w", "unknown", "")),
            Step::Hang,
        ],
    );
    let rig = rig(&fake);
    let (reader, events) = EventsReader::new();
    rig.broker.connect(events);
    let mut all = Vec::new();
    wait_for("the update to reach the board", || {
        all.extend(reader.take());
        rig.board
            .snapshot()
            .orders
            .iter()
            .any(|r| r.id == "w" && r.state == "unknown")
    });
    let pushed: Vec<String> = all
        .iter()
        .filter_map(|e| match e {
            AccountEvent::Order(o) => Some(format!("{}:{:?}", o.id.0, o.status)),
            _ => None,
        })
        .collect();
    // The read and the watch snapshot both push `w` (working then) and `done`; nothing is pushed for the rest,
    // and `w` becoming unknown pushes nothing (no event can say it works, was cancelled or was rejected).
    assert!(
        pushed
            .iter()
            .all(|p| p == "w:Working" || p == "done:Filled"),
        "{pushed:?}"
    );
    assert!(pushed.contains(&"w:Working".to_owned()));
    assert!(!all.iter().any(|e| matches!(e, AccountEvent::Order(o) if o.status != OrderStatus::Working && o.status != OrderStatus::Filled)));
    let rows = rig.board.snapshot().orders;
    let row = |id: &str| rows.iter().find(|r| r.id == id).unwrap().clone();
    assert_eq!(
        (row("w").mark, row("w").on_chart, row("w").label),
        (
            Mark::Unknown,
            false,
            "UNKNOWN unknown (engine_link_lost)".to_owned()
        )
    );
    assert_eq!((row("u").mark, row("u").on_chart), (Mark::Unknown, false));
    assert_eq!(
        (row("f").mark, row("f").label),
        (Mark::Pending, "PENDING forwarded".to_owned())
    );
    assert_eq!(row("pc").mark, Mark::Pending);
    assert_eq!(
        (row("cf").mark, row("cf").label),
        (
            Mark::Pending,
            "PENDING accepted (cancel forwarded)".to_owned()
        )
    );
    assert_eq!(
        (row("done").mark, row("done").on_chart),
        (Mark::Plain, false)
    );
}

#[test]
fn a_watch_failure_is_a_visible_status_and_is_never_reopened_or_resent() {
    let fake = full();
    fake.watch("/balance", vec![Step::Hang]);
    fake.watch("/orders", vec![Step::Fail(ClientError::GrantRevoked)]);
    fake.watch("/positions", vec![Step::Fail(ClientError::Lagged)]);
    let rig = rig(&fake);
    let (reader, events) = EventsReader::new();
    rig.broker.connect(events);
    let mut all = Vec::new();
    pump(&reader, &mut all, "both failures", |all| {
        names(all)
            .iter()
            .filter(|n| *n == "status:Disconnected")
            .count()
            == 2
    });
    let p = rig.board.snapshot().parts;
    assert_eq!(
        p.orders,
        PartState::Failed("the grant was revoked (4403)".into())
    );
    assert_eq!(
        p.positions,
        PartState::Failed("the watcher lagged and was closed (1013)".into())
    );
    assert_eq!(
        p.balance,
        PartState::Live,
        "the other watch is not disturbed"
    );
    std::thread::sleep(Duration::from_millis(100));
    for end in ["/balance", "/orders", "/positions"] {
        assert_eq!(fake.opened(end), 1, "{end} was not reopened");
    }
    assert_eq!(
        fake.gets.lock().unwrap().len(),
        5,
        "nothing was read or sent again"
    );
}

#[test]
fn a_watch_the_server_closes_normally_is_shown_closed_and_not_reopened() {
    let fake = full();
    fake.watch("/balance", vec![Step::Hang]);
    fake.watch("/orders", vec![Step::End]);
    fake.watch("/positions", vec![Step::Hang]);
    let rig = rig(&fake);
    let (_reader, events) = EventsReader::new();
    rig.broker.connect(events);
    wait_for("closed", || {
        part(&rig.board, |s| s.parts.orders.clone()) == PartState::Closed
    });
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(fake.opened("/orders"), 1);
}

#[test]
fn an_account_the_user_cannot_read_stops_after_one_request_with_a_visible_failure() {
    let fake = Fake::default();
    fake.get(
        "/49906084",
        403,
        r#"{"error":{"code":"forbidden","message":"no read right"}}"#,
    );
    let rig = rig(&fake);
    let (reader, events) = EventsReader::new();
    rig.broker.connect(events);
    let mut all = Vec::new();
    pump(&reader, &mut all, "the failure", |all| {
        names(all).contains(&"status:Disconnected".to_owned())
    });
    assert_eq!(names(&all), ["status:Connecting", "status:Disconnected"]);
    let state = rig.board.snapshot();
    assert!(
        matches!(&state.parts.account, PartState::Failed(m) if m.contains("forbidden")),
        "{:?}",
        state.parts.account
    );
    assert_eq!(fake.requests(), 1);
}

#[test]
fn a_balance_the_engine_has_not_reported_is_none_not_a_failure_until_the_watch_brings_it() {
    let fake = full();
    fake.get(
        "/49906084/balance",
        404,
        r#"{"error":{"code":"not_found","message":"no balance yet"}}"#,
    );
    fake.watch("/balance", vec![Step::Hang]);
    fake.watch("/orders", vec![Step::Hang]);
    fake.watch("/positions", vec![Step::Hang]);
    let rig = rig(&fake);
    let (reader, events) = EventsReader::new();
    rig.broker.connect(events);
    let mut all = Vec::new();
    pump(&reader, &mut all, "live", |all| {
        names(all).contains(&"status:Live".to_owned())
    });
    assert!(
        !names(&all).iter().any(|n| n.starts_with("account:")),
        "no balance is invented: {:?}",
        names(&all)
    );
    wait_for("the balance watch", || {
        part(&rig.board, |s| s.parts.balance.clone()) == PartState::Live
    });
    assert_eq!(rig.board.snapshot().balance, None);
}

#[test]
fn an_events_stream_that_is_already_inactive_is_never_started() {
    let fake = full();
    let rig = rig(&fake);
    let (reader, events) = EventsReader::<AccountEvent>::new();
    drop(reader);
    rig.broker.connect(events);
    // The worker handles commands in order: once this answer arrives, the connect has run.
    rig.feed.send(Cmd::Whoami);
    fake.get("/me", 200, r#"{"user":"alice"}"#);
    match rig.worker_events.recv_timeout(Duration::from_secs(5)) {
        Ok(Event::Whoami(_)) => {}
        other => panic!("no whoami answer: {other:?}"),
    }
    assert_eq!(fake.opened(""), 0);
    assert_eq!(
        fake.gets
            .lock()
            .unwrap()
            .iter()
            .filter(|p| !p.ends_with("/me"))
            .count(),
        0
    );
    assert_eq!(
        rig.board.snapshot(),
        AccountState::default(),
        "the board was not touched"
    );
}

#[test]
fn connecting_another_account_ends_the_previous_watches() {
    let fake = full();
    fake.watch("/balance", vec![Step::Hang]);
    fake.watch("/orders", vec![Step::Hang]);
    fake.watch("/positions", vec![Step::Hang]);
    let rig = rig(&fake);
    let (_reader, events) = EventsReader::new();
    rig.broker.connect(events);
    wait_for("live", || {
        part(&rig.board, |s| s.parts.positions.clone()) == PartState::Live
    });
    assert!(!fake.dropped.load(Ordering::SeqCst));
    let second = AccountBoard::default();
    let other = TickbrewBroker::new(
        rig.feed.clone(),
        "adapter:/ctrader/Fusion/demo/1",
        second.clone(),
    );
    let (_reader2, events2) = EventsReader::new();
    other.connect(events2);
    wait_for("the first watches to be dropped", || {
        fake.dropped.load(Ordering::SeqCst)
    });
}

fn live_watches(fake: &Fake) {
    fake.watch("/balance", vec![Step::Hang]);
    fake.watch("/orders", vec![Step::Hang]);
    fake.watch("/positions", vec![Step::Hang]);
}

#[test]
fn a_failed_initial_read_is_disconnected_never_live() {
    let fake = full();
    fake.get(
        "/49906084/orders",
        503,
        r#"{"error":{"code":"engine_unavailable","message":"down"}}"#,
    );
    live_watches(&fake);
    let rig = rig(&fake);
    let (reader, events) = EventsReader::new();
    rig.broker.connect(events);
    let mut all = Vec::new();
    pump(&reader, &mut all, "disconnected", |all| {
        names(all).contains(&"status:Disconnected".to_owned())
    });
    std::thread::sleep(Duration::from_millis(100));
    all.extend(reader.take());
    assert!(
        !names(&all).contains(&"status:Live".to_owned()),
        "{:?}",
        names(&all)
    );
    assert!(matches!(
        part(&rig.board, |s| s.parts.orders.clone()),
        PartState::Failed(_)
    ));
    assert_eq!(fake.opened("/orders"), 0, "a failed part has no watch");
}

fn frame_failure(end: &str, frame: &str) -> (Fake, Rig) {
    let fake = full();
    live_watches(&fake);
    fake.watches_for.lock().unwrap().retain(|(e, _)| e != end);
    fake.watch(end, vec![Step::Frame(frame.to_owned()), Step::Hang]);
    let rig = rig(&fake);
    let (reader, events) = EventsReader::new();
    std::mem::forget(reader);
    rig.broker.connect(events);
    (fake, rig)
}

#[test]
fn an_unrecognized_or_missing_frame_type_fails_that_watch_visibly() {
    for (end, frame) in [
        ("/orders", r#"{"type":"bogus"}"#),
        ("/orders", r#"{}"#),
        ("/positions", r#"{"type":"bogus"}"#),
        ("/positions", r#"{}"#),
        ("/balance", r#"{"type":"bogus"}"#),
        ("/balance", r#"{}"#),
    ] {
        let (_fake, rig) = frame_failure(end, frame);
        wait_for("the watch to fail", || {
            let p = rig.board.snapshot().parts;
            let got = match end {
                "/orders" => p.orders,
                "/positions" => p.positions,
                _ => p.balance,
            };
            matches!(got, PartState::Failed(_))
        });
    }
}

#[test]
fn a_closed_frame_is_accepted_and_the_watch_stays_open() {
    let (_fake, rig) = frame_failure("/orders", r#"{"type":"closed","reason":"renamed"}"#);
    wait_for("orders live", || {
        part(&rig.board, |s| s.parts.orders.clone()) == PartState::Live
    });
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(
        part(&rig.board, |s| s.parts.orders.clone()),
        PartState::Live
    );
}

#[test]
fn an_account_that_cannot_be_read_leaves_no_other_part_loading() {
    let fake = Fake::default();
    fake.get(
        "/49906084",
        403,
        r#"{"error":{"code":"forbidden","message":"no read right"}}"#,
    );
    let rig = rig(&fake);
    let (reader, events) = EventsReader::new();
    rig.broker.connect(events);
    let mut all = Vec::new();
    pump(&reader, &mut all, "the failure", |all| {
        names(all).contains(&"status:Disconnected".to_owned())
    });
    let p = rig.board.snapshot().parts;
    assert!(matches!(p.account, PartState::Failed(_)));
    for other in [p.instruments, p.balance, p.orders, p.positions] {
        assert_eq!(other, PartState::Idle);
    }
}

#[test]
fn a_stream_dropped_during_the_account_read_makes_no_more_requests_and_leaves_the_board() {
    let fake = full();
    *fake.gate.lock().unwrap() = Some("/49906084".into());
    let rig = rig(&fake);
    let (reader, events) = EventsReader::new();
    rig.broker.connect(events);
    wait_for("the account request", || fake.requests() == 1);
    drop(reader);
    *fake.gate.lock().unwrap() = None;
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(fake.requests(), 1, "no request after the stream ended");
    assert_eq!(
        part(&rig.board, |s| s.parts.account.clone()),
        PartState::Loading,
        "the board was not touched after the stream ended"
    );
}
