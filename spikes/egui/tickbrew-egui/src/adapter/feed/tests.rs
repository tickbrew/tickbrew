//! `subscribe`, `unsubscribe`, `history` and `search` end to end, through a fake `Transport` and egui-charts'
//! `SinkReader` and `ReplyReader`. Nothing opens a window or a socket.

use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use egui_charts::{
    data::{
        Datafeed, FeedError, FeedStatus as SinkStatus, HistoryPage, HistoryRequest, ReplyReader,
        SinkReader, SinkUpdates, Subscription,
    },
    model::{Instrument, Timeframe},
    services::{SymbolQuery, SymbolSearch},
};
use tickbrew_client::{Client, ClientError, HttpReply, MessageStream, Target, Transport};

use super::spawn_worker;
use crate::status::{FeedState, FeedStatus, StatusBoard};

const PATH: &str = "adapter:/ctrader/Fusion/demo/49906084/instruments/cfd/EURUSD";

enum Step {
    Frame(String),
    Fail(ClientError),
    /// The stream stays open and silent.
    Hang,
    /// The stream waits for the signal, then goes on with the next step.
    Wait(Arc<tokio::sync::Notify>),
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
            Some(Step::Wait(signal)) => {
                signal.notified().await;
                Box::pin(self.next_text()).await
            }
            Some(Step::Hang) | None => std::future::pending().await,
        }
    }
}

#[derive(Clone, Default)]
struct Fake {
    steps: Arc<Mutex<Vec<Step>>>,
    refuse: Arc<Mutex<Option<ClientError>>>,
    opens: Arc<AtomicUsize>,
    stream_dropped: Arc<AtomicBool>,
    gets: Arc<Mutex<Vec<String>>>,
    get_body: Arc<Mutex<String>>,
    /// When set, `open` waits for this signal before it answers.
    open_gate: Arc<Mutex<Option<Arc<tokio::sync::Notify>>>>,
}

impl Transport for Fake {
    type Stream = FakeStream;

    async fn get(&self, target: &Target<'_>) -> Result<HttpReply, ClientError> {
        self.gets.lock().unwrap().push(target.path.to_owned());
        Ok(HttpReply {
            status: 200,
            body: self.get_body.lock().unwrap().clone().into_bytes(),
        })
    }

    async fn open(&self, _target: &Target<'_>) -> Result<FakeStream, ClientError> {
        self.opens.fetch_add(1, Ordering::SeqCst);
        let gate = self.open_gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            gate.notified().await;
        }
        if let Some(e) = self.refuse.lock().unwrap().clone() {
            return Err(e);
        }
        let steps = std::mem::take(&mut *self.steps.lock().unwrap());
        Ok(FakeStream {
            steps: steps.into(),
            dropped: self.stream_dropped.clone(),
        })
    }
}

fn feed_over(fake: &Fake) -> (super::TickbrewFeed, StatusBoard) {
    feed_with_repaint(fake, Arc::new(|_| {}))
}

/// `on_repaint` gets the status as it stood when a repaint was requested.
fn feed_with_repaint(
    fake: &Fake,
    on_repaint: Arc<dyn Fn(FeedStatus) + Send + Sync>,
) -> (super::TickbrewFeed, StatusBoard) {
    let board = StatusBoard::default();
    let (events, _rx) = std::sync::mpsc::channel();
    let fake = fake.clone();
    let seen = board.clone();
    let feed = spawn_worker(
        move || Client::with_transport("http://127.0.0.1:1", "tok", fake).unwrap(),
        board.clone(),
        Arc::new(move || on_repaint(seen.snapshot())),
        events,
    );
    (feed, board)
}

fn quote_frame(bid: &str, ask: &str, ts_ns: u64) -> Step {
    Step::Frame(format!(
        r#"{{"path":"{PATH}","bid":"{bid}","ask":"{ask}","bid_size":"1000","ask_size":"2000","ts_event":{ts_ns}}}"#
    ))
}

/// Accumulates what `SinkReader::take` returns until `done` holds, or five seconds pass.
fn collect(reader: &SinkReader, done: impl Fn(&SinkUpdates) -> bool) -> SinkUpdates {
    let mut all = SinkUpdates::default();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        let got = reader.take();
        if !got.bars.is_empty() {
            all.bars = got.bars;
        }
        all.quote = got.quote.or(all.quote);
        all.status = got.status.or(all.status);
        all.error = got.error.or(all.error);
        if done(&all) {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    all
}

fn wait_for(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn base_second_ns() -> u64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    (now - 10) * 1_000_000_000
}

#[test]
fn quotes_become_bid_ticks_and_level1_then_a_4403_close_is_a_visible_failure() {
    let fake = Fake::default();
    let t = base_second_ns();
    *fake.steps.lock().unwrap() = vec![
        quote_frame("1.10", "1.12", t + 100_000_000),
        quote_frame("1.30", "1.32", t + 200_000_000),
        quote_frame("abc", "1.32", t + 250_000_000),
        quote_frame("1.05", "1.07", t + 300_000_000),
        quote_frame("1.20", "1.22", t + 400_000_000),
        Step::Frame(r#"{"type":"closed","reason":"grant_revoked"}"#.into()),
        Step::Fail(ClientError::GrantRevoked),
    ];
    let (feed, board) = feed_over(&fake);
    let (reader, sink) = SinkReader::new(PATH, Timeframe::Sec1, None);
    feed.subscribe(Subscription::new(PATH, Timeframe::Sec1, sink));

    let got = collect(&reader, |u| u.status == Some(SinkStatus::Disconnected));

    // The ticks of one second fold into one bar at the bids, with size 0 so volume 0.
    let [bar] = got.bars.as_slice() else {
        panic!("one bar, got {:?}", got.bars)
    };
    assert_eq!(
        (bar.open, bar.high, bar.low, bar.close),
        (1.10, 1.30, 1.05, 1.20)
    );
    assert_eq!(bar.volume, 0.0);
    // The last level-1 quote carries bid and ask.
    let l1 = got.quote.expect("a level-1 quote");
    assert_eq!((l1.bid, l1.ask, l1.symbol.as_str()), (1.20, 1.22, PATH));
    assert_eq!((l1.bid_size, l1.ask_size), (1000.0, 2000.0));
    // The 4403 is a visible status and an error on the sink, not a retry.
    assert_eq!(got.status, Some(SinkStatus::Disconnected));
    assert_eq!(
        got.error,
        Some(FeedError::Other("the grant was revoked (4403)".into()))
    );
    let status = board.snapshot();
    assert_eq!(
        status.state,
        FeedState::Failed("the grant was revoked (4403)".into())
    );
    assert_eq!((status.quotes, status.dropped), (4, 1));
    assert_eq!(fake.opens.load(Ordering::SeqCst), 1, "never reopened");
}

#[test]
fn every_close_and_refusal_is_a_visible_failure_and_nothing_is_resent() {
    let cases = [
        (
            ClientError::Renamed {
                path: Some("adapter:/x/y/z/new".into()),
            },
            "the account was renamed to adapter:/x/y/z/new (4410)",
        ),
        (
            ClientError::Lagged,
            "the watcher lagged and was closed (1013)",
        ),
        (
            ClientError::Transport("reset".into()),
            "transport failure: reset",
        ),
    ];
    for (error, text) in cases {
        let fake = Fake::default();
        *fake.steps.lock().unwrap() = vec![Step::Fail(error)];
        let (feed, board) = feed_over(&fake);
        let (reader, sink) = SinkReader::new(PATH, Timeframe::Sec1, None);
        feed.subscribe(Subscription::new(PATH, Timeframe::Sec1, sink));
        let got = collect(&reader, |u| u.status == Some(SinkStatus::Disconnected));
        assert_eq!(got.error, Some(FeedError::Other(text.into())), "{text}");
        assert_eq!(board.snapshot().state, FeedState::Failed(text.into()));
        assert_eq!(fake.opens.load(Ordering::SeqCst), 1, "{text}");
    }

    // A refused handshake (here a 403) never opens a stream.
    let fake = Fake::default();
    *fake.refuse.lock().unwrap() = Some(ClientError::from_status(
        403,
        br#"{"error":"forbidden","message":"no"}"#,
    ));
    let (feed, board) = feed_over(&fake);
    let (reader, sink) = SinkReader::new(PATH, Timeframe::Sec1, None);
    feed.subscribe(Subscription::new(PATH, Timeframe::Sec1, sink));
    let got = collect(&reader, |u| u.status == Some(SinkStatus::Disconnected));
    assert!(matches!(got.error, Some(FeedError::Other(m)) if m.starts_with("forbidden (403)")));
    assert!(matches!(board.snapshot().state, FeedState::Failed(_)));
    assert_eq!(fake.opens.load(Ordering::SeqCst), 1);
}

#[test]
fn unsubscribe_returns_at_once_and_cancels_the_watch() {
    let fake = Fake::default();
    *fake.steps.lock().unwrap() = vec![quote_frame("1.1", "1.2", base_second_ns()), Step::Hang];
    let (feed, board) = feed_over(&fake);
    let (reader, sink) = SinkReader::new(PATH, Timeframe::Sec1, None);
    let subscription = Subscription::new(PATH, Timeframe::Sec1, sink);
    let id = subscription.id;
    feed.subscribe(subscription);
    collect(&reader, |u| u.status == Some(SinkStatus::Live));
    wait_for("the first quote", || board.snapshot().quotes == 1);
    assert!(!fake.stream_dropped.load(Ordering::SeqCst));

    let started = Instant::now();
    feed.unsubscribe(id);
    assert!(
        started.elapsed() < Duration::from_millis(100),
        "unsubscribe must not block"
    );
    wait_for("the watch to be dropped", || {
        fake.stream_dropped.load(Ordering::SeqCst)
    });
    assert_eq!(fake.opens.load(Ordering::SeqCst), 1);
}

#[test]
fn dropping_the_feed_ends_the_worker_and_its_watches_without_blocking() {
    let fake = Fake::default();
    *fake.steps.lock().unwrap() = vec![Step::Hang];
    let (feed, board) = feed_over(&fake);
    let (reader, sink) = SinkReader::new(PATH, Timeframe::Sec1, None);
    feed.subscribe(Subscription::new(PATH, Timeframe::Sec1, sink));
    collect(&reader, |u| u.status == Some(SinkStatus::Live));
    wait_for("live", || board.snapshot().state == FeedState::Live);

    let started = Instant::now();
    drop(feed);
    assert!(started.elapsed() < Duration::from_millis(100));
    wait_for("the watch to be dropped", || {
        fake.stream_dropped.load(Ordering::SeqCst)
    });
}

#[test]
fn history_answers_an_empty_page_that_ends_the_history() {
    let (feed, _board) = feed_over(&Fake::default());
    let (answer, reply) = ReplyReader::<HistoryPage>::new();
    feed.history(HistoryRequest::new(PATH, Timeframe::Sec1, 100), reply);
    let page = answer
        .take()
        .expect("answered at once")
        .expect("not an error");
    assert!(page.bars.is_empty());
    assert!(page.end_of_history);
}

#[test]
fn search_reads_the_search_namespace_and_answers_instruments() {
    let fake = Fake::default();
    *fake.get_body.lock().unwrap() = format!(
        r#"{{"results":[{{"path":"{PATH}","kind":"instrument","title":"EURUSD — Euro vs US Dollar"}},{{"path":"adapter:/ctrader/Fusion/demo/49906084/instruments/cfd/GBPUSD","kind":"instrument","title":"GBPUSD"}}],"truncated":false}}"#
    );
    let (feed, _board) = feed_over(&fake);
    let (answer, reply) = ReplyReader::<Vec<Instrument>>::new();
    feed.search(SymbolQuery::new("eur"), reply);
    let mut found = None;
    wait_for("the search answer", || {
        found = answer.take();
        found.is_some()
    });
    let list = found.unwrap().expect("not an error");
    let symbols: Vec<_> = list
        .iter()
        .map(|i| (i.symbol.as_str(), i.description.as_deref()))
        .collect();
    assert_eq!(symbols[0], (PATH, Some("EURUSD — Euro vs US Dollar")));
    assert_eq!(symbols.len(), 2);
    let gets = fake.gets.lock().unwrap().clone();
    assert_eq!(gets.len(), 1);
    assert!(
        gets[0].starts_with("/v1/ns/search?q=eur&kind=instrument&limit="),
        "{gets:?}"
    );
}

#[test]
fn a_failed_search_is_an_error_answer() {
    let fake = Fake::default();
    *fake.get_body.lock().unwrap() = "not json".into();
    let (feed, _board) = feed_over(&fake);
    let (answer, reply) = ReplyReader::<Vec<Instrument>>::new();
    feed.search(SymbolQuery::new("eur"), reply);
    let mut found = None;
    wait_for("the search answer", || {
        found = answer.take();
        found.is_some()
    });
    assert!(matches!(found.unwrap(), Err(FeedError::Other(m)) if m.starts_with("unexpected JSON")));
}

#[test]
fn a_dropped_quote_requests_a_repaint_so_the_counter_shows_while_idle() {
    let fake = Fake::default();
    *fake.steps.lock().unwrap() = vec![quote_frame("abc", "1.2", base_second_ns()), Step::Hang];
    let shown = Arc::new(AtomicBool::new(false));
    let flag = shown.clone();
    let (feed, board) = feed_with_repaint(
        &fake,
        Arc::new(move |s| {
            if s.dropped == 1 {
                flag.store(true, Ordering::SeqCst);
            }
        }),
    );
    let (_reader, sink) = SinkReader::new(PATH, Timeframe::Sec1, None);
    feed.subscribe(Subscription::new(PATH, Timeframe::Sec1, sink));
    wait_for("the dropped count", || board.snapshot().dropped == 1);
    wait_for("a repaint after the drop", || shown.load(Ordering::SeqCst));
}

#[test]
fn search_with_limit_zero_or_an_offset_past_the_cap_answers_empty_without_a_request() {
    let fake = Fake::default();
    let (feed, _board) = feed_over(&fake);
    let mut queries = Vec::new();
    let mut zero = SymbolQuery::new("eur");
    zero.limit = 0;
    queries.push(zero);
    for (offset, limit) in [(200, 10), (usize::MAX, usize::MAX), (usize::MAX, 5)] {
        let mut q = SymbolQuery::new("eur");
        (q.offset, q.limit) = (offset, limit);
        queries.push(q);
    }
    for query in queries {
        let (answer, reply) = ReplyReader::<Vec<Instrument>>::new();
        feed.search(query, reply);
        let mut found = None;
        wait_for("the search answer", || {
            found = answer.take();
            found.is_some()
        });
        assert_eq!(
            found.unwrap().expect("not an error"),
            Vec::<Instrument>::new()
        );
    }
    assert!(fake.gets.lock().unwrap().is_empty(), "no Gateway request");
}

#[test]
fn a_sink_that_ends_while_the_watch_opens_leaves_the_status_untouched() {
    let fake = Fake::default();
    *fake.steps.lock().unwrap() = vec![quote_frame("1.1", "1.2", base_second_ns()), Step::Hang];
    let gate = Arc::new(tokio::sync::Notify::new());
    *fake.open_gate.lock().unwrap() = Some(gate.clone());
    let (feed, board) = feed_over(&fake);
    let (reader, sink) = SinkReader::new(PATH, Timeframe::Sec1, None);
    feed.subscribe(Subscription::new(PATH, Timeframe::Sec1, sink));
    wait_for("the watch to be opening", || {
        fake.opens.load(Ordering::SeqCst) == 1
    });
    drop(reader);
    gate.notify_one();
    wait_for("the watch to be dropped", || {
        fake.stream_dropped.load(Ordering::SeqCst)
    });
    let status = board.snapshot();
    assert_eq!(status.state, FeedState::Connecting, "never went Live");
    assert_eq!((status.quotes, status.dropped), (0, 0));
}

#[test]
fn a_sink_that_is_already_inactive_neither_resets_the_status_nor_opens_the_watch() {
    let fake = Fake::default();
    let (feed, board) = feed_over(&fake);
    // A live watch that a stale subscribe must not disturb: its counters and state stay.
    board.update(|s| {
        s.state = FeedState::Live;
        s.quotes = 7;
    });
    let (reader, sink) = SinkReader::new(PATH, Timeframe::Sec1, None);
    drop(reader);
    feed.subscribe(Subscription::new(PATH, Timeframe::Sec1, sink));
    // The worker handles commands in order: once the search is answered, the subscribe has run.
    *fake.get_body.lock().unwrap() = r#"{"results":[],"truncated":false}"#.into();
    let (answer, reply) = ReplyReader::<Vec<Instrument>>::new();
    feed.search(SymbolQuery::new("x"), reply);
    wait_for("the search answer", || answer.take().is_some());
    assert_eq!(
        fake.opens.load(Ordering::SeqCst),
        0,
        "no WebSocket was opened"
    );
    let status = board.snapshot();
    assert_eq!(status.state, FeedState::Live, "the status was not reset");
    assert_eq!(status.quotes, 7);
}

#[test]
fn a_sink_that_ends_while_a_frame_is_pending_leaves_the_status_untouched() {
    let fake = Fake::default();
    let signal = Arc::new(tokio::sync::Notify::new());
    *fake.steps.lock().unwrap() = vec![
        Step::Wait(signal.clone()),
        quote_frame("1.1", "1.2", base_second_ns()),
        Step::Hang,
    ];
    let (feed, board) = feed_over(&fake);
    let (reader, sink) = SinkReader::new(PATH, Timeframe::Sec1, None);
    feed.subscribe(Subscription::new(PATH, Timeframe::Sec1, sink));
    collect(&reader, |u| u.status == Some(SinkStatus::Live));
    wait_for("live", || board.snapshot().state == FeedState::Live);
    drop(reader);
    signal.notify_one();
    wait_for("the watch to be dropped", || {
        fake.stream_dropped.load(Ordering::SeqCst)
    });
    let status = board.snapshot();
    assert_eq!(status.state, FeedState::Live);
    assert_eq!((status.quotes, status.dropped), (0, 0));
}

#[test]
fn a_worker_that_ends_aborts_its_watches_instead_of_leaving_them_to_the_executor() {
    // Natively the `LocalSet` drops stragglers anyway, so keep it alive: only an explicit abort ends the watch.
    let fake = Fake::default();
    *fake.steps.lock().unwrap() = vec![Step::Hang];
    let board = StatusBoard::default();
    let (events, _rx) = std::sync::mpsc::channel();
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    let dropped = fake.stream_dropped.clone();
    local.block_on(&runtime, async move {
        let client_fake = fake.clone();
        let worker = tokio::task::spawn_local(super::worker(
            move || Client::with_transport("http://127.0.0.1:1", "tok", client_fake).unwrap(),
            rx,
            board.clone(),
            Arc::new(|| {}),
            events,
        ));
        let (reader, sink) = SinkReader::new(PATH, Timeframe::Sec1, None);
        let subscription = Subscription::new(PATH, Timeframe::Sec1, sink);
        tx.send(super::Cmd::Subscribe {
            id: subscription.id,
            path: PATH.to_owned(),
            sink: subscription.sink,
        })
        .ok()
        .unwrap();
        while board.snapshot().state != FeedState::Live {
            tokio::task::yield_now().await;
        }
        let _keep = reader;
        drop(tx);
        worker.await.unwrap();
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(
            dropped.load(Ordering::SeqCst),
            "the watch must be aborted when the worker ends"
        );
    });
}
