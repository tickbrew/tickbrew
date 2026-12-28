//! The supervised watch: one test per rule of `docs/client-core-contract.md` § Transport lanes.

mod fake;

use std::{
    collections::VecDeque,
    future::{Future, poll_fn},
    pin::pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::Poll,
    time::Duration,
};

use fake::{BOUND, Conn, Fake, Seen, Step, serve, text, within, ws};
use serde_json::{Value, json};
use tickbrew_client_core::{
    ANSWER_LIMIT, Client, ClientError, Follow, HttpReply, MessageStream, Target, TokioTransport,
    Transport, Waits, WatchEvent, follow,
};
use tokio::{
    sync::Notify,
    time::{Instant, advance, sleep, timeout},
};

const ACCOUNT: &str = "adapter:/sim/TickBrew/sim/SIM-001";
const RENAMED: &str = "adapter:/sim/TickBrew/sim/SIM-009";
const ORDERS: &str = "adapter:/sim/TickBrew/sim/SIM-001/orders";

const SHORT: Waits = Waits {
    first: Duration::from_millis(5),
    longest: Duration::from_millis(40),
};

fn message(n: u64) -> Value {
    json!({"type": "order_update", "n": n})
}

fn msg(n: u64) -> Step {
    text(message(n))
}

fn watch_of<T>(client: Client<T>, waits: Waits) -> (Arc<Client<T>>, Follow)
where
    T: Transport + Send + Sync + 'static,
    T::Stream: 'static,
{
    let client = Arc::new(client);
    let follow = follow(client.clone(), ORDERS, Some(ACCOUNT), waits);
    (client, follow)
}

async fn start(conns: Vec<Conn>) -> (Fake, Arc<Client>, Follow) {
    let server = serve(conns).await;
    let (client, watch) = watch_of(Client::new(&server.url, "secret-token").unwrap(), SHORT);
    (server, client, watch)
}

async fn next(watch: &mut Follow) -> WatchEvent {
    within(watch.next()).await.expect("the watch goes on")
}

async fn expect_message(watch: &mut Follow, n: u64) {
    assert_eq!(next(watch).await, WatchEvent::Message(message(n)));
}

async fn resyncing(watch: &mut Follow) -> (ClientError, Duration) {
    match next(watch).await {
        WatchEvent::Resyncing { cause, wait } => (cause, wait),
        other => panic!("expected resyncing, got {other:?}"),
    }
}

/// The task is over when it has let go of the client.
async fn ended<T: Transport>(client: &Arc<Client<T>>) {
    within(async {
        while Arc::strong_count(client) > 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
}

async fn assert_final<T: Transport>(
    watch: &mut Follow,
    client: &Arc<Client<T>>,
    expected: WatchEvent,
) {
    assert_eq!(next(watch).await, expected);
    assert_eq!(within(watch.next()).await, None);
    ended(client).await;
}

// Closes.

async fn resyncs_after(end: Step, cause: ClientError) {
    let (mut server, _client, mut watch) =
        start(vec![ws(vec![msg(1), msg(2), end]), ws(vec![msg(3)])]).await;
    expect_message(&mut watch, 1).await;
    expect_message(&mut watch, 2).await;
    assert_eq!(resyncing(&mut watch).await, (cause, SHORT.first));
    assert_eq!(next(&mut watch).await, WatchEvent::Open);
    expect_message(&mut watch, 3).await;
    assert_eq!(server.request().await, server.request().await);
}

#[tokio::test]
async fn a_dropped_transport_is_watched_again() {
    let (mut server, _client, mut watch) =
        start(vec![ws(vec![msg(1), Step::Drop]), ws(vec![msg(2)])]).await;
    expect_message(&mut watch, 1).await;
    let (cause, wait) = resyncing(&mut watch).await;
    assert!(matches!(cause, ClientError::Transport(_)), "{cause:?}");
    assert_eq!(wait, SHORT.first);
    assert_eq!(next(&mut watch).await, WatchEvent::Open);
    expect_message(&mut watch, 2).await;
    assert_eq!(server.request().await, server.request().await);
}

#[tokio::test]
async fn a_lagged_close_is_watched_again_after_the_messages_before_it() {
    resyncs_after(Step::Close(1013, "lagged"), ClientError::Lagged).await;
}

#[tokio::test]
async fn a_normal_close_is_watched_again() {
    for end in [
        Step::Close(1000, ""),
        Step::Close(1001, ""),
        Step::CloseWithoutStatus,
    ] {
        resyncs_after(end, ClientError::ServerClosed).await;
    }
}

#[tokio::test]
async fn any_other_close_code_is_watched_again() {
    for code in [1011, 4000] {
        resyncs_after(
            Step::Close(code, "r"),
            ClientError::Closed {
                code,
                reason: "r".into(),
            },
        )
        .await;
    }
}

#[tokio::test]
async fn a_revoked_grant_is_forbidden_and_final() {
    let (mut server, client, mut watch) = start(vec![ws(vec![
        msg(1),
        text(json!({"type": "closed", "reason": "grant_revoked"})),
        Step::Close(4403, "grant_revoked"),
    ])])
    .await;
    expect_message(&mut watch, 1).await;
    assert_final(&mut watch, &client, WatchEvent::Forbidden).await;
    assert!(matches!(server.next().await, Seen::Request(..)));
    assert!(
        !server
            .drain()
            .iter()
            .any(|s| matches!(s, Seen::Request(..))),
        "it does not reconnect"
    );
}

#[tokio::test]
async fn a_removed_object_is_final() {
    for reason in ["deleted", "view_removed"] {
        let (_server, client, mut watch) = start(vec![ws(vec![
            msg(1),
            text(json!({"type": "closed", "reason": reason})),
            Step::Close(4404, reason),
        ])])
        .await;
        expect_message(&mut watch, 1).await;
        assert_final(&mut watch, &client, WatchEvent::Removed).await;
    }
}

fn renamed_frame(path: &str) -> Step {
    text(json!({"type": "closed", "reason": "renamed", "path": path}))
}

#[tokio::test]
async fn a_renamed_account_is_followed_under_its_new_name() {
    for (watched, expected, request) in [
        (
            format!("{ORDERS}?limit=1"),
            format!("{RENAMED}/orders?limit=1"),
            "/v1/ns/adapter/sim/TickBrew/sim/SIM-009/orders?limit=1",
        ),
        (
            ACCOUNT.to_owned(),
            RENAMED.to_owned(),
            "/v1/ns/adapter/sim/TickBrew/sim/SIM-009",
        ),
    ] {
        let mut server = serve(vec![
            ws(vec![
                msg(1),
                renamed_frame(RENAMED),
                Step::Close(4410, "renamed"),
            ]),
            ws(vec![msg(2), Step::Close(1013, "lagged")]),
        ])
        .await;
        let client = Arc::new(Client::new(&server.url, "t").unwrap());
        let mut watch = follow(client, &watched, Some(ACCOUNT), SHORT);
        expect_message(&mut watch, 1).await;
        assert_eq!(
            next(&mut watch).await,
            WatchEvent::Renamed {
                from: watched.clone(),
                to: expected
            }
        );
        assert_eq!(next(&mut watch).await, WatchEvent::Open);
        expect_message(&mut watch, 2).await;
        resyncing(&mut watch).await;
        server.request().await;
        assert_eq!(server.request().await, request);
        let again = server.request().await;
        assert_eq!(again, request, "it never goes back to the old name");
    }
}

#[tokio::test]
async fn a_rename_that_cannot_be_followed_is_final() {
    let unusable = [
        (Some(ACCOUNT), None),
        (None, Some(RENAMED)),
        (Some("adapter:/sim/TickBrew/sim/SIM-00"), Some(RENAMED)),
    ];
    // New names that are not canonical account names.
    let malformed = [
        "",
        "adapter:/sim/TickBrew/sim/SIM-009/",
        "adapter:/sim/TickBrew/sim",
        "adapter:/sim/TickBrew/sim/SIM-009/orders",
        "adapter:/sim//sim/SIM-009",
        "adapter:/sim/TickBrew/sim/SIM-009?limit=1",
        "/adapter/sim/TickBrew/sim/SIM-009",
    ]
    .map(|name| (Some(ACCOUNT), Some(name)));
    for (account, frame) in unusable.into_iter().chain(malformed) {
        let mut steps: Vec<Step> = frame.map(renamed_frame).into_iter().collect();
        steps.push(Step::Close(4410, "renamed"));
        let server = serve(vec![ws(steps)]).await;
        let client = Arc::new(Client::new(&server.url, "t").unwrap());
        let mut watch = follow(client.clone(), ORDERS, account, SHORT);
        let path = frame.map(str::to_owned);
        assert_final(
            &mut watch,
            &client,
            WatchEvent::Failed(ClientError::Renamed { path }),
        )
        .await;
    }
}

// Refusals.

fn refusal(status: u16, code: &str) -> Conn {
    Conn::Reply(
        status,
        json!({"error": {"code": code, "message": "m"}}).to_string(),
    )
}

#[tokio::test]
async fn a_refusal_as_forbidden_or_not_found_is_asked_again_at_the_longest_wait() {
    for (status, code) in [(403, "forbidden"), (404, "not_found")] {
        let (_server, _client, mut watch) = start(vec![
            refusal(status, code),
            refusal(status, code),
            ws(vec![msg(1)]),
        ])
        .await;
        for _ in 0..2 {
            match next(&mut watch).await {
                WatchEvent::NotAvailable { cause, wait } => {
                    assert_eq!(
                        cause,
                        ClientError::from_status(
                            status,
                            json!({"error": {"code": code, "message": "m"}})
                                .to_string()
                                .as_bytes()
                        )
                    );
                    assert_eq!(wait, SHORT.longest);
                }
                other => panic!("expected not available, got {other:?}"),
            }
        }
        assert_eq!(next(&mut watch).await, WatchEvent::Open);
        expect_message(&mut watch, 1).await;
    }
}

#[tokio::test(start_paused = true)]
async fn after_403_and_404_the_longest_wait_is_really_waited() {
    let refused = |status| Open::Refused(ClientError::from_status(status, b""));
    let (script, client) = memory(vec![
        refused(403),
        refused(404),
        Open::Stream(vec![Item::Text(message(1).to_string())]),
    ]);
    let (_client, mut watch) = watch_of(client, Waits::default());
    while !matches!(eventually(&mut watch).await, WatchEvent::Message(_)) {}
    assert_eq!(gaps(&script), [10_000, 10_000]);
}

#[tokio::test]
async fn an_answer_that_asking_again_cannot_change_is_final() {
    for (conn, check) in [
        (
            refusal(401, "unauthenticated"),
            (|e: &ClientError| matches!(e, ClientError::Unauthenticated(_)))
                as fn(&ClientError) -> bool,
        ),
        (refusal(400, "invalid"), |e| {
            matches!(e, ClientError::Http { status: 400, .. })
        }),
        (Conn::Ws(None, vec![]), |e| {
            *e == ClientError::SubprotocolNotSelected
        }),
        (ws(vec![Step::Text("not json".into())]), |e| {
            matches!(e, ClientError::Decode(_))
        }),
    ] {
        let (_server, client, mut watch) = start(vec![conn]).await;
        match next(&mut watch).await {
            WatchEvent::Failed(error) => assert!(check(&error), "{error:?}"),
            other => panic!("expected a failure, got {other:?}"),
        }
        assert_eq!(within(watch.next()).await, None);
        ended(&client).await;
    }
}

#[tokio::test]
async fn a_frame_that_is_not_json_ends_after_the_messages_before_it() {
    let (_server, _client, mut watch) = start(vec![ws(vec![msg(1), Step::Text("{".into())])]).await;
    expect_message(&mut watch, 1).await;
    assert!(matches!(
        next(&mut watch).await,
        WatchEvent::Failed(ClientError::Decode(_))
    ));
}

#[tokio::test]
async fn any_other_refusal_is_as_a_transport_drop() {
    for conn in [
        refusal(503, "engine_unavailable"),
        refusal(500, "boom"),
        Conn::Drop,
    ] {
        let (_server, _client, mut watch) = start(vec![conn, ws(vec![msg(1)])]).await;
        let (cause, wait) = resyncing(&mut watch).await;
        assert!(
            matches!(
                cause,
                ClientError::Unavailable(_)
                    | ClientError::Http { status: 500, .. }
                    | ClientError::Transport(_)
            ),
            "{cause:?}"
        );
        assert_eq!(wait, SHORT.first);
        assert_eq!(next(&mut watch).await, WatchEvent::Open);
        expect_message(&mut watch, 1).await;
    }
}

#[tokio::test]
async fn no_connection_is_as_a_transport_drop_and_the_token_is_not_told() {
    let (_port, url) = fake::refusing();
    let (_client, mut watch) = watch_of(Client::new(&url, "secret-token").unwrap(), SHORT);
    for wait in [SHORT.first, SHORT.first * 2] {
        let event = next(&mut watch).await;
        assert!(!format!("{event:?}").contains("secret-token"), "{event:?}");
        match event {
            WatchEvent::Resyncing { cause, wait: w } => {
                assert!(matches!(cause, ClientError::Connect(_)), "{cause:?}");
                assert_eq!(w, wait);
            }
            other => panic!("expected resyncing, got {other:?}"),
        }
    }
}

// A transport in memory, so that a paused clock measures exactly.

#[derive(Clone)]
enum Item {
    Text(String),
    Fail(ClientError),
    /// Messages without an end.
    Flood,
}

enum Open {
    Refused(ClientError),
    Stream(Vec<Item>),
    Never,
}

#[derive(Default)]
struct Script {
    opens: Mutex<VecDeque<Open>>,
    opened_at: Mutex<Vec<Instant>>,
    pulled: AtomicUsize,
    closed: AtomicUsize,
}

struct Memory(Arc<Script>);

struct MemoryStream {
    items: VecDeque<Item>,
    script: Arc<Script>,
}

impl Drop for MemoryStream {
    fn drop(&mut self) {
        self.script.closed.fetch_add(1, Ordering::SeqCst);
    }
}

impl Transport for Memory {
    type Stream = MemoryStream;

    async fn get(&self, _: &Target<'_>) -> Result<HttpReply, ClientError> {
        std::future::pending().await
    }

    async fn open(&self, _: &Target<'_>) -> Result<MemoryStream, ClientError> {
        self.0.opened_at.lock().unwrap().push(Instant::now());
        let next = self.0.opens.lock().unwrap().pop_front();
        match next {
            Some(Open::Refused(error)) => Err(error),
            Some(Open::Stream(items)) => Ok(MemoryStream {
                items: items.into(),
                script: self.0.clone(),
            }),
            Some(Open::Never) | None => std::future::pending().await,
        }
    }
}

impl MessageStream for MemoryStream {
    async fn next_text(&mut self) -> Result<Option<String>, ClientError> {
        match self.items.front().cloned() {
            None => std::future::pending().await,
            Some(Item::Flood) => {
                let n = self.script.pulled.fetch_add(1, Ordering::SeqCst);
                Ok(Some(message(n as u64).to_string()))
            }
            Some(Item::Text(t)) => {
                self.items.pop_front();
                Ok(Some(t))
            }
            Some(Item::Fail(e)) => Err(e),
        }
    }
}

fn memory(opens: Vec<Open>) -> (Arc<Script>, Client<Memory>) {
    let script = Arc::new(Script {
        opens: Mutex::new(opens.into()),
        ..Script::default()
    });
    let client = Client::with_transport("http://127.0.0.1:1", "t", Memory(script.clone())).unwrap();
    (script, client)
}

/// `next` under a paused clock, where the waits are longer than the bound of real time.
async fn eventually(watch: &mut Follow) -> WatchEvent {
    tokio::time::timeout(Duration::from_secs(60), watch.next())
        .await
        .expect("the wait is bounded")
        .expect("the watch goes on")
}

fn gaps(script: &Script) -> Vec<u64> {
    let at = script.opened_at.lock().unwrap();
    at.windows(2)
        .map(|w| (w[1] - w[0]).as_millis() as u64)
        .collect()
}

#[tokio::test(start_paused = true)]
async fn the_wait_doubles_up_to_ten_seconds_and_starts_again_after_a_message() {
    let refused = || Open::Refused(ClientError::Connect("no".into()));
    let ends = |mut items: Vec<Item>| {
        items.push(Item::Fail(ClientError::Lagged));
        Open::Stream(items)
    };
    let mut opens: Vec<Open> = (0..7).map(|_| refused()).collect();
    // A stream that opens and closes without a message does not start the wait again.
    opens.extend([
        ends(vec![]),
        ends(vec![Item::Text(message(1).to_string())]),
        refused(),
        ends(vec![]),
    ]);
    let (script, client) = memory(opens);
    let (_client, mut watch) = watch_of(client, Waits::default());
    let mut waits = Vec::new();
    while waits.len() < 11 {
        if let WatchEvent::Resyncing { wait, .. } = eventually(&mut watch).await {
            waits.push(wait.as_millis() as u64);
        }
    }
    let expected = [
        250, 500, 1000, 2000, 4000, 8000, 10_000, 10_000, 250, 500, 1000,
    ];
    assert_eq!(waits, expected);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(gaps(&script), expected, "the waits are really waited");
}

#[tokio::test(start_paused = true)]
async fn a_first_wait_of_zero_does_not_spin() {
    let refused = || Open::Refused(ClientError::Connect("no".into()));
    let (script, client) = memory((0..5).map(|_| refused()).collect());
    let waits = Waits {
        first: Duration::ZERO,
        longest: Duration::from_millis(5),
    };
    let (_client, mut watch) = watch_of(client, waits);
    for _ in 0..5 {
        eventually(&mut watch).await;
    }
    sleep(Duration::from_millis(20)).await;
    assert_eq!(gaps(&script), [1, 2, 4, 5, 5]);
}

#[tokio::test(start_paused = true)]
async fn a_rename_without_a_message_waits_before_it_is_followed() {
    let renames = |to: &str| {
        Open::Stream(vec![
            Item::Text(json!({"type": "closed", "reason": "renamed", "path": to}).to_string()),
            Item::Fail(ClientError::Renamed { path: None }),
        ])
    };
    let (script, client) = memory(vec![renames(RENAMED), renames(ACCOUNT), renames(RENAMED)]);
    let (_client, mut watch) = watch_of(client, Waits::default());
    let mut renamed = 0;
    while renamed < 3 {
        if matches!(eventually(&mut watch).await, WatchEvent::Renamed { .. }) {
            renamed += 1;
        }
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(gaps(&script), [250, 500, 1000]);
}

#[tokio::test(start_paused = true)]
async fn opening_and_reading_have_a_time_limit() {
    assert_eq!(ANSWER_LIMIT, Duration::from_secs(10));
    let (_, client) = memory(vec![Open::Never]);
    let limit = Duration::from_secs(60);
    for reading in [true, false] {
        let started = Instant::now();
        let result = tokio::time::timeout(limit, async {
            if reading {
                client.read(ORDERS).await.map(drop)
            } else {
                client.watch(ORDERS).await.map(drop)
            }
        })
        .await;
        assert_eq!(result, Ok(Err(ClientError::Timeout)));
        assert_eq!(started.elapsed(), ANSWER_LIMIT);
    }
}

#[tokio::test(start_paused = true)]
async fn an_open_with_no_answer_in_time_is_as_a_transport_drop() {
    let (script, client) = memory(vec![
        Open::Never,
        Open::Stream(vec![Item::Text(message(1).to_string())]),
    ]);
    let (_client, mut watch) = watch_of(client, Waits::default());
    let started = Instant::now();
    assert_eq!(
        eventually(&mut watch).await,
        WatchEvent::Resyncing {
            cause: ClientError::Timeout,
            wait: Waits::default().first
        }
    );
    assert_eq!(started.elapsed(), ANSWER_LIMIT);
    assert_eq!(next(&mut watch).await, WatchEvent::Open);
    expect_message(&mut watch, 1).await;
    assert_eq!(gaps(&script), [10_250]);
}

// Delivery and the consumer.

#[tokio::test(start_paused = true)]
async fn a_slow_consumer_holds_the_supervisor_and_loses_nothing() {
    let (script, client) = memory(vec![Open::Stream(vec![Item::Flood])]);
    let (client, mut watch) = watch_of(client, SHORT);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let held = script.pulled.load(Ordering::SeqCst);
    assert!((1..=65).contains(&held), "delivery is bounded: {held}");
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert_eq!(script.pulled.load(Ordering::SeqCst), held);
    for n in 0..500 {
        expect_message(&mut watch, n).await;
    }
    // The consumer goes away while a delivery is blocked.
    tokio::time::sleep(Duration::from_secs(1)).await;
    drop(watch);
    ended(&client).await;
    assert_eq!(script.closed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_consumer_that_goes_away_closes_the_socket() {
    let (mut server, client, mut watch) = start(vec![ws(vec![msg(1)])]).await;
    expect_message(&mut watch, 1).await;
    drop(watch);
    server.request().await;
    assert_eq!(server.next().await, Seen::Gone);
    ended(&client).await;
}

#[tokio::test]
async fn a_consumer_that_goes_away_during_a_connect_closes_the_socket() {
    let (mut server, client, watch) = start(vec![Conn::Hang]).await;
    server.request().await;
    drop(watch);
    assert_eq!(server.next().await, Seen::Gone);
    ended(&client).await;
}

#[tokio::test]
async fn a_consumer_that_goes_away_during_a_wait_ends_the_task() {
    let server = serve(vec![refusal(503, "engine_unavailable")]).await;
    let minute = Waits {
        first: Duration::from_secs(60),
        longest: Duration::from_secs(60),
    };
    let (client, mut watch) = watch_of(Client::new(&server.url, "t").unwrap(), minute);
    resyncing(&mut watch).await;
    drop(watch);
    ended(&client).await;
}

// Liveness.

const PING_AFTER: Duration = Duration::from_millis(100);
const SILENCE: Duration = Duration::from_secs(1);

fn pinging(url: &str, ping_after: Duration, silence_limit: Duration) -> Client {
    let transport = TokioTransport {
        ping_after,
        silence_limit,
    };
    Client::with_transport(url, "t", transport).unwrap()
}

#[test]
fn the_native_transport_pings_after_5_s_and_gives_up_after_15_s() {
    let transport = TokioTransport::default();
    assert_eq!(transport.ping_after, Duration::from_secs(5));
    assert_eq!(transport.silence_limit, Duration::from_secs(15));
}

#[tokio::test]
async fn a_silent_stream_that_answers_pings_stays_open() {
    let mut server = serve(vec![ws(vec![msg(1)])]).await;
    let (_client, mut watch) = watch_of(pinging(&server.url, PING_AFTER, SILENCE), SHORT);
    expect_message(&mut watch, 1).await;
    let started = Instant::now();
    server.request().await;
    let mut pings = 0;
    // Three times the silence limit of pongs.
    while started.elapsed() < SILENCE * 3 {
        assert_eq!(server.next().await, Seen::Ping);
        pings += 1;
    }
    assert!(pings >= 3);
    assert!(
        tokio::time::timeout(Duration::from_millis(1), watch.next())
            .await
            .is_err(),
        "no event: the stream was never dropped"
    );
}

#[tokio::test]
async fn a_stream_without_any_frame_is_dropped() {
    let server = serve(vec![ws(vec![msg(1), Step::Mute]), ws(vec![msg(2)])]).await;
    // Taken before the watch exists: the silence cannot start earlier, so no delay of a task can shorten it.
    let started = Instant::now();
    let (_client, mut watch) = watch_of(pinging(&server.url, PING_AFTER, SILENCE), SHORT);
    expect_message(&mut watch, 1).await;
    let (cause, _) = resyncing(&mut watch).await;
    assert!(matches!(cause, ClientError::Transport(_)), "{cause:?}");
    assert!(started.elapsed() >= SILENCE);
    assert_eq!(next(&mut watch).await, WatchEvent::Open);
    expect_message(&mut watch, 2).await;
}

#[tokio::test]
async fn a_ping_time_not_below_the_silence_limit_does_not_drop_a_live_link() {
    let limit = Duration::from_secs(2);
    let mut server = serve(vec![ws(vec![msg(1)])]).await;
    let (_client, mut watch) = watch_of(pinging(&server.url, limit, limit), SHORT);
    expect_message(&mut watch, 1).await;
    server.request().await;
    // The second ping comes only if the pong to the first one arrived in time.
    for _ in 0..2 {
        assert_eq!(server.next().await, Seen::Ping);
    }
    let quiet = timeout(Duration::from_millis(1), watch.next()).await;
    assert!(quiet.is_err(), "the stream was dropped: {quiet:?}");
}

#[tokio::test]
async fn a_next_text_cancelled_while_it_pings_pings_again() {
    let mut server = serve(vec![ws(vec![msg(1)])]).await;
    let transport = TokioTransport {
        ping_after: PING_AFTER,
        silence_limit: SILENCE,
    };
    let target = Target {
        authority: server.url.strip_prefix("http://").unwrap(),
        path: "/v1/ns/x",
        token: "t",
    };
    let mut stream = within(transport.open(&target)).await.unwrap();
    let first = within(stream.next_text()).await;
    assert_eq!(first, Ok(Some(message(1).to_string())));
    // The silence starts, and a ping becomes due while nobody is waiting.
    assert!(timeout(PING_AFTER / 2, stream.next_text()).await.is_err());
    sleep(PING_AFTER * 2).await;
    // With one unit left of the 128 that tokio gives a task per poll, the elapsed timer takes it and the write of the
    // ping has to wait: the call is dropped there.
    tokio::task::yield_now().await;
    for _ in 0..127 {
        tokio::task::consume_budget().await;
    }
    {
        let mut call = pin!(stream.next_text());
        let polled = poll_fn(|cx| Poll::Ready(call.as_mut().poll(cx))).await;
        assert!(polled.is_pending(), "{polled:?}");
    }
    sleep(Duration::from_millis(50)).await;
    assert!(!server.drain().contains(&Seen::Ping), "no ping was sent");
    tokio::select! {
        end = stream.next_text() => panic!("a live link was dropped: {end:?}"),
        () = async { while server.next().await != Seen::Ping {} } => {}
    }
    assert!(timeout(SILENCE * 2, stream.next_text()).await.is_err());
}

#[tokio::test(start_paused = true)]
async fn a_stream_with_traffic_is_not_pinged() {
    let gate = Arc::new(Notify::new());
    let mut steps = Vec::new();
    for n in 0..30 {
        steps.extend([Step::Gate(gate.clone()), msg(n)]);
    }
    steps.push(Step::Close(1013, "lagged"));
    let mut server = serve(vec![ws(steps), Conn::Hang]).await;
    let quiet = Duration::from_millis(400);
    let (_client, mut watch) = watch_of(pinging(&server.url, quiet, quiet * 3), SHORT);
    // While this blocking task runs, only `advance` moves the paused clock. It gives up after `BOUND` of real time, so
    // that the bounded waits of a stuck test still end.
    let (_hold, held) = std::sync::mpsc::channel::<()>();
    tokio::task::spawn_blocking(move || held.recv_timeout(BOUND));
    // Seven times `quiet` of traffic in all, never more than a quarter of it between two messages.
    for n in 0..30 {
        advance(quiet / 4).await;
        gate.notify_one();
        expect_message(&mut watch, n).await;
    }
    resyncing(&mut watch).await;
    // All that the server saw of this connection.
    let mut seen = Vec::new();
    while seen.last() != Some(&Seen::Gone) {
        seen.push(server.next().await);
    }
    assert!(!seen.contains(&Seen::Ping), "{seen:?}");
}

#[tokio::test]
async fn a_slow_consumer_is_not_taken_for_a_dead_link() {
    // One taken, 64 held and one waiting for room: after the stall nothing is left to read.
    let steps = (0..66).map(msg).collect();
    let server = serve(vec![ws(steps)]).await;
    let (_client, mut watch) = watch_of(pinging(&server.url, PING_AFTER, SILENCE), SHORT);
    expect_message(&mut watch, 0).await;
    sleep(SILENCE * 2).await;
    for n in 1..66 {
        expect_message(&mut watch, n).await;
    }
    // The supervisor now waits on an empty socket.
    let quiet = timeout(PING_AFTER * 3, watch.next()).await;
    assert!(quiet.is_err(), "the stall counted as silence: {quiet:?}");
}
