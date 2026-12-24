mod common;

use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::task::Poll;
use std::time::{Duration, Instant};

use common::*;
use tickbrew_ctrader::credentials::Credentials;
use tickbrew_ctrader::framing::wrap;
use tickbrew_ctrader::pb::*;
use tickbrew_ctrader::session::{
    ConnState, Session, SessionConfig, SessionError, SessionEvent, SpotFeed, UnknownReason,
    next_backoff,
};
use tokio::sync::{broadcast, mpsc};

const T_NEW_ORDER: u32 = P::ProtoOaNewOrderReq as u32;

fn cfg(s: &Server) -> SessionConfig {
    SessionConfig {
        request_timeout: Duration::from_millis(400),
        backoff_initial: Duration::from_millis(50),
        backoff_max: Duration::from_millis(200),
        ..SessionConfig::new(s.url.clone(), 1)
    }
}

async fn connect(s: &Server) -> Session {
    let dir = scratch();
    Session::connect(cfg(s), creds(&dir)).await.unwrap()
}

/// Waits for the first event accepted by `pick`, failing after three seconds.
async fn wait_for<T>(
    rx: &mut broadcast::Receiver<SessionEvent>,
    mut pick: impl FnMut(&SessionEvent) -> Option<T>,
) -> T {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let e = rx.recv().await.expect("event channel");
            if let Some(v) = pick(&e) {
                return v;
            }
        }
    })
    .await
    .expect("timed out waiting for an event")
}

/// Waits until `done` holds, failing after three seconds.
async fn wait_until(mut done: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("timed out waiting for the server");
}

/// Polls a request until it has been handed to the connection task and waits for its answer. A request first
/// waits on the rate limiter's timer, due at once here: a later, longer timer cannot fire before it, so the
/// poll after the sleep hands the request over.
async fn hand_over<F: Future>(mut request: Pin<&mut F>) {
    for _ in 0..2 {
        assert!(
            poll_fn(|cx| Poll::Ready(request.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

// S3: application auth, account list, demo guard, account auth, in that order.
#[tokio::test]
async fn startup_runs_in_order_and_carries_the_credentials() {
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    assert_eq!(session.state(), ConnState::Connected);
    assert_eq!(
        s.types_on(0),
        vec![
            P::ProtoOaApplicationAuthReq as u32,
            P::ProtoOaGetAccountsByAccessTokenReq as u32,
            P::ProtoOaAccountAuthReq as u32
        ]
    );
    let app: Vec<ProtoOaApplicationAuthReq> = s.requests(P::ProtoOaApplicationAuthReq);
    assert_eq!(
        (app[0].client_id.as_str(), app[0].client_secret.as_str()),
        ("CID-SECRET", "CSEC-SECRET")
    );
    let list: Vec<ProtoOaGetAccountListByAccessTokenReq> =
        s.requests(P::ProtoOaGetAccountsByAccessTokenReq);
    assert_eq!(list[0].access_token, "ACC-SECRET");
    let auth: Vec<ProtoOaAccountAuthReq> = s.requests(P::ProtoOaAccountAuthReq);
    assert_eq!(
        (
            auth[0].ctid_trader_account_id,
            auth[0].access_token.as_str()
        ),
        (1, "ACC-SECRET")
    );
    assert!(
        s.log
            .lock()
            .unwrap()
            .iter()
            .all(|(_, m)| m.client_msg_id.is_some())
    );
}

// S3: correlation by clientMsgId, two concurrent requests answered out of order.
#[tokio::test]
async fn concurrent_requests_resolve_by_client_msg_id_out_of_order() {
    let s = spawn(Script {
        delay: vec![(P::ProtoOaSymbolsListReq as u32, Duration::from_millis(300))],
        ..Script::default()
    })
    .await;
    let session = connect(&s).await;
    let t0 = Instant::now();
    let (symbols, trader) = tokio::join!(
        async {
            let r = session.symbols_list().await;
            (r, t0.elapsed())
        },
        async {
            let r = session.trader().await;
            (r, t0.elapsed())
        }
    );
    let (symbols, symbols_at) = symbols;
    let (trader, trader_at) = trader;
    assert_eq!(
        symbols.unwrap().symbol[0].symbol_name.as_deref(),
        Some("EURUSD")
    );
    assert_eq!(trader.unwrap().trader.balance, 12_345);
    assert!(
        trader_at < symbols_at,
        "the later request was answered first: {trader_at:?} vs {symbols_at:?}"
    );
}

// S3: a request whose answer never arrives is an unknown outcome and is never resent.
#[tokio::test]
async fn a_timeout_is_an_unknown_outcome_and_is_never_resent() {
    let s = spawn(Script {
        silent: vec![P::ProtoOaReconcileReq as u32],
        ..Script::default()
    })
    .await;
    let session = connect(&s).await;
    let e = session.reconcile().await.unwrap_err();
    let SessionError::UnknownOutcome {
        client_msg_id,
        reason,
    } = e
    else {
        panic!("{e:?}")
    };
    assert_eq!(reason, UnknownReason::Timeout);
    assert!(!client_msg_id.is_empty());
    tokio::time::sleep(Duration::from_millis(900)).await;
    assert_eq!(s.count(P::ProtoOaReconcileReq as u32), 1);
    // The session is still usable.
    assert_eq!(session.trader().await.unwrap().trader.balance, 12_345);
}

// S3: a connection lost after the write is an unknown outcome too, and nothing is resent after reconnecting.
#[tokio::test]
async fn a_request_lost_with_the_connection_is_unknown_and_not_resent() {
    let s = spawn(Script {
        silent: vec![P::ProtoOaTraderReq as u32],
        ..Script::default()
    })
    .await;
    let dir = scratch();
    let session = Session::connect(
        SessionConfig {
            request_timeout: Duration::from_secs(5),
            ..cfg(&s)
        },
        creds(&dir),
    )
    .await
    .unwrap();
    let mut events = session.subscribe_events();
    let pending = tokio::spawn({
        let session = session.clone();
        async move { session.trader().await }
    });
    tokio::time::sleep(Duration::from_millis(150)).await;
    s.kick();
    let e = pending.await.unwrap().unwrap_err();
    assert!(
        matches!(
            e,
            SessionError::UnknownOutcome {
                reason: UnknownReason::ConnectionLost,
                ..
            }
        ),
        "{e:?}"
    );
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Connected).then_some(())
    })
    .await;
    assert_eq!(s.count(P::ProtoOaTraderReq as u32), 1);
}

// S3: a heartbeat every interval.
#[tokio::test]
async fn a_heartbeat_is_sent_every_interval() {
    let s = spawn(Script::default()).await;
    let dir = scratch();
    let c = SessionConfig {
        heartbeat_interval: Duration::from_millis(100),
        ..cfg(&s)
    };
    let _session = Session::connect(c, creds(&dir)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(550)).await;
    let beats = s.count(ProtoPayloadType::HeartbeatEvent as u32);
    assert!((3..=6).contains(&beats), "{beats} heartbeats");
    let log = s.log.lock().unwrap();
    let hb = log
        .iter()
        .find(|(_, m)| m.payload_type == ProtoPayloadType::HeartbeatEvent as u32)
        .unwrap();
    assert!(hb.1.client_msg_id.is_none());
}

// S2/S3: the demo guard refuses a live account, an absent isLive and an unknown id.
#[tokio::test]
async fn the_demo_guard_refuses_live_absent_and_unknown_accounts_before_account_auth() {
    type Accounts = Vec<(u64, Option<bool>)>;
    let cases: [(&str, Accounts); 5] = [
        ("live", vec![(1, Some(true))]),
        ("absent isLive", vec![(1, None)]),
        ("unknown id", vec![(2, Some(false))]),
        ("empty list", vec![]),
        (
            "duplicate entry, one live",
            vec![(1, Some(false)), (1, Some(true))],
        ),
    ];
    for (name, accounts) in cases {
        let s = spawn(Script {
            accounts,
            ..Script::default()
        })
        .await;
        let dir = scratch();
        let e = Session::connect(cfg(&s), creds(&dir))
            .await
            .err()
            .unwrap_or_else(|| panic!("{name}: connected"));
        assert!(matches!(e, SessionError::Refused(_)), "{name}: {e:?}");
        assert!(!format!("{e} {e:?}").contains("SECRET"), "{name}");
        assert_eq!(
            s.count(P::ProtoOaAccountAuthReq as u32),
            0,
            "{name}: an account was authenticated"
        );
        assert_eq!(
            s.types_on(0),
            vec![
                P::ProtoOaApplicationAuthReq as u32,
                P::ProtoOaGetAccountsByAccessTokenReq as u32
            ],
            "{name}"
        );
    }
}

// S2: a live sibling account is never authenticated; only the configured demo one is.
#[tokio::test]
async fn only_the_configured_demo_account_is_authenticated() {
    let s = spawn(Script {
        accounts: vec![(1, Some(true)), (2, Some(false))],
        ..Script::default()
    })
    .await;
    let dir = scratch();
    let _session = Session::connect(SessionConfig::new(s.url.clone(), 2), creds(&dir))
        .await
        .unwrap();
    let auth: Vec<ProtoOaAccountAuthReq> = s.requests(P::ProtoOaAccountAuthReq);
    assert_eq!(
        auth.iter()
            .map(|a| a.ctid_trader_account_id)
            .collect::<Vec<_>>(),
        vec![2]
    );
}

// S2: the URL allow-list is enforced before connecting.
#[tokio::test]
async fn disallowed_urls_are_refused_before_any_connection() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let dir = scratch();
    let urls = [
        "wss://live.ctraderapi.com:5036".to_string(),
        "ws://demo.ctraderapi.com:5035".into(),
        "wss://demo.ctraderapi.com.evil.com".into(),
        "wss://127.0.0.1:5035".into(),
        format!("ws://localhost:{port}"),
        format!("http://127.0.0.1:{port}"),
    ];
    for url in urls {
        let e = Session::connect(SessionConfig::new(url.clone(), 1), creds(&dir))
            .await
            .err()
            .unwrap_or_else(|| panic!("{url}: connected"));
        assert!(matches!(e, SessionError::BadUrl(_)), "{url}: {e:?}");
    }
    let accepted = tokio::time::timeout(Duration::from_millis(200), listener.accept()).await;
    assert!(accepted.is_err(), "a refused URL still opened a connection");
}

// S2: no request that changes trading state reaches the wire, except the order requests of the minimal order path
// and the close of a position (S13), which is sent.
#[tokio::test]
async fn trading_payloads_are_refused_before_the_wire() {
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    let refused = [
        P::ProtoOaAmendPositionSltpReq as u32,
        // The session owns authentication; callers cannot authenticate another account.
        P::ProtoOaAccountAuthReq as u32,
        P::ProtoOaApplicationAuthReq as u32,
    ];
    let msg = ProtoOaNewOrderReq {
        ctid_trader_account_id: 1,
        symbol_id: 1,
        volume: 100_000,
        ..Default::default()
    };
    for t in refused {
        let e = session.request(t, &msg).await.unwrap_err();
        assert!(matches!(e, SessionError::Refused(_)), "{t}: {e:?}");
    }
    // A later request's answer proves every earlier frame would already be in the log.
    session.trader().await.unwrap();
    let seen = s.all_types();
    for t in refused {
        let allowed = usize::from(
            t == P::ProtoOaAccountAuthReq as u32 || t == P::ProtoOaApplicationAuthReq as u32,
        );
        assert_eq!(
            seen.iter().filter(|&&x| x == t).count(),
            allowed,
            "type {t}"
        );
    }
    assert!(!seen.contains(&T_NEW_ORDER));
    // The close of a position is the one other trading request that is sent, as given.
    s.set_queue(vec![(
        P::ProtoOaClosePositionReq as u32,
        execution(ProtoOaExecutionType::OrderAccepted),
    )]);
    let close = ProtoOaClosePositionReq {
        ctid_trader_account_id: 1,
        position_id: 701,
        volume: 100_000,
        ..Default::default()
    };
    let answer = session
        .request(P::ProtoOaClosePositionReq as u32, &close)
        .await
        .unwrap();
    assert_eq!(answer.payload_type, P::ProtoOaExecutionEvent as u32);
    assert_eq!(
        s.requests::<ProtoOaClosePositionReq>(P::ProtoOaClosePositionReq),
        vec![close]
    );
    assert_eq!(s.count(P::ProtoOaAmendPositionSltpReq as u32), 0);
}

/// Waits for the first spot of the feed, failing after three seconds; connection markers are skipped.
async fn next_spot(feed: &mut mpsc::UnboundedReceiver<SpotFeed>) -> ProtoOaSpotEvent {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let SpotFeed::Spot(x) = feed.recv().await.expect("spot feed") {
                return x;
            }
        }
    })
    .await
    .expect("timed out waiting for a spot")
}

// S3: venue spots reach the subscribers' feed.
#[tokio::test]
async fn spot_events_go_to_the_spot_feed() {
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    let mut feed = session.subscribe_spot_feed();
    session.subscribe_spots(vec![1]).await.unwrap();
    let spot = next_spot(&mut feed).await;
    assert_eq!(
        (spot.symbol_id, spot.bid, spot.ask),
        (1, Some(110_000), Some(110_020))
    );
    let sub: Vec<ProtoOaSubscribeSpotsReq> = s.requests(P::ProtoOaSubscribeSpotsReq);
    assert_eq!(sub[0].symbol_id, vec![1]);
    assert_eq!(sub[0].ctid_trader_account_id, 1);
}

// S3: reconnect redoes the startup (guard included) and re-subscribes the active spots.
#[tokio::test]
async fn reconnect_authenticates_again_and_resubscribes_the_active_spots() {
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    let mut events = session.subscribe_events();
    let mut feed = session.subscribe_spot_feed();
    session.subscribe_spots(vec![1, 2]).await.unwrap();
    session.unsubscribe_spots(vec![2]).await.unwrap();
    s.kick();
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Disconnected).then_some(())
    })
    .await;
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Connected).then_some(())
    })
    .await;
    assert_eq!(session.state(), ConnState::Connected);
    assert_eq!(
        s.types_on(1),
        vec![
            P::ProtoOaApplicationAuthReq as u32,
            P::ProtoOaGetAccountsByAccessTokenReq as u32,
            P::ProtoOaAccountAuthReq as u32,
            P::ProtoOaSubscribeSpotsReq as u32,
        ]
    );
    let sub: Vec<ProtoOaSubscribeSpotsReq> = s.requests_on(1, P::ProtoOaSubscribeSpotsReq);
    assert_eq!(sub[0].symbol_id, vec![1]);
    // Spots flow again after the re-subscription, and requests work on the new connection.
    // The feed carries the connection markers in order with the spots: the drop, then the new connection.
    let mut markers = Vec::new();
    let spot = loop {
        match feed.recv().await.expect("spot feed") {
            SpotFeed::Spot(x) if markers.last() == Some(&"connected") => break x.symbol_id,
            SpotFeed::Spot(_) => {}
            SpotFeed::Disconnected => markers.push("disconnected"),
            SpotFeed::Connected => markers.push("connected"),
        }
    };
    assert_eq!(spot, 1);
    assert_eq!(
        markers,
        ["disconnected", "connected"],
        "the drop, then the new connection"
    );
    assert_eq!(session.trader().await.unwrap().trader.balance, 12_345);
}

// S3: connected/disconnected state; requests while disconnected are refused without being sent.
#[tokio::test]
async fn disconnected_state_is_reported_and_requests_are_not_sent() {
    let s = spawn(Script::default()).await;
    let dir = scratch();
    let c = SessionConfig {
        backoff_initial: Duration::from_millis(600),
        backoff_max: Duration::from_millis(600),
        ..cfg(&s)
    };
    let session = Session::connect(c, creds(&dir)).await.unwrap();
    let mut events = session.subscribe_events();
    s.kick();
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Disconnected).then_some(())
    })
    .await;
    assert_eq!(session.state(), ConnState::Disconnected);
    let before = s.all_types().len();
    let e = session.trader().await.unwrap_err();
    assert_eq!(e, SessionError::Disconnected);
    assert_eq!(s.all_types().len(), before);
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Connected).then_some(())
    })
    .await;
    assert_eq!(session.state(), ConnState::Connected);
}

// S2: the demo guard runs again on every reconnect; a refusal ends the session without authenticating.
#[tokio::test]
async fn reconnect_runs_the_demo_guard_again_and_stops_on_a_live_account() {
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    let mut events = session.subscribe_events();
    s.set_accounts(vec![(1, Some(true))]);
    s.kick();
    let fatal = wait_for(&mut events, |e| {
        if let SessionEvent::Fatal(x) = e {
            Some(x.clone())
        } else {
            None
        }
    })
    .await;
    assert!(matches!(fatal, SessionError::Refused(_)), "{fatal:?}");
    assert_eq!(session.state(), ConnState::Closed);
    assert_eq!(
        s.requests_on::<ProtoOaAccountAuthReq>(1, P::ProtoOaAccountAuthReq)
            .len(),
        0
    );
    assert_eq!(
        s.count(P::ProtoOaAccountAuthReq as u32),
        1,
        "only the first, demo, connection authenticated"
    );
    assert_eq!(session.trader().await.unwrap_err(), SessionError::Closed);
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        s.connections(),
        2,
        "no further connection attempts after a refusal"
    );
}

// S3: historical requests are limited to 5 per second.
#[tokio::test]
async fn historical_requests_are_rate_limited() {
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    let t0 = Instant::now();
    for _ in 0..6 {
        session.deal_list(0, 1, Some(10)).await.unwrap();
    }
    let took = t0.elapsed();
    assert_eq!(s.count(P::ProtoOaDealListReq as u32), 6);
    assert!(
        took >= Duration::from_millis(1_000),
        "6 historical requests took only {took:?}"
    );
}

/// S6 F4: `release_spots` is scheduled through the rate limiter like every other request: with the window
/// full, the unsubscribe waits for the next one.
#[tokio::test]
async fn release_spots_waits_for_the_rate_limiter_like_every_other_request() {
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    session.subscribe_spots(vec![1, 2]).await.unwrap();
    let t0 = Instant::now();
    // Fill the window (50 requests per second); each one is answered, so this is quick.
    for _ in 0..tickbrew_ctrader::rate::MAX_REQUESTS_PER_SECOND {
        session.trader().await.unwrap();
    }
    session.release_spots(vec![2]).await.unwrap();
    assert!(
        t0.elapsed() >= tickbrew_ctrader::rate::WINDOW,
        "the unsubscribe was written inside a full window: {:?}",
        t0.elapsed()
    );
    // It still reached the venue exactly once.
    let unsub: Vec<ProtoOaUnsubscribeSpotsReq> = s.requests(P::ProtoOaUnsubscribeSpotsReq);
    assert_eq!(unsub.len(), 1);
    assert_eq!(unsub[0].symbol_id, vec![2]);
}

#[test]
fn backoff_doubles_up_to_the_bound() {
    let max = Duration::from_secs(30);
    let mut b = Duration::from_secs(1);
    let mut seen = vec![b];
    for _ in 0..7 {
        b = next_backoff(b, max);
        seen.push(b);
    }
    let secs: Vec<u64> = seen.iter().map(Duration::as_secs).collect();
    assert_eq!(secs, vec![1, 2, 4, 8, 16, 30, 30, 30]);
}

fn trader_req() -> ProtoOaTraderReq {
    ProtoOaTraderReq {
        ctid_trader_account_id: 1,
        ..Default::default()
    }
}

// Item 1: the generic request API is an allow-list of payload types: the read requests and the order path's.
#[tokio::test]
async fn only_read_only_payload_types_are_accepted_by_the_generic_request() {
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    for t in [
        P::ProtoOaRefreshTokenReq,
        P::ProtoOaAccountLogoutReq,
        P::ProtoOaMarginCallUpdateReq,
        P::ProtoOaGetAccountsByAccessTokenReq,
        P::ProtoOaAmendPositionSltpReq,
        P::ProtoOaAccountAuthReq,
        P::ProtoOaApplicationAuthReq,
    ] {
        let r = session.request(t as u32, &trader_req()).await;
        assert!(
            matches!(r, Err(SessionError::Refused(_))),
            "{t:?} was not refused: {r:?}"
        );
    }
    assert!(
        session
            .request(ProtoPayloadType::HeartbeatEvent as u32, &trader_req())
            .await
            .is_err()
    );
    assert!(session.request(99_999, &trader_req()).await.is_err());
    session.trader().await.unwrap();
    let seen = s.all_types();
    assert_eq!(
        seen.iter()
            .filter(|&&t| t == P::ProtoOaRefreshTokenReq as u32
                || t == P::ProtoOaAccountLogoutReq as u32)
            .count(),
        0
    );
    // Read-only types are accepted (the scripted server just does not answer some of them).
    for t in [
        P::ProtoOaOrderListReq,
        P::ProtoOaVersionReq,
        P::ProtoOaAssetClassListReq,
        P::ProtoOaSymbolCategoryReq,
    ] {
        let r = session.request(t as u32, &trader_req()).await;
        assert!(!matches!(r, Err(SessionError::Refused(_))), "{t:?} refused");
    }
}

// Item 2: a request already reported unknown is never written later.
#[tokio::test]
async fn request_reported_unknown_is_never_written_after_reconnect() {
    let s = spawn(Script::default()).await;
    let dir = scratch();
    let session = Session::connect(
        SessionConfig {
            request_timeout: Duration::from_millis(700),
            ..cfg(&s)
        },
        creds(&dir),
    )
    .await
    .unwrap();
    s.script.lock().unwrap().delay = vec![
        (
            P::ProtoOaApplicationAuthReq as u32,
            Duration::from_millis(600),
        ),
        (
            P::ProtoOaGetAccountsByAccessTokenReq as u32,
            Duration::from_millis(600),
        ),
        (P::ProtoOaAccountAuthReq as u32, Duration::from_millis(600)),
    ];
    let mut calls = vec![];
    for _ in 0..30 {
        let se = session.clone();
        calls.push(tokio::spawn(async move { se.trader().await }));
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    s.kick();
    let mut told_unknown = 0;
    for c in calls {
        if matches!(
            c.await.unwrap(),
            Err(SessionError::UnknownOutcome {
                reason: UnknownReason::Timeout,
                ..
            })
        ) {
            told_unknown += 1;
        }
    }
    tokio::time::sleep(Duration::from_secs(4)).await;
    let written = s
        .types_on(1)
        .iter()
        .filter(|&&t| t == P::ProtoOaTraderReq as u32)
        .count();
    assert_eq!(
        written, 0,
        "{told_unknown} callers were told unknown but {written} requests were written after the reconnect"
    );
}

// Item 2: a request issued during a slow establish is answered Disconnected, not queued.
#[tokio::test]
async fn requests_during_establish_are_answered_disconnected_and_not_written() {
    let s = spawn(Script::default()).await;
    let dir = scratch();
    let session = Session::connect(
        SessionConfig {
            request_timeout: Duration::from_secs(3),
            ..cfg(&s)
        },
        creds(&dir),
    )
    .await
    .unwrap();
    s.script.lock().unwrap().delay = vec![(
        P::ProtoOaApplicationAuthReq as u32,
        Duration::from_millis(500),
    )];
    let mut events = session.subscribe_events();
    s.kick();
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Disconnected).then_some(())
    })
    .await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        session.trader().await.unwrap_err(),
        SessionError::Disconnected
    );
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Connected).then_some(())
    })
    .await;
    assert_eq!(
        s.types_on(1)
            .iter()
            .filter(|&&t| t == P::ProtoOaTraderReq as u32)
            .count(),
        0
    );
}

// Item 3: credentials that do not declare the demo environment never connect.
#[tokio::test]
async fn session_rejects_non_demo_credentials_object() {
    let s = spawn(Script::default()).await;
    let creds: Credentials = toml::from_str(
        "environment = \"live\"\nclient_id = \"CID-SECRET\"\nclient_secret = \"b\"\naccess_token = \"c\"\nrefresh_token = \"d\"\n",
    )
    .unwrap();
    let e = Session::connect(cfg(&s), creds)
        .await
        .err()
        .expect("connected");
    assert!(matches!(e, SessionError::Refused(_)), "{e:?}");
    assert!(!format!("{e} {e:?}").contains("SECRET"));
    assert_eq!(s.connections(), 0, "a connection was opened");
}

// Item 4: every spot subscription asks for the server timestamp, also after a reconnect.
#[tokio::test]
async fn spot_subscriptions_request_the_server_timestamp() {
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    let mut events = session.subscribe_events();
    let mut feed = session.subscribe_spot_feed();
    session.subscribe_spots(vec![1]).await.unwrap();
    let spot = next_spot(&mut feed).await;
    assert_eq!(spot.timestamp, Some(1_700_000_000_000));
    s.kick();
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Connected).then_some(())
    })
    .await;
    let sub: Vec<ProtoOaSubscribeSpotsReq> = s.requests(P::ProtoOaSubscribeSpotsReq);
    assert_eq!(sub.len(), 2);
    assert!(
        sub.iter()
            .all(|r| r.subscribe_to_spot_timestamp == Some(true)),
        "{sub:?}"
    );
}

// Item 5: a subscribe whose answer arrives after the caller gave up still counts; the choice is documented here.
#[tokio::test]
async fn a_late_subscribe_answer_still_registers_the_subscription() {
    let s = spawn(Script {
        delay: vec![(
            P::ProtoOaSubscribeSpotsReq as u32,
            Duration::from_millis(600),
        )],
        ..Script::default()
    })
    .await;
    let session = connect(&s).await;
    let mut events = session.subscribe_events();
    let e = session.subscribe_spots(vec![7]).await.unwrap_err();
    assert!(
        matches!(
            e,
            SessionError::UnknownOutcome {
                reason: UnknownReason::Timeout,
                ..
            }
        ),
        "{e:?}"
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    s.script.lock().unwrap().delay.clear();
    s.kick();
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Connected).then_some(())
    })
    .await;
    let sub: Vec<ProtoOaSubscribeSpotsReq> = s.requests_on(1, P::ProtoOaSubscribeSpotsReq);
    assert_eq!(sub.len(), 1);
    assert_eq!(sub[0].symbol_id, vec![7]);
    assert_eq!(
        s.count(P::ProtoOaSubscribeSpotsReq as u32),
        2,
        "the original request was never resent"
    );
}

// Item 5: a subscribe lost with the connection is unknown and is not assumed active.
#[tokio::test]
async fn a_subscribe_lost_with_the_connection_is_not_resubscribed() {
    let s = spawn(Script {
        silent: vec![P::ProtoOaSubscribeSpotsReq as u32],
        ..Script::default()
    })
    .await;
    let dir = scratch();
    let session = Session::connect(
        SessionConfig {
            request_timeout: Duration::from_secs(5),
            ..cfg(&s)
        },
        creds(&dir),
    )
    .await
    .unwrap();
    let mut events = session.subscribe_events();
    let pending = tokio::spawn({
        let session = session.clone();
        async move { session.subscribe_spots(vec![7]).await }
    });
    tokio::time::sleep(Duration::from_millis(150)).await;
    s.kick();
    assert!(matches!(
        pending.await.unwrap(),
        Err(SessionError::UnknownOutcome {
            reason: UnknownReason::ConnectionLost,
            ..
        })
    ));
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Connected).then_some(())
    })
    .await;
    assert_eq!(
        s.types_on(1),
        vec![
            P::ProtoOaApplicationAuthReq as u32,
            P::ProtoOaGetAccountsByAccessTokenReq as u32,
            P::ProtoOaAccountAuthReq as u32
        ]
    );
}

fn msg_of<M: prost::Message>(t: P, m: &M, id: Option<&str>) -> ProtoMessage {
    wrap(t as u32, m, id.map(str::to_string))
}

// Item 6: token-bearing responses never become events, and unclassified events do not print payloads.
#[tokio::test]
async fn token_bearing_messages_are_never_published_as_events() {
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    let mut events = session.subscribe_events();
    let list = ProtoOaGetAccountListByAccessTokenRes {
        access_token: "LEAKED-TOKEN".into(),
        ..Default::default()
    };
    s.push(msg_of(P::ProtoOaGetAccountsByAccessTokenRes, &list, None));
    let refresh = ProtoOaRefreshTokenRes {
        access_token: "LEAKED-TOKEN".into(),
        token_type: "bearer".into(),
        expires_in: 1,
        refresh_token: "LEAKED-REFRESH".into(),
        ..Default::default()
    };
    s.push(msg_of(P::ProtoOaRefreshTokenRes, &refresh, None));
    let other = ProtoOaAccountDisconnectEvent {
        ctid_trader_account_id: 1,
        ..Default::default()
    };
    s.push(msg_of(P::ProtoOaAccountDisconnectEvent, &other, None));
    let seen = wait_for(&mut events, |e| Some(e.clone())).await;
    // The first event is the unrelated one: the token-bearing ones were dropped.
    assert!(matches!(seen, SessionEvent::Other(_)), "{seen:?}");
    let shown = format!("{seen:?}");
    assert!(!shown.contains("LEAKED"), "{shown}");
}

// Item 9: a malformed uncorrelated error is a non-fatal event.
#[tokio::test]
async fn a_malformed_uncorrelated_error_is_not_fatal() {
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    let mut events = session.subscribe_events();
    let mut bad = msg_of(P::ProtoOaErrorRes, &ProtoOaErrorRes::default(), None);
    bad.payload = Some(vec![0xff]);
    s.push(bad);
    let seen = wait_for(&mut events, |e| Some(e.clone())).await;
    assert!(matches!(seen, SessionEvent::Remote { .. }), "{seen:?}");
    assert_eq!(session.state(), ConnState::Connected);
    assert_eq!(session.trader().await.unwrap().trader.balance, 12_345);
}

// Item 10: an uncorrelated error or token invalidation during the handshake ends it at once.
#[tokio::test]
async fn an_uncorrelated_error_during_the_handshake_fails_fast() {
    let err = ProtoOaErrorRes {
        error_code: "CH_CLIENT_AUTH_FAILURE".into(),
        ..Default::default()
    };
    let invalidated = ProtoOaAccountsTokenInvalidatedEvent {
        ctid_trader_account_ids: vec![1],
        reason: Some("expired".into()),
        ..Default::default()
    };
    for m in [
        msg_of(P::ProtoOaErrorRes, &err, None),
        msg_of(P::ProtoOaAccountsTokenInvalidatedEvent, &invalidated, None),
    ] {
        let s = spawn(Script {
            replace: vec![(P::ProtoOaApplicationAuthReq as u32, m)],
            ..Script::default()
        })
        .await;
        let dir = scratch();
        let t0 = Instant::now();
        let c = SessionConfig {
            request_timeout: Duration::from_secs(5),
            ..cfg(&s)
        };
        let e = Session::connect(c, creds(&dir))
            .await
            .err()
            .expect("connected");
        assert!(
            matches!(
                e,
                SessionError::Remote { .. } | SessionError::TokenInvalidated(_)
            ),
            "{e:?}"
        );
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "took {:?}",
            t0.elapsed()
        );
    }
}

// Item 11: configuration is validated.
#[tokio::test]
async fn invalid_configuration_is_refused_or_clamped() {
    let s = spawn(Script::default()).await;
    let dir = scratch();
    let e = Session::connect(
        SessionConfig {
            heartbeat_interval: Duration::ZERO,
            ..cfg(&s)
        },
        creds(&dir),
    )
    .await
    .err()
    .expect("connected");
    assert!(matches!(e, SessionError::Refused(_)), "{e:?}");
    // initial above max is clamped; zero never stays zero
    let c = SessionConfig {
        backoff_initial: Duration::from_secs(30),
        backoff_max: Duration::from_millis(100),
        ..cfg(&s)
    };
    let session = Session::connect(c, creds(&dir)).await.unwrap();
    let mut events = session.subscribe_events();
    s.kick();
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Connected).then_some(())
    })
    .await;
    let c = SessionConfig {
        backoff_initial: Duration::ZERO,
        backoff_max: Duration::ZERO,
        ..cfg(&s)
    };
    let session = Session::connect(c, creds(&dir)).await.unwrap();
    assert_eq!(session.state(), ConnState::Connected);
    assert!(next_backoff(Duration::ZERO, Duration::from_secs(1)) > Duration::ZERO);
}

// Item 12: ALREADY_SUBSCRIBED on a re-subscribe is success; other errors end the session.
#[tokio::test]
async fn already_subscribed_on_resubscribe_is_success_and_other_errors_are_fatal() {
    for (code, survives) in [("ALREADY_SUBSCRIBED", true), ("SOMETHING_ELSE", false)] {
        let s = spawn(Script::default()).await;
        let session = connect(&s).await;
        let mut events = session.subscribe_events();
        session.subscribe_spots(vec![1]).await.unwrap();
        let err = ProtoOaErrorRes {
            error_code: code.into(),
            ..Default::default()
        };
        s.set_replace(vec![(
            P::ProtoOaSubscribeSpotsReq as u32,
            msg_of(P::ProtoOaErrorRes, &err, Some("")),
        )]);
        s.kick();
        if survives {
            wait_for(&mut events, |e| {
                matches!(e, SessionEvent::Connected).then_some(())
            })
            .await;
            assert_eq!(session.state(), ConnState::Connected);
        } else {
            wait_for(&mut events, |e| {
                matches!(e, SessionEvent::Fatal(_)).then_some(())
            })
            .await;
            assert_eq!(session.state(), ConnState::Closed);
        }
    }
}

/// The spots subscribed on connection `conn` after replaying its subscribes and unsubscribes in order.
fn net_subscribed(s: &Server, conn: usize) -> std::collections::BTreeSet<i64> {
    let mut set = std::collections::BTreeSet::new();
    let log = s.log.lock().unwrap();
    for (c, m) in log.iter().filter(|(c, _)| *c == conn) {
        let _ = c;
        if m.payload_type == P::ProtoOaSubscribeSpotsReq as u32 {
            set.extend(
                <ProtoOaSubscribeSpotsReq as prost::Message>::decode(m.payload.as_deref().unwrap())
                    .unwrap()
                    .symbol_id,
            );
        } else if m.payload_type == P::ProtoOaUnsubscribeSpotsReq as u32 {
            for id in <ProtoOaUnsubscribeSpotsReq as prost::Message>::decode(
                m.payload.as_deref().unwrap(),
            )
            .unwrap()
            .symbol_id
            {
                set.remove(&id);
            }
        }
    }
    set
}

async fn slow_reconnect_session(s: &Server) -> Session {
    let dir = scratch();
    let c = SessionConfig {
        backoff_initial: Duration::from_millis(600),
        backoff_max: Duration::from_millis(600),
        request_timeout: Duration::from_secs(3),
        ..cfg(s)
    };
    Session::connect(c, creds(&dir)).await.unwrap()
}

// T3 item 4: releasing spots is one operation that works in every connection state.
#[tokio::test]
async fn releasing_spots_while_serving_unsubscribes_on_the_wire_and_survives_a_reconnect() {
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    let mut events = session.subscribe_events();
    session.subscribe_spots(vec![1, 2]).await.unwrap();
    session.release_spots(vec![2]).await.unwrap();
    let unsub: Vec<ProtoOaUnsubscribeSpotsReq> = s.requests_on(0, P::ProtoOaUnsubscribeSpotsReq);
    assert_eq!(unsub.len(), 1);
    assert_eq!(unsub[0].symbol_id, vec![2]);
    s.kick();
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Connected).then_some(())
    })
    .await;
    assert_eq!(
        net_subscribed(&s, 1),
        [1].into(),
        "the released symbol is not re-subscribed, the other is not lost"
    );
    assert_eq!(s.count(P::ProtoOaUnsubscribeSpotsReq as u32), 1);
}

#[tokio::test]
async fn releasing_spots_during_backoff_drops_them_from_the_resubscription_without_writing() {
    let s = spawn(Script::default()).await;
    let session = slow_reconnect_session(&s).await;
    let mut events = session.subscribe_events();
    session.subscribe_spots(vec![1, 2]).await.unwrap();
    s.kick();
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Disconnected).then_some(())
    })
    .await;
    session.release_spots(vec![2]).await.unwrap();
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Connected).then_some(())
    })
    .await;
    assert_eq!(net_subscribed(&s, 1), [1].into());
    assert_eq!(
        s.count(P::ProtoOaUnsubscribeSpotsReq as u32),
        0,
        "the venue held nothing: no unsubscribe is written"
    );
}

#[tokio::test]
async fn releasing_spots_during_the_handshake_never_leaves_them_subscribed() {
    let s = spawn(Script::default()).await;
    let session = slow_reconnect_session(&s).await;
    let mut events = session.subscribe_events();
    session.subscribe_spots(vec![1, 2]).await.unwrap();
    // The account authentication of the next connection is slow: the release lands mid-handshake.
    s.script.lock().unwrap().delay =
        vec![(P::ProtoOaAccountAuthReq as u32, Duration::from_millis(500))];
    s.kick();
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Disconnected).then_some(())
    })
    .await;
    let deadline = Instant::now() + Duration::from_secs(5);
    while !s.types_on(1).contains(&(P::ProtoOaAccountAuthReq as u32)) {
        assert!(Instant::now() < deadline, "the handshake never started");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    session.release_spots(vec![2]).await.unwrap();
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Connected).then_some(())
    })
    .await;
    assert_eq!(
        net_subscribed(&s, 1),
        [1].into(),
        "released during the handshake: not subscribed once connected"
    );
    // And the next reconnect does not bring it back either.
    s.script.lock().unwrap().delay = vec![];
    s.kick();
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Disconnected).then_some(())
    })
    .await;
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Connected).then_some(())
    })
    .await;
    assert_eq!(net_subscribed(&s, 2), [1].into());
}

#[tokio::test]
async fn releasing_spots_across_the_disconnected_to_connected_transition_never_loses_or_revives_a_symbol()
 {
    for round in 0..4u64 {
        let s = spawn(Script::default()).await;
        let dir = scratch();
        let c = SessionConfig {
            backoff_initial: Duration::from_millis(20),
            backoff_max: Duration::from_millis(20),
            ..cfg(&s)
        };
        let session = Session::connect(c, creds(&dir)).await.unwrap();
        let mut events = session.subscribe_events();
        session.subscribe_spots(vec![1, 2]).await.unwrap();
        s.kick();
        tokio::time::sleep(Duration::from_millis(round * 12)).await;
        // Whatever state the session is in, the outcome of the release may be an error, never a revival.
        let _ = session.release_spots(vec![2]).await;
        if session.state() != ConnState::Connected {
            wait_for(&mut events, |e| {
                matches!(e, SessionEvent::Connected).then_some(())
            })
            .await;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
        let conn = s.connections() - 1;
        assert_eq!(net_subscribed(&s, conn), [1].into(), "round {round}");
    }
}

// T3 item 5: a batch answered ALREADY_SUBSCRIBED says nothing about which symbols are subscribed.
#[tokio::test]
async fn a_batch_answered_already_subscribed_is_not_recorded_as_a_whole() {
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    let mut events = session.subscribe_events();
    s.set_already_subscribed(vec![1]);
    let err = session.subscribe_spots(vec![1, 2]).await.unwrap_err();
    assert!(
        matches!(&err, SessionError::Remote { code, .. } if code == "ALREADY_SUBSCRIBED"),
        "{err:?}"
    );
    // A single symbol answered ALREADY_SUBSCRIBED is the state the caller wants.
    session.subscribe_spots(vec![1]).await.unwrap();
    s.kick();
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Connected).then_some(())
    })
    .await;
    assert_eq!(
        net_subscribed(&s, 1),
        [1].into(),
        "only the confirmed symbol is re-subscribed; the batch was never recorded"
    );
}

#[tokio::test]
async fn a_resubscribed_batch_answered_already_subscribed_is_resolved_per_symbol() {
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    let mut events = session.subscribe_events();
    session.subscribe_spots(vec![1, 2]).await.unwrap();
    s.set_already_subscribed(vec![1]);
    s.kick();
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Connected).then_some(())
    })
    .await;
    // The venue refuses any request naming symbol 1, so only a request for symbol 2 alone can subscribe it.
    let sent: Vec<Vec<i64>> = s
        .requests_on::<ProtoOaSubscribeSpotsReq>(1, P::ProtoOaSubscribeSpotsReq)
        .into_iter()
        .map(|r| r.symbol_id)
        .collect();
    assert_eq!(
        sent,
        vec![vec![1, 2], vec![1], vec![2]],
        "the batch, then each symbol on its own"
    );
    assert_eq!(session.state(), ConnState::Connected);
}

// T3 item 8: once every handle is dropped the session ends without waiting out an in-flight handshake.
#[tokio::test]
async fn dropping_every_handle_cancels_a_reconnect_handshake() {
    let s = spawn(Script::default()).await;
    let dir = scratch();
    let c = SessionConfig {
        backoff_initial: Duration::from_millis(10),
        backoff_max: Duration::from_millis(10),
        request_timeout: Duration::from_secs(8),
        ..cfg(&s)
    };
    let session = Session::connect(c, creds(&dir)).await.unwrap();
    let mut events = session.subscribe_events();
    s.set_silent(vec![P::ProtoOaApplicationAuthReq as u32]);
    s.kick();
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Disconnected).then_some(())
    })
    .await;
    let deadline = Instant::now() + Duration::from_secs(5);
    while s.connections() < 2
        || !s
            .types_on(1)
            .contains(&(P::ProtoOaApplicationAuthReq as u32))
    {
        assert!(Instant::now() < deadline, "the handshake never started");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    drop(session);
    let closed = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if matches!(
                events.recv().await,
                Err(broadcast::error::RecvError::Closed)
            ) {
                return;
            }
        }
    })
    .await;
    assert!(
        closed.is_ok(),
        "the session task kept waiting for the handshake after every handle was dropped"
    );
}

fn spot_msg(n: i64) -> ProtoMessage {
    let e = ProtoOaSpotEvent {
        ctid_trader_account_id: 1,
        symbol_id: 1,
        bid: Some(n as u64),
        ask: Some(n as u64 + 1),
        ..Default::default()
    };
    msg_of(P::ProtoOaSpotEvent, &e, None)
}

// S2: a fatal end of the session closes every spot feed after its last item, and a feed subscribed afterwards is
// already closed, so a consumer sees the end instead of waiting forever.
#[tokio::test]
async fn the_spot_feed_ends_when_the_session_closes_for_good() {
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    let mut events = session.subscribe_events();
    let mut feed = session.subscribe_spot_feed();
    session.subscribe_spots(vec![1]).await.unwrap();
    let _ = next_spot(&mut feed).await;
    let err = ProtoOaErrorRes {
        error_code: "SOMETHING_ELSE".into(),
        ..Default::default()
    };
    s.set_replace(vec![(
        P::ProtoOaSubscribeSpotsReq as u32,
        msg_of(P::ProtoOaErrorRes, &err, Some("")),
    )]);
    s.kick();
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Fatal(_)).then_some(())
    })
    .await;
    assert_eq!(session.state(), ConnState::Closed);
    // The final items are still delivered, in order, and then the channel ends.
    let mut tail = Vec::new();
    let ended = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(item) = feed.recv().await {
            tail.push(match item {
                SpotFeed::Spot(_) => "spot",
                SpotFeed::Connected => "connected",
                SpotFeed::Disconnected => "disconnected",
            });
        }
    })
    .await;
    assert!(ended.is_ok(), "the feed never ended; saw {tail:?}");
    assert_eq!(
        tail.iter().filter(|m| **m == "disconnected").count(),
        1,
        "{tail:?}"
    );
    // A feed subscribed on the closed session is closed from the start.
    let mut late = session.subscribe_spot_feed();
    let first = tokio::time::timeout(Duration::from_secs(1), late.recv())
        .await
        .expect("a late feed must not hang");
    assert!(first.is_none());
}

// S2: spots 1..N, a server kick, spots N+1..M: the feed yields Spot(1..N), Disconnected, Connected, then the
// rest, exactly M spots, in order, with no duplicates.
#[tokio::test]
async fn the_spot_feed_is_ordered_and_complete_across_a_reconnect() {
    const N: i64 = 300;
    const M: i64 = 700;
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    let mut events = session.subscribe_events();
    let mut feed = session.subscribe_spot_feed();
    for n in 1..=N {
        s.push(spot_msg(n));
    }
    // Every spot of the first batch is read before the kick, so none is lost with the connection.
    let mut seen: Vec<String> = Vec::new();
    let mut bids: Vec<u64> = Vec::new();
    while (bids.len() as i64) < N {
        match tokio::time::timeout(Duration::from_secs(5), feed.recv())
            .await
            .expect("timed out")
            .expect("feed ended")
        {
            SpotFeed::Spot(x) => bids.push(x.bid.unwrap()),
            other => panic!("unexpected marker before the kick: {other:?}"),
        }
    }
    s.kick();
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Disconnected).then_some(())
    })
    .await;
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Connected).then_some(())
    })
    .await;
    for n in (N + 1)..=M {
        s.push(spot_msg(n));
    }
    while (bids.len() as i64) < M || !seen.contains(&"connected".to_owned()) {
        match tokio::time::timeout(Duration::from_secs(5), feed.recv())
            .await
            .expect("timed out")
            .expect("feed ended")
        {
            SpotFeed::Spot(x) => bids.push(x.bid.unwrap()),
            SpotFeed::Disconnected => seen.push("disconnected".into()),
            SpotFeed::Connected => seen.push("connected".into()),
        }
    }
    assert_eq!(seen, ["disconnected", "connected"]);
    assert_eq!(
        bids,
        (1..=M as u64).collect::<Vec<_>>(),
        "ordered, complete, no duplicates"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(300), feed.recv())
            .await
            .is_err(),
        "nothing else follows"
    );
}

fn new_order(client_order_id: &str) -> ProtoOaNewOrderReq {
    ProtoOaNewOrderReq {
        ctid_trader_account_id: 1,
        symbol_id: 1,
        order_type: ProtoOaOrderType::Market as i32,
        trade_side: ProtoOaTradeSide::Buy as i32,
        volume: 100_000,
        client_order_id: Some(client_order_id.into()),
        ..Default::default()
    }
}

fn execution(kind: ProtoOaExecutionType) -> ProtoMessage {
    wrap(
        P::ProtoOaExecutionEvent as u32,
        &ProtoOaExecutionEvent {
            ctid_trader_account_id: 1,
            execution_type: kind as i32,
            order: Some(ProtoOaOrder {
                order_id: 77,
                client_order_id: Some("O-1".into()),
                ..Default::default()
            }),
            ..Default::default()
        },
        Some(String::new()),
    )
}

// S2/S3: the order requests of the minimal order path (new, amend, cancel) are allowed; their answers (execution
// event, order error) resolve the request,
// and an execution event answer is also published to the subscribers, once.
#[tokio::test]
async fn the_three_order_requests_are_allowed_and_resolve_on_their_answers() {
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    let mut events = session.subscribe_events();
    s.set_queue(vec![
        (
            P::ProtoOaNewOrderReq as u32,
            execution(ProtoOaExecutionType::OrderAccepted),
        ),
        (
            P::ProtoOaAmendOrderReq as u32,
            wrap(
                P::ProtoOaOrderErrorEvent as u32,
                &ProtoOaOrderErrorEvent {
                    ctid_trader_account_id: 1,
                    error_code: "ORDER_NOT_FOUND".into(),
                    description: Some("gone".into()),
                    ..Default::default()
                },
                Some(String::new()),
            ),
        ),
        (
            P::ProtoOaCancelOrderReq as u32,
            execution(ProtoOaExecutionType::OrderCancelled),
        ),
    ]);
    let a = session
        .request(P::ProtoOaNewOrderReq as u32, &new_order("O-1"))
        .await
        .unwrap();
    assert_eq!(a.payload_type, P::ProtoOaExecutionEvent as u32);
    let b = session
        .request(
            P::ProtoOaAmendOrderReq as u32,
            &ProtoOaAmendOrderReq {
                ctid_trader_account_id: 1,
                order_id: 77,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(b.payload_type, P::ProtoOaOrderErrorEvent as u32);
    let c = session
        .request(
            P::ProtoOaCancelOrderReq as u32,
            &ProtoOaCancelOrderReq {
                ctid_trader_account_id: 1,
                order_id: 77,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(c.payload_type, P::ProtoOaExecutionEvent as u32);
    assert_eq!(s.count(P::ProtoOaNewOrderReq as u32), 1);
    assert_eq!(s.count(P::ProtoOaAmendOrderReq as u32), 1);
    assert_eq!(s.count(P::ProtoOaCancelOrderReq as u32), 1);
    // Published: the accepted and the cancelled execution events, in order; the order error is not.
    let mut kinds = Vec::new();
    while let Ok(Ok(e)) = tokio::time::timeout(Duration::from_millis(200), events.recv()).await {
        match e {
            SessionEvent::Execution(ev) => kinds.push(ev.execution_type),
            SessionEvent::OrderError(_) => panic!("an order error answer was published"),
            _ => {}
        }
    }
    assert_eq!(
        kinds,
        vec![
            ProtoOaExecutionType::OrderAccepted as i32,
            ProtoOaExecutionType::OrderCancelled as i32
        ]
    );
}

// S2: an order request whose answer is lost is unknown and is never resent, also after a reconnect.
#[tokio::test]
async fn a_lost_order_answer_is_unknown_and_never_resent() {
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    s.set_silent(vec![P::ProtoOaNewOrderReq as u32]);
    let e = session
        .request(P::ProtoOaNewOrderReq as u32, &new_order("O-1"))
        .await
        .unwrap_err();
    assert!(matches!(e, SessionError::UnknownOutcome { .. }), "{e:?}");
    s.kick();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    session.trader().await.unwrap();
    assert_eq!(s.count(P::ProtoOaNewOrderReq as u32), 1);
}

fn close_req(position_id: i64) -> ProtoOaClosePositionReq {
    ProtoOaClosePositionReq {
        ctid_trader_account_id: 1,
        position_id,
        volume: 100_000,
        ..Default::default()
    }
}

/// The `clientMsgId` of every close request on the wire, in order.
fn close_ids_on_the_wire(s: &Server) -> Vec<Option<String>> {
    s.log
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, m)| m.payload_type == P::ProtoOaClosePositionReq as u32)
        .map(|(_, m)| m.client_msg_id.clone())
        .collect()
}

// S2/S13: `request_with_id` writes the caller's `clientMsgId`, goes through the same correlation as `request`
// (the answer resolves it, an execution answer is published once), and the id can be used again once its request
// resolved.
#[tokio::test]
async fn request_with_id_sends_the_given_client_msg_id() {
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    let mut events = session.subscribe_events();
    s.set_queue(vec![
        (
            P::ProtoOaClosePositionReq as u32,
            execution(ProtoOaExecutionType::OrderAccepted),
        ),
        (
            P::ProtoOaClosePositionReq as u32,
            execution(ProtoOaExecutionType::OrderAccepted),
        ),
    ]);
    let answer = session
        .request_with_id(
            "O-close-1",
            P::ProtoOaClosePositionReq as u32,
            &close_req(701),
        )
        .await
        .unwrap();
    assert_eq!(answer.payload_type, P::ProtoOaExecutionEvent as u32);
    assert_eq!(answer.client_msg_id.as_deref(), Some("O-close-1"));
    assert_eq!(
        close_ids_on_the_wire(&s),
        vec![Some("O-close-1".to_string())]
    );
    assert_eq!(
        s.requests::<ProtoOaClosePositionReq>(P::ProtoOaClosePositionReq),
        vec![close_req(701)]
    );
    let published = wait_for(&mut events, |e| match e {
        SessionEvent::Execution(ev) => Some(ev.execution_type),
        _ => None,
    })
    .await;
    assert_eq!(published, ProtoOaExecutionType::OrderAccepted as i32);
    // The id is free again once the request resolved.
    session
        .request_with_id(
            "O-close-1",
            P::ProtoOaClosePositionReq as u32,
            &close_req(702),
        )
        .await
        .unwrap();
    assert_eq!(close_ids_on_the_wire(&s).len(), 2);
}

// S2/S13: an id the session names its own requests with, an empty id and an id of a request still pending are
// refused locally; nothing is written.
#[tokio::test]
async fn request_with_id_refuses_empty_session_style_and_pending_ids_without_writing() {
    let s = spawn(Script {
        silent: vec![P::ProtoOaClosePositionReq as u32],
        ..Script::default()
    })
    .await;
    let dir = scratch();
    let session = Session::connect(
        SessionConfig {
            request_timeout: Duration::from_millis(1500),
            ..cfg(&s)
        },
        creds(&dir),
    )
    .await
    .unwrap();
    for id in ["", "tb-7", "tb-"] {
        let e = session
            .request_with_id(id, P::ProtoOaClosePositionReq as u32, &close_req(701))
            .await
            .unwrap_err();
        assert!(matches!(e, SessionError::Refused(_)), "{id:?}: {e:?}");
    }
    // A later request's answer proves every earlier frame would already be in the log.
    session.trader().await.unwrap();
    assert_eq!(s.count(P::ProtoOaClosePositionReq as u32), 0);

    // The first request is still waiting for its answer: the same id is refused, and writes nothing.
    let first = tokio::spawn({
        let session = session.clone();
        async move {
            session
                .request_with_id("O-dup", P::ProtoOaClosePositionReq as u32, &close_req(701))
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let e = session
        .request_with_id("O-dup", P::ProtoOaClosePositionReq as u32, &close_req(702))
        .await
        .unwrap_err();
    assert!(matches!(e, SessionError::Refused(_)), "{e:?}");
    session.trader().await.unwrap();
    assert_eq!(close_ids_on_the_wire(&s), vec![Some("O-dup".to_string())]);
    // The refusal did not disturb the first request: it is reported unknown, with its id.
    let e = first.await.unwrap().unwrap_err();
    assert!(
        matches!(
            &e,
            SessionError::UnknownOutcome { client_msg_id, reason: UnknownReason::Timeout }
                if client_msg_id == "O-dup"
        ),
        "{e:?}"
    );
}

// S2: the allow-list applies to `request_with_id` before anything is written, whatever the id.
#[tokio::test]
async fn request_with_id_refuses_a_disallowed_payload_type_before_the_wire() {
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    for t in [
        P::ProtoOaAmendPositionSltpReq as u32,
        P::ProtoOaAccountAuthReq as u32,
        P::ProtoOaApplicationAuthReq as u32,
    ] {
        let e = session
            .request_with_id("O-x", t, &close_req(701))
            .await
            .unwrap_err();
        assert!(matches!(e, SessionError::Refused(_)), "{t}: {e:?}");
    }
    session.trader().await.unwrap();
    let seen = s.all_types();
    assert_eq!(
        seen.iter()
            .filter(|&&x| x == P::ProtoOaAmendPositionSltpReq as u32)
            .count(),
        0
    );
    // The handshake sent each authentication request once; the refused ones added nothing.
    assert_eq!(s.count(P::ProtoOaAccountAuthReq as u32), 1);
    assert_eq!(s.count(P::ProtoOaApplicationAuthReq as u32), 1);
}

// S2: a request with a caller's id whose answer is lost is reported unknown with that id and never resent, also
// after a reconnect.
#[tokio::test]
async fn request_with_id_lost_answer_is_unknown_with_that_id_and_never_resent() {
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    s.set_silent(vec![P::ProtoOaClosePositionReq as u32]);
    let e = session
        .request_with_id("O-lost", P::ProtoOaClosePositionReq as u32, &close_req(701))
        .await
        .unwrap_err();
    assert!(
        matches!(
            &e,
            SessionError::UnknownOutcome { client_msg_id, reason: UnknownReason::Timeout }
                if client_msg_id == "O-lost"
        ),
        "{e:?}"
    );
    s.kick();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    session.trader().await.unwrap();
    assert_eq!(close_ids_on_the_wire(&s), vec![Some("O-lost".to_string())]);
    // The id of an unknown outcome stays reserved: asking for it again is refused locally, not resent.
    let e = session
        .request_with_id("O-lost", P::ProtoOaClosePositionReq as u32, &close_req(701))
        .await
        .unwrap_err();
    assert!(matches!(e, SessionError::Refused(_)), "{e:?}");
    assert_eq!(close_ids_on_the_wire(&s).len(), 1);
}

// S2/S13: dropping a `request_with_id` future after its frame reached the connection leaves the outcome unknown
// (the venue may still act on it): the id stays reserved, so the same id is refused locally and nothing is resent.
#[tokio::test]
async fn a_dropped_request_with_id_keeps_its_id_reserved_and_is_never_resent() {
    let s = spawn(Script {
        silent: vec![P::ProtoOaClosePositionReq as u32],
        ..Script::default()
    })
    .await;
    let session = connect(&s).await;
    let first = tokio::spawn({
        let session = session.clone();
        async move {
            session
                .request_with_id(
                    "O-close-drop",
                    P::ProtoOaClosePositionReq as u32,
                    &close_req(701),
                )
                .await
        }
    });
    // Wait until the frame reached the scripted server, then cancel the caller's future.
    for _ in 0..100 {
        if !close_ids_on_the_wire(&s).is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        close_ids_on_the_wire(&s),
        vec![Some("O-close-drop".to_string())]
    );
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());

    let e = session
        .request_with_id(
            "O-close-drop",
            P::ProtoOaClosePositionReq as u32,
            &close_req(701),
        )
        .await
        .unwrap_err();
    assert!(matches!(e, SessionError::Refused(_)), "{e:?}");
    // A later request's answer proves every earlier frame would already be in the log.
    session.trader().await.unwrap();
    assert_eq!(
        close_ids_on_the_wire(&s),
        vec![Some("O-close-drop".to_string())]
    );
}

// T11d / S2, S13: silence takes the ordinary lost-link path, without replaying requests.
#[tokio::test]
async fn silence_disconnects_reconnects_and_never_resends_an_inflight_request() {
    let s = spawn(Script {
        silent: vec![P::ProtoOaTraderReq as u32, P::ProtoOaVersionReq as u32],
        ..Script::default()
    })
    .await;
    let dir = scratch();
    let silence = Duration::from_millis(600);
    let session = Session::connect(
        SessionConfig {
            silence_timeout: silence,
            heartbeat_interval: Duration::from_millis(80),
            request_timeout: Duration::from_secs(5),
            ..cfg(&s)
        },
        creds(&dir),
    )
    .await
    .unwrap();
    let mut events = session.subscribe_events();
    let started = Instant::now();
    let pending = tokio::spawn({
        let session = session.clone();
        async move { session.trader().await }
    });
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Disconnected).then_some(())
    })
    .await;
    let elapsed = started.elapsed();
    eprintln!("silent disconnect after {elapsed:?} (timeout {silence:?})");
    assert!(
        elapsed >= silence - Duration::from_millis(100),
        "{elapsed:?}"
    );
    assert!(elapsed < silence + Duration::from_secs(1), "{elapsed:?}");
    assert!(
        matches!(pending.await.unwrap(), Err(SessionError::UnknownOutcome {
        reason: UnknownReason::ConnectionLost, client_msg_id,
    }) if !client_msg_id.is_empty())
    );
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Connected).then_some(())
    })
    .await;
    assert_eq!(session.state(), ConnState::Connected);
    assert_eq!(
        s.types_on(0)
            .iter()
            .filter(|&&t| t == P::ProtoOaVersionReq as u32)
            .count(),
        1
    );
    assert_eq!(s.count(P::ProtoOaTraderReq as u32), 1);
    assert!(s.accepted_connections() >= 2);
}

// T11d / S13: success and error probe answers are private and both prove liveness.
#[tokio::test]
async fn silence_probe_answers_keep_the_link_alive_and_are_consumed() {
    for answer in [
        wrap(
            P::ProtoOaVersionRes as u32,
            &ProtoOaVersionRes::default(),
            Some(String::new()),
        ),
        wrap(
            P::ProtoOaErrorRes as u32,
            &ProtoOaErrorRes {
                error_code: "INVALID_REQUEST".into(),
                ..Default::default()
            },
            Some(String::new()),
        ),
    ] {
        let s = spawn(Script {
            replace: vec![(P::ProtoOaVersionReq as u32, answer)],
            ..Script::default()
        })
        .await;
        let dir = scratch();
        let session = Session::connect(
            SessionConfig {
                silence_timeout: Duration::from_millis(600),
                heartbeat_interval: Duration::from_millis(80),
                ..cfg(&s)
            },
            creds(&dir),
        )
        .await
        .unwrap();
        let mut events = session.subscribe_events();
        tokio::time::sleep(Duration::from_millis(2200)).await;
        assert_eq!(session.state(), ConnState::Connected);
        assert_eq!(s.accepted_connections(), 1);
        assert!(s.count(P::ProtoOaVersionReq as u32) >= 3);
        assert!(matches!(
            events.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
        assert_eq!(session.trader().await.unwrap().trader.balance, 12_345);
    }
}

// S2: a write that blocks until the silence deadline loses the connection; nothing is sent again.
#[tokio::test]
async fn blocked_write_ends_the_connection_and_is_never_resent() {
    const TRADER: u32 = P::ProtoOaTraderReq as u32;
    const RECONCILE: u32 = P::ProtoOaReconcileReq as u32;
    // Built before the connection, so none of it counts against the silence deadline. Far more than the two
    // socket buffers hold, and under the largest frame the server reads (16 MiB), so an order written whole
    // would be logged.
    let order = ProtoOaNewOrderReq {
        comment: Some("x".repeat(15 << 20)),
        ..new_order("O-big")
    };
    // The probe is never answered: the deadline counts from the handshake.
    let s = spawn(Script {
        silent: vec![TRADER, P::ProtoOaVersionReq as u32],
        stall: Some(RECONCILE),
        ..Script::default()
    })
    .await;
    let dir = scratch();
    let session = Session::connect(
        SessionConfig {
            silence_timeout: Duration::from_millis(2500),
            request_timeout: Duration::from_secs(10),
            ..cfg(&s)
        },
        creds(&dir),
    )
    .await
    .unwrap();
    let mut events = session.subscribe_events();
    // Two requests in flight: one the server read and left unanswered, one that stops it reading.
    let trader = tokio::spawn({
        let session = session.clone();
        async move { session.trader().await }
    });
    wait_until(|| s.count(TRADER) == 1).await;
    let reconcile = tokio::spawn({
        let session = session.clone();
        async move { session.reconcile().await }
    });
    wait_until(|| s.count(RECONCILE) == 1).await;
    // Each is polled by hand until it waits for its answer, so the queue holds them in this order.
    let mut big = pin!(session.request_with_id("O-big", T_NEW_ORDER, &order));
    hand_over(big.as_mut()).await;
    // Behind the blocked write: the connection never takes it, so it is not written either.
    let mut queued = pin!(session.symbols_list());
    hand_over(queued.as_mut()).await;

    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Disconnected).then_some(())
    })
    .await;
    let unknown = |r: Result<(), SessionError>| match r {
        Err(SessionError::UnknownOutcome {
            reason: UnknownReason::ConnectionLost,
            client_msg_id,
        }) => client_msg_id,
        other => panic!("{other:?}"),
    };
    assert!(!unknown(trader.await.unwrap().map(drop)).is_empty());
    assert!(!unknown(reconcile.await.unwrap().map(drop)).is_empty());
    assert_eq!(unknown(big.await.map(drop)), "O-big");
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Connected).then_some(())
    })
    .await;

    // The stalled connection now reads all that reached the server: the order is not there whole.
    s.resume();
    wait_until(|| s.active_connections() == 1).await;
    assert_eq!(s.count(T_NEW_ORDER), 0, "the write did not block");
    assert_eq!(queued.await, Err(SessionError::Disconnected));

    // Its answer proves that anything written before it on the new connection is in the log.
    session.symbols_list().await.unwrap();
    assert_eq!(
        s.types_on(1),
        vec![
            P::ProtoOaApplicationAuthReq as u32,
            P::ProtoOaGetAccountsByAccessTokenReq as u32,
            P::ProtoOaAccountAuthReq as u32,
            P::ProtoOaSymbolsListReq as u32,
        ]
    );
}

// S2: a write that starts late in the silence timeout and blocks does not extend the deadline.
#[tokio::test]
async fn blocked_write_started_late_ends_at_the_silence_deadline() {
    const RECONCILE: u32 = P::ProtoOaReconcileReq as u32;
    let silence = Duration::from_secs(6);
    let order = ProtoOaNewOrderReq {
        comment: Some("x".repeat(15 << 20)),
        ..new_order("O-late")
    };
    let s = spawn(Script {
        silent: vec![P::ProtoOaVersionReq as u32],
        stall: Some(RECONCILE),
        ..Script::default()
    })
    .await;
    let dir = scratch();
    let session = Session::connect(
        SessionConfig {
            silence_timeout: silence,
            request_timeout: Duration::from_secs(20),
            ..cfg(&s)
        },
        creds(&dir),
    )
    .await
    .unwrap();
    let mut events = session.subscribe_events();
    // The last frame of the connection is an unsolicited one. The session cannot have it before this instant.
    let before_frame = Instant::now();
    s.push(wrap(
        P::ProtoOaVersionRes as u32,
        &ProtoOaVersionRes::default(),
        None,
    ));
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Other(_)).then_some(())
    })
    .await;
    // The server stops reading, and so sends nothing more.
    let reconcile = tokio::spawn({
        let session = session.clone();
        async move { session.reconcile().await }
    });
    wait_until(|| s.count(RECONCILE) == 1).await;
    // The time itself is what is tested: the write starts a little past the middle of the timeout.
    let late = silence / 2 + Duration::from_millis(500);
    tokio::time::sleep(late.saturating_sub(before_frame.elapsed())).await;
    let write_started = Instant::now();
    let mut big = pin!(session.request_with_id("O-late", T_NEW_ORDER, &order));
    hand_over(big.as_mut()).await;

    // Longer than the bounds below, so that a late loss is measured and not only waited out.
    tokio::time::timeout(silence * 2, async {
        while !matches!(
            events.recv().await.expect("event channel"),
            SessionEvent::Disconnected
        ) {}
    })
    .await
    .expect("the link was not lost");
    let (since_frame, since_write) = (before_frame.elapsed(), write_started.elapsed());
    // Counted from the write, the link would be lost 9.5 s after the last frame.
    assert!(
        since_frame >= silence && since_frame < silence + Duration::from_millis(2500),
        "lost {since_frame:?} after the last frame"
    );
    assert!(
        since_write < silence - Duration::from_secs(1),
        "lost {since_write:?} after the write started"
    );
    // The order was taken and written in part: its outcome is unknown, and the server never has it whole.
    assert!(matches!(
        big.await,
        Err(SessionError::UnknownOutcome {
            reason: UnknownReason::ConnectionLost,
            ..
        })
    ));
    assert!(reconcile.await.unwrap().is_err());
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Connected).then_some(())
    })
    .await;
    s.resume();
    wait_until(|| s.active_connections() == 1).await;
    assert_eq!(s.count(T_NEW_ORDER), 0, "the write did not block");
}

// The fake server's stall: a resume called before it cancels nothing, and a kick still ends the connection.
#[tokio::test]
async fn a_stall_outlives_an_earlier_resume_and_heeds_a_kick() {
    let s = spawn(Script {
        stall: Some(P::ProtoOaTraderReq as u32),
        ..Script::default()
    })
    .await;
    let session = connect(&s).await;
    let mut events = session.subscribe_events();
    s.resume();
    assert!(matches!(
        session.trader().await,
        Err(SessionError::UnknownOutcome {
            reason: UnknownReason::Timeout,
            ..
        })
    ));
    // Still stalled: the next request is not read.
    assert!(session.symbols_list().await.is_err());
    assert_eq!(s.count(P::ProtoOaSymbolsListReq as u32), 0);
    s.kick();
    wait_for(&mut events, |e| {
        matches!(e, SessionEvent::Disconnected).then_some(())
    })
    .await;
}

#[tokio::test]
async fn silence_timeout_zero_is_refused() {
    let s = spawn(Script::default()).await;
    assert_eq!(cfg(&s).silence_timeout, Duration::from_secs(30));
    let dir = scratch();
    let result = Session::connect(
        SessionConfig {
            silence_timeout: Duration::ZERO,
            ..cfg(&s)
        },
        creds(&dir),
    )
    .await;
    assert!(matches!(result, Err(SessionError::Refused(_))));
    assert_eq!(s.accepted_connections(), 0);
}
