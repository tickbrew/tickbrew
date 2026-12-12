mod common;

use std::time::{Duration, Instant};

use common::*;
use tickbrew_ctrader::pb::*;
use tickbrew_ctrader::credentials::Credentials;
use tickbrew_ctrader::framing::wrap;
use tickbrew_ctrader::session::{ConnState, Session, SessionConfig, SessionError, SessionEvent, UnknownReason, next_backoff};
use tokio::sync::broadcast;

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
async fn wait_for<T>(rx: &mut broadcast::Receiver<SessionEvent>, mut pick: impl FnMut(&SessionEvent) -> Option<T>) -> T {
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

// S3: application auth, account list, demo guard, account auth, in that order.
#[tokio::test]
async fn startup_runs_in_order_and_carries_the_credentials() {
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    assert_eq!(session.state(), ConnState::Connected);
    assert_eq!(
        s.types_on(0),
        vec![P::ProtoOaApplicationAuthReq as u32, P::ProtoOaGetAccountsByAccessTokenReq as u32, P::ProtoOaAccountAuthReq as u32]
    );
    let app: Vec<ProtoOaApplicationAuthReq> = s.requests(P::ProtoOaApplicationAuthReq);
    assert_eq!((app[0].client_id.as_str(), app[0].client_secret.as_str()), ("CID-SECRET", "CSEC-SECRET"));
    let list: Vec<ProtoOaGetAccountListByAccessTokenReq> = s.requests(P::ProtoOaGetAccountsByAccessTokenReq);
    assert_eq!(list[0].access_token, "ACC-SECRET");
    let auth: Vec<ProtoOaAccountAuthReq> = s.requests(P::ProtoOaAccountAuthReq);
    assert_eq!((auth[0].ctid_trader_account_id, auth[0].access_token.as_str()), (1, "ACC-SECRET"));
    assert!(s.log.lock().unwrap().iter().all(|(_, m)| m.client_msg_id.is_some()));
}

// S3: correlation by clientMsgId, two concurrent requests answered out of order.
#[tokio::test]
async fn concurrent_requests_resolve_by_client_msg_id_out_of_order() {
    let s = spawn(Script { delay: vec![(P::ProtoOaSymbolsListReq as u32, Duration::from_millis(300))], ..Script::default() }).await;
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
    assert_eq!(symbols.unwrap().symbol[0].symbol_name.as_deref(), Some("EURUSD"));
    assert_eq!(trader.unwrap().trader.balance, 12_345);
    assert!(trader_at < symbols_at, "the later request was answered first: {trader_at:?} vs {symbols_at:?}");
}

// S3: a request whose answer never arrives is an unknown outcome and is never resent.
#[tokio::test]
async fn a_timeout_is_an_unknown_outcome_and_is_never_resent() {
    let s = spawn(Script { silent: vec![P::ProtoOaReconcileReq as u32], ..Script::default() }).await;
    let session = connect(&s).await;
    let e = session.reconcile().await.unwrap_err();
    let SessionError::UnknownOutcome { client_msg_id, reason } = e else { panic!("{e:?}") };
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
    let s = spawn(Script { silent: vec![P::ProtoOaTraderReq as u32], ..Script::default() }).await;
    let dir = scratch();
    let session = Session::connect(SessionConfig { request_timeout: Duration::from_secs(5), ..cfg(&s) }, creds(&dir)).await.unwrap();
    let mut events = session.subscribe_events();
    let pending = tokio::spawn({
        let session = session.clone();
        async move { session.trader().await }
    });
    tokio::time::sleep(Duration::from_millis(150)).await;
    s.kick();
    let e = pending.await.unwrap().unwrap_err();
    assert!(matches!(e, SessionError::UnknownOutcome { reason: UnknownReason::ConnectionLost, .. }), "{e:?}");
    wait_for(&mut events, |e| matches!(e, SessionEvent::Connected).then_some(())).await;
    assert_eq!(s.count(P::ProtoOaTraderReq as u32), 1);
}

// S3: a heartbeat every interval.
#[tokio::test]
async fn a_heartbeat_is_sent_every_interval() {
    let s = spawn(Script::default()).await;
    let dir = scratch();
    let c = SessionConfig { heartbeat_interval: Duration::from_millis(100), ..cfg(&s) };
    let _session = Session::connect(c, creds(&dir)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(550)).await;
    let beats = s.count(ProtoPayloadType::HeartbeatEvent as u32);
    assert!((3..=6).contains(&beats), "{beats} heartbeats");
    let log = s.log.lock().unwrap();
    let hb = log.iter().find(|(_, m)| m.payload_type == ProtoPayloadType::HeartbeatEvent as u32).unwrap();
    assert!(hb.1.client_msg_id.is_none());
}

// S2/S3: the demo guard refuses a live account, an absent isLive and an unknown id.
#[tokio::test]
async fn the_demo_guard_refuses_live_absent_and_unknown_accounts_before_account_auth() {
    let cases: [(&str, Vec<(u64, Option<bool>)>); 5] = [
        ("live", vec![(1, Some(true))]),
        ("absent isLive", vec![(1, None)]),
        ("unknown id", vec![(2, Some(false))]),
        ("empty list", vec![]),
        ("duplicate entry, one live", vec![(1, Some(false)), (1, Some(true))]),
    ];
    for (name, accounts) in cases {
        let s = spawn(Script { accounts, ..Script::default() }).await;
        let dir = scratch();
        let e = Session::connect(cfg(&s), creds(&dir)).await.err().unwrap_or_else(|| panic!("{name}: connected"));
        assert!(matches!(e, SessionError::Refused(_)), "{name}: {e:?}");
        assert!(!format!("{e} {e:?}").contains("SECRET"), "{name}");
        assert_eq!(s.count(P::ProtoOaAccountAuthReq as u32), 0, "{name}: an account was authenticated");
        assert_eq!(
            s.types_on(0),
            vec![P::ProtoOaApplicationAuthReq as u32, P::ProtoOaGetAccountsByAccessTokenReq as u32],
            "{name}"
        );
    }
}

// S2: a live sibling account is never authenticated; only the configured demo one is.
#[tokio::test]
async fn only_the_configured_demo_account_is_authenticated() {
    let s = spawn(Script { accounts: vec![(1, Some(true)), (2, Some(false))], ..Script::default() }).await;
    let dir = scratch();
    let _session = Session::connect(SessionConfig::new(s.url.clone(), 2), creds(&dir)).await.unwrap();
    let auth: Vec<ProtoOaAccountAuthReq> = s.requests(P::ProtoOaAccountAuthReq);
    assert_eq!(auth.iter().map(|a| a.ctid_trader_account_id).collect::<Vec<_>>(), vec![2]);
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
        let e = Session::connect(SessionConfig::new(url.clone(), 1), creds(&dir)).await.err().unwrap_or_else(|| panic!("{url}: connected"));
        assert!(matches!(e, SessionError::BadUrl(_)), "{url}: {e:?}");
    }
    let accepted = tokio::time::timeout(Duration::from_millis(200), listener.accept()).await;
    assert!(accepted.is_err(), "a refused URL still opened a connection");
}

// S2: no request that changes trading state reaches the wire.
#[tokio::test]
async fn trading_payloads_are_refused_before_the_wire() {
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    let refused = [
        P::ProtoOaNewOrderReq as u32,
        P::ProtoOaAmendOrderReq as u32,
        P::ProtoOaAmendPositionSltpReq as u32,
        P::ProtoOaCancelOrderReq as u32,
        P::ProtoOaClosePositionReq as u32,
        // The session owns authentication; callers cannot authenticate another account.
        P::ProtoOaAccountAuthReq as u32,
        P::ProtoOaApplicationAuthReq as u32,
    ];
    let msg = ProtoOaNewOrderReq { ctid_trader_account_id: 1, symbol_id: 1, volume: 100_000, ..Default::default() };
    for t in refused {
        let e = session.request(t, &msg).await.unwrap_err();
        assert!(matches!(e, SessionError::Refused(_)), "{t}: {e:?}");
    }
    // A later request's answer proves every earlier frame would already be in the log.
    session.trader().await.unwrap();
    let seen = s.all_types();
    for t in refused {
        let allowed = usize::from(t == P::ProtoOaAccountAuthReq as u32 || t == P::ProtoOaApplicationAuthReq as u32);
        assert_eq!(seen.iter().filter(|&&x| x == t).count(), allowed, "type {t}");
    }
    assert!(!seen.contains(&T_NEW_ORDER));
}

// S3: venue events reach the subscribers' channel.
#[tokio::test]
async fn spot_events_go_to_the_event_channel() {
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    let mut events = session.subscribe_events();
    session.subscribe_spots(vec![1]).await.unwrap();
    let spot = wait_for(&mut events, |e| if let SessionEvent::Spot(x) = e { Some(x.clone()) } else { None }).await;
    assert_eq!((spot.symbol_id, spot.bid, spot.ask), (1, Some(110_000), Some(110_020)));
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
    session.subscribe_spots(vec![1, 2]).await.unwrap();
    session.unsubscribe_spots(vec![2]).await.unwrap();
    s.kick();
    wait_for(&mut events, |e| matches!(e, SessionEvent::Disconnected).then_some(())).await;
    wait_for(&mut events, |e| matches!(e, SessionEvent::Connected).then_some(())).await;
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
    let spot = wait_for(&mut events, |e| if let SessionEvent::Spot(x) = e { Some(x.symbol_id) } else { None }).await;
    assert_eq!(spot, 1);
    assert_eq!(session.trader().await.unwrap().trader.balance, 12_345);
}

// S3: connected/disconnected state; requests while disconnected are refused without being sent.
#[tokio::test]
async fn disconnected_state_is_reported_and_requests_are_not_sent() {
    let s = spawn(Script::default()).await;
    let dir = scratch();
    let c = SessionConfig { backoff_initial: Duration::from_millis(600), backoff_max: Duration::from_millis(600), ..cfg(&s) };
    let session = Session::connect(c, creds(&dir)).await.unwrap();
    let mut events = session.subscribe_events();
    s.kick();
    wait_for(&mut events, |e| matches!(e, SessionEvent::Disconnected).then_some(())).await;
    assert_eq!(session.state(), ConnState::Disconnected);
    let before = s.all_types().len();
    let e = session.trader().await.unwrap_err();
    assert_eq!(e, SessionError::Disconnected);
    assert_eq!(s.all_types().len(), before);
    wait_for(&mut events, |e| matches!(e, SessionEvent::Connected).then_some(())).await;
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
    let fatal = wait_for(&mut events, |e| if let SessionEvent::Fatal(x) = e { Some(x.clone()) } else { None }).await;
    assert!(matches!(fatal, SessionError::Refused(_)), "{fatal:?}");
    assert_eq!(session.state(), ConnState::Closed);
    assert_eq!(s.requests_on::<ProtoOaAccountAuthReq>(1, P::ProtoOaAccountAuthReq).len(), 0);
    assert_eq!(s.count(P::ProtoOaAccountAuthReq as u32), 1, "only the first, demo, connection authenticated");
    assert_eq!(session.trader().await.unwrap_err(), SessionError::Closed);
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(s.connections(), 2, "no further connection attempts after a refusal");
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
    assert!(took >= Duration::from_millis(1_000), "6 historical requests took only {took:?}");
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
    ProtoOaTraderReq { ctid_trader_account_id: 1, ..Default::default() }
}

// Item 1: the generic request API is an allow-list of read-only payload types.
#[tokio::test]
async fn only_read_only_payload_types_are_accepted_by_the_generic_request() {
    let s = spawn(Script::default()).await;
    let session = connect(&s).await;
    for t in [
        P::ProtoOaRefreshTokenReq,
        P::ProtoOaAccountLogoutReq,
        P::ProtoOaMarginCallUpdateReq,
        P::ProtoOaGetAccountsByAccessTokenReq,
        P::ProtoOaNewOrderReq,
        P::ProtoOaAmendOrderReq,
        P::ProtoOaAmendPositionSltpReq,
        P::ProtoOaCancelOrderReq,
        P::ProtoOaClosePositionReq,
        P::ProtoOaAccountAuthReq,
        P::ProtoOaApplicationAuthReq,
    ] {
        let r = session.request(t as u32, &trader_req()).await;
        assert!(matches!(r, Err(SessionError::Refused(_))), "{t:?} was not refused: {r:?}");
    }
    assert!(session.request(ProtoPayloadType::HeartbeatEvent as u32, &trader_req()).await.is_err());
    assert!(session.request(99_999, &trader_req()).await.is_err());
    session.trader().await.unwrap();
    let seen = s.all_types();
    assert_eq!(seen.iter().filter(|&&t| t == P::ProtoOaRefreshTokenReq as u32 || t == P::ProtoOaAccountLogoutReq as u32).count(), 0);
    // Read-only types are accepted (the scripted server just does not answer some of them).
    for t in [P::ProtoOaOrderListReq, P::ProtoOaVersionReq, P::ProtoOaAssetClassListReq, P::ProtoOaSymbolCategoryReq] {
        let r = session.request(t as u32, &trader_req()).await;
        assert!(!matches!(r, Err(SessionError::Refused(_))), "{t:?} refused");
    }
}

// Item 2: a request already reported unknown is never written later.
#[tokio::test]
async fn request_reported_unknown_is_never_written_after_reconnect() {
    let s = spawn(Script::default()).await;
    let dir = scratch();
    let session = Session::connect(SessionConfig { request_timeout: Duration::from_millis(700), ..cfg(&s) }, creds(&dir)).await.unwrap();
    s.script.lock().unwrap().delay = vec![
        (P::ProtoOaApplicationAuthReq as u32, Duration::from_millis(600)),
        (P::ProtoOaGetAccountsByAccessTokenReq as u32, Duration::from_millis(600)),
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
        if matches!(c.await.unwrap(), Err(SessionError::UnknownOutcome { reason: UnknownReason::Timeout, .. })) {
            told_unknown += 1;
        }
    }
    tokio::time::sleep(Duration::from_secs(4)).await;
    let written = s.types_on(1).iter().filter(|&&t| t == P::ProtoOaTraderReq as u32).count();
    assert_eq!(written, 0, "{told_unknown} callers were told unknown but {written} requests were written after the reconnect");
}

// Item 2: a request issued during a slow establish is answered Disconnected, not queued.
#[tokio::test]
async fn requests_during_establish_are_answered_disconnected_and_not_written() {
    let s = spawn(Script::default()).await;
    let dir = scratch();
    let session = Session::connect(SessionConfig { request_timeout: Duration::from_secs(3), ..cfg(&s) }, creds(&dir)).await.unwrap();
    s.script.lock().unwrap().delay = vec![(P::ProtoOaApplicationAuthReq as u32, Duration::from_millis(500))];
    let mut events = session.subscribe_events();
    s.kick();
    wait_for(&mut events, |e| matches!(e, SessionEvent::Disconnected).then_some(())).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(session.trader().await.unwrap_err(), SessionError::Disconnected);
    wait_for(&mut events, |e| matches!(e, SessionEvent::Connected).then_some(())).await;
    assert_eq!(s.types_on(1).iter().filter(|&&t| t == P::ProtoOaTraderReq as u32).count(), 0);
}

// Item 3: credentials that do not declare the demo environment never connect.
#[tokio::test]
async fn session_rejects_non_demo_credentials_object() {
    let s = spawn(Script::default()).await;
    let creds: Credentials = toml::from_str(
        "environment = \"live\"\nclient_id = \"CID-SECRET\"\nclient_secret = \"b\"\naccess_token = \"c\"\nrefresh_token = \"d\"\n",
    )
    .unwrap();
    let e = Session::connect(cfg(&s), creds).await.err().expect("connected");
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
    session.subscribe_spots(vec![1]).await.unwrap();
    let spot = wait_for(&mut events, |e| if let SessionEvent::Spot(x) = e { Some(x.clone()) } else { None }).await;
    assert_eq!(spot.timestamp, Some(1_700_000_000_000));
    s.kick();
    wait_for(&mut events, |e| matches!(e, SessionEvent::Connected).then_some(())).await;
    let sub: Vec<ProtoOaSubscribeSpotsReq> = s.requests(P::ProtoOaSubscribeSpotsReq);
    assert_eq!(sub.len(), 2);
    assert!(sub.iter().all(|r| r.subscribe_to_spot_timestamp == Some(true)), "{sub:?}");
}

// Item 5: a subscribe whose answer arrives after the caller gave up still counts; the choice is documented here.
#[tokio::test]
async fn a_late_subscribe_answer_still_registers_the_subscription() {
    let s = spawn(Script { delay: vec![(P::ProtoOaSubscribeSpotsReq as u32, Duration::from_millis(600))], ..Script::default() }).await;
    let session = connect(&s).await;
    let mut events = session.subscribe_events();
    let e = session.subscribe_spots(vec![7]).await.unwrap_err();
    assert!(matches!(e, SessionError::UnknownOutcome { reason: UnknownReason::Timeout, .. }), "{e:?}");
    tokio::time::sleep(Duration::from_millis(500)).await;
    s.script.lock().unwrap().delay.clear();
    s.kick();
    wait_for(&mut events, |e| matches!(e, SessionEvent::Connected).then_some(())).await;
    let sub: Vec<ProtoOaSubscribeSpotsReq> = s.requests_on(1, P::ProtoOaSubscribeSpotsReq);
    assert_eq!(sub.len(), 1);
    assert_eq!(sub[0].symbol_id, vec![7]);
    assert_eq!(s.count(P::ProtoOaSubscribeSpotsReq as u32), 2, "the original request was never resent");
}

// Item 5: a subscribe lost with the connection is unknown and is not assumed active.
#[tokio::test]
async fn a_subscribe_lost_with_the_connection_is_not_resubscribed() {
    let s = spawn(Script { silent: vec![P::ProtoOaSubscribeSpotsReq as u32], ..Script::default() }).await;
    let dir = scratch();
    let session = Session::connect(SessionConfig { request_timeout: Duration::from_secs(5), ..cfg(&s) }, creds(&dir)).await.unwrap();
    let mut events = session.subscribe_events();
    let pending = tokio::spawn({
        let session = session.clone();
        async move { session.subscribe_spots(vec![7]).await }
    });
    tokio::time::sleep(Duration::from_millis(150)).await;
    s.kick();
    assert!(matches!(pending.await.unwrap(), Err(SessionError::UnknownOutcome { reason: UnknownReason::ConnectionLost, .. })));
    wait_for(&mut events, |e| matches!(e, SessionEvent::Connected).then_some(())).await;
    assert_eq!(s.types_on(1), vec![P::ProtoOaApplicationAuthReq as u32, P::ProtoOaGetAccountsByAccessTokenReq as u32, P::ProtoOaAccountAuthReq as u32]);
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
    let list = ProtoOaGetAccountListByAccessTokenRes { access_token: "LEAKED-TOKEN".into(), ..Default::default() };
    s.push(msg_of(P::ProtoOaGetAccountsByAccessTokenRes, &list, None));
    let refresh = ProtoOaRefreshTokenRes { access_token: "LEAKED-TOKEN".into(), token_type: "bearer".into(), expires_in: 1, refresh_token: "LEAKED-REFRESH".into(), ..Default::default() };
    s.push(msg_of(P::ProtoOaRefreshTokenRes, &refresh, None));
    let other = ProtoOaAccountDisconnectEvent { ctid_trader_account_id: 1, ..Default::default() };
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
    let err = ProtoOaErrorRes { error_code: "CH_CLIENT_AUTH_FAILURE".into(), ..Default::default() };
    let invalidated = ProtoOaAccountsTokenInvalidatedEvent { ctid_trader_account_ids: vec![1], reason: Some("expired".into()), ..Default::default() };
    for m in [msg_of(P::ProtoOaErrorRes, &err, None), msg_of(P::ProtoOaAccountsTokenInvalidatedEvent, &invalidated, None)] {
        let s = spawn(Script { replace: vec![(P::ProtoOaApplicationAuthReq as u32, m)], ..Script::default() }).await;
        let dir = scratch();
        let t0 = Instant::now();
        let c = SessionConfig { request_timeout: Duration::from_secs(5), ..cfg(&s) };
        let e = Session::connect(c, creds(&dir)).await.err().expect("connected");
        assert!(matches!(e, SessionError::Remote { .. } | SessionError::TokenInvalidated(_)), "{e:?}");
        assert!(t0.elapsed() < Duration::from_secs(2), "took {:?}", t0.elapsed());
    }
}

// Item 11: configuration is validated.
#[tokio::test]
async fn invalid_configuration_is_refused_or_clamped() {
    let s = spawn(Script::default()).await;
    let dir = scratch();
    let e = Session::connect(SessionConfig { heartbeat_interval: Duration::ZERO, ..cfg(&s) }, creds(&dir)).await.err().expect("connected");
    assert!(matches!(e, SessionError::Refused(_)), "{e:?}");
    // initial above max is clamped; zero never stays zero
    let c = SessionConfig { backoff_initial: Duration::from_secs(30), backoff_max: Duration::from_millis(100), ..cfg(&s) };
    let session = Session::connect(c, creds(&dir)).await.unwrap();
    let mut events = session.subscribe_events();
    s.kick();
    wait_for(&mut events, |e| matches!(e, SessionEvent::Connected).then_some(())).await;
    let c = SessionConfig { backoff_initial: Duration::ZERO, backoff_max: Duration::ZERO, ..cfg(&s) };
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
        let err = ProtoOaErrorRes { error_code: code.into(), ..Default::default() };
        s.set_replace(vec![(P::ProtoOaSubscribeSpotsReq as u32, msg_of(P::ProtoOaErrorRes, &err, Some("")))]);
        s.kick();
        if survives {
            wait_for(&mut events, |e| matches!(e, SessionEvent::Connected).then_some(())).await;
            assert_eq!(session.state(), ConnState::Connected);
        } else {
            wait_for(&mut events, |e| matches!(e, SessionEvent::Fatal(_)).then_some(())).await;
            assert_eq!(session.state(), ConnState::Closed);
        }
    }
}

// T3 item 6: a release while the socket is down must not leave spots to be re-subscribed.
#[tokio::test]
async fn spots_forgotten_while_disconnected_are_not_resubscribed_and_connected_forgetting_is_refused() {
    let s = spawn(Script::default()).await;
    let dir = scratch();
    let c = SessionConfig { backoff_initial: Duration::from_millis(600), backoff_max: Duration::from_millis(600), ..cfg(&s) };
    let session = Session::connect(c, creds(&dir)).await.unwrap();
    let mut events = session.subscribe_events();
    session.subscribe_spots(vec![1, 2]).await.unwrap();
    // While the socket is up the venue must be told: forgetting is refused and changes nothing.
    assert!(matches!(session.forget_spots(vec![2]).await, Err(SessionError::Refused(_))));
    s.kick();
    wait_for(&mut events, |e| matches!(e, SessionEvent::Disconnected).then_some(())).await;
    assert_eq!(session.unsubscribe_spots(vec![2]).await.unwrap_err(), SessionError::Disconnected);
    session.forget_spots(vec![2]).await.unwrap();
    wait_for(&mut events, |e| matches!(e, SessionEvent::Connected).then_some(())).await;
    let sub: Vec<ProtoOaSubscribeSpotsReq> = s.requests_on(1, P::ProtoOaSubscribeSpotsReq);
    assert_eq!(sub.len(), 1);
    assert_eq!(sub[0].symbol_id, vec![1], "only the spot that was not forgotten is re-subscribed");
    // Forgetting is local: no unsubscribe was written on any connection.
    assert_eq!(s.count(P::ProtoOaUnsubscribeSpotsReq as u32), 0);
}
