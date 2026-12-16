//! Session spot-release races (T3 recheck, T4-a and T4-b), against the scripted local cTrader server.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use prost::Message;
use tickbrew_ctrader::framing::wrap;
use tickbrew_ctrader::pb::*;
use tickbrew_ctrader::session::{Session, SessionConfig, SessionEvent};
use tickbrew_ctrader::testing::{P, Script, Server, creds, scratch, spawn};
use tokio::sync::broadcast;

async fn wait_for(
    rx: &mut broadcast::Receiver<SessionEvent>,
    pick: impl Fn(&SessionEvent) -> bool,
) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if pick(&rx.recv().await.expect("event channel")) {
                return;
            }
        }
    })
    .await
    .expect("timed out waiting for an event");
}

async fn session(s: &Server) -> Session {
    let dir = scratch();
    let cfg = SessionConfig {
        request_timeout: Duration::from_secs(3),
        backoff_initial: Duration::from_millis(100),
        backoff_max: Duration::from_millis(100),
        ..SessionConfig::new(s.url.clone(), 1)
    };
    Session::connect(cfg, creds(&dir)).await.unwrap()
}

/// What the venue holds at the end of connection `conn` as the requests alone say.
fn net_subscribed(s: &Server, conn: usize) -> BTreeSet<i64> {
    let mut set = BTreeSet::new();
    for (c, m) in s.log.lock().unwrap().iter() {
        if *c != conn {
            continue;
        }
        if m.payload_type == P::ProtoOaSubscribeSpotsReq as u32 {
            set.extend(
                ProtoOaSubscribeSpotsReq::decode(m.payload.as_deref().unwrap())
                    .unwrap()
                    .symbol_id,
            );
        } else if m.payload_type == P::ProtoOaUnsubscribeSpotsReq as u32 {
            for id in ProtoOaUnsubscribeSpotsReq::decode(m.payload.as_deref().unwrap())
                .unwrap()
                .symbol_id
            {
                set.remove(&id);
            }
        }
    }
    set
}

// T4-a: a release that overtakes a subscribe still in flight must not be undone by the subscribe's answer.
#[tokio::test]
async fn a_release_overtaking_an_in_flight_subscribe_is_not_undone_by_its_answer() {
    let s = spawn(Script::default()).await;
    let session = session(&s).await;
    let mut events = session.subscribe_events();
    s.script.lock().unwrap().delay = vec![(
        P::ProtoOaSubscribeSpotsReq as u32,
        Duration::from_millis(400),
    )];
    let subscribing = {
        let session = session.clone();
        tokio::spawn(async move { session.subscribe_spots(vec![1]).await })
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while s.count(P::ProtoOaSubscribeSpotsReq as u32) == 0 {
        assert!(
            Instant::now() < deadline,
            "the subscribe never reached the wire"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    session.release_spots(vec![1]).await.unwrap();
    // The subscribe answer arrives after the release was handled.
    let _ = subscribing.await.unwrap();
    s.script.lock().unwrap().delay = vec![];
    s.kick();
    wait_for(&mut events, |e| matches!(e, SessionEvent::Disconnected)).await;
    wait_for(&mut events, |e| matches!(e, SessionEvent::Connected)).await;
    assert!(
        s.requests_on::<ProtoOaSubscribeSpotsReq>(1, P::ProtoOaSubscribeSpotsReq)
            .is_empty(),
        "the released symbol came back on the next connection"
    );
}

// T4-b: a transient refusal of the handshake's unsubscribe must not end in a connected session that still
// holds the released symbol.
#[tokio::test]
async fn a_transient_refusal_of_the_handshake_unsubscribe_retries_the_connection() {
    let s = spawn(Script::default()).await;
    let session = session(&s).await;
    let mut events = session.subscribe_events();
    session.subscribe_spots(vec![1, 2]).await.unwrap();
    {
        let mut script = s.script.lock().unwrap();
        script.delay = vec![(P::ProtoOaAccountAuthReq as u32, Duration::from_millis(500))];
    }
    let refusal = ProtoOaErrorRes {
        error_code: "REQUEST_FREQUENCY_EXCEEDED".into(),
        ctid_trader_account_id: Some(1),
        ..Default::default()
    };
    s.set_queue(vec![(
        P::ProtoOaUnsubscribeSpotsReq as u32,
        wrap(P::ProtoOaErrorRes as u32, &refusal, Some(String::new())),
    )]);
    s.kick();
    wait_for(&mut events, |e| matches!(e, SessionEvent::Disconnected)).await;
    let deadline = Instant::now() + Duration::from_secs(5);
    while !s.types_on(1).contains(&(P::ProtoOaAccountAuthReq as u32)) {
        assert!(Instant::now() < deadline, "the handshake never started");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    session.release_spots(vec![2]).await.unwrap();
    wait_for(&mut events, |e| matches!(e, SessionEvent::Connected)).await;
    assert_eq!(
        s.connections(),
        3,
        "the connection whose unsubscribe was refused was not reported as connected"
    );
    assert_eq!(
        net_subscribed(&s, 2),
        [1].into(),
        "the retried connection does not subscribe the released symbol"
    );
}
