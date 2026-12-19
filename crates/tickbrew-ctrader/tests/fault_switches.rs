#![cfg(feature = "fault-switches")]

use std::process::Command;
use std::time::{Duration, Instant};

use tickbrew_ctrader::fault::{ENV_ARM, ENV_LINK_DELAY, FaultConfig};
use tickbrew_ctrader::framing::wrap;
use tickbrew_ctrader::pb::*;
use tickbrew_ctrader::session::{
    ConnState, Session, SessionConfig, SessionError, SpotFeed, UnknownReason,
};
use tickbrew_ctrader::testing::{P, Script, Server, creds, spawn};
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout};

const LINK_DELAY: Duration = Duration::from_millis(600);
const WAIT: Duration = Duration::from_secs(3);

fn config(server: &Server) -> SessionConfig {
    SessionConfig {
        request_timeout: WAIT,
        backoff_initial: Duration::from_millis(20),
        ..SessionConfig::new(server.url.clone(), 1)
    }
}

async fn connect(server: &Server) -> Session {
    let dir = tempfile::tempdir().unwrap();
    Session::connect_with_faults(
        config(server),
        creds(&dir),
        FaultConfig {
            armed: true,
            link_delay: LINK_DELAY,
            signals: false,
        },
    )
    .await
    .unwrap()
}

async fn until(mut ready: impl FnMut() -> bool) {
    timeout(WAIT, async {
        while !ready() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("condition did not become true");
}

async fn next_spot(feed: &mut mpsc::UnboundedReceiver<SpotFeed>) -> ProtoOaSpotEvent {
    timeout(WAIT, async {
        loop {
            if let SpotFeed::Spot(spot) = feed.recv().await.expect("spot feed ended") {
                return spot;
            }
        }
    })
    .await
    .expect("spot did not arrive")
}

fn push_spot(server: &Server, symbol_id: i64) {
    server.push(wrap(
        P::ProtoOaSpotEvent as u32,
        &ProtoOaSpotEvent {
            ctid_trader_account_id: 1,
            symbol_id,
            bid: Some(110_001),
            ask: Some(110_021),
            ..Default::default()
        },
        None,
    ));
}

async fn assert_cut(server: &Server, feed: &mut mpsc::UnboundedReceiver<SpotFeed>) {
    push_spot(server, 1);
    push_spot(server, 2);
    // An uncut spot is a barrier through the same feed, including during reconnect.
    push_spot(server, 99);
    assert_eq!(next_spot(feed).await.symbol_id, 99);
}

#[tokio::test]
async fn data_cut_drops_late_spots_and_survives_reconnection() {
    let server = spawn(Script::default()).await;
    let session = connect(&server).await;
    let mut feed = session.subscribe_spot_feed();
    session.subscribe_spots(vec![1, 2]).await.unwrap();
    assert_eq!(next_spot(&mut feed).await.symbol_id, 1);
    assert_eq!(next_spot(&mut feed).await.symbol_id, 2);

    session.fault_switches().toggle_data();
    until(|| server.count(P::ProtoOaUnsubscribeSpotsReq as u32) == 1).await;
    let unsub: Vec<ProtoOaUnsubscribeSpotsReq> =
        server.requests_on(0, P::ProtoOaUnsubscribeSpotsReq);
    assert_eq!(unsub[0].symbol_id, [1, 2]);
    assert_eq!(unsub[0].ctid_trader_account_id, 1);
    assert_eq!(session.state(), ConnState::Connected);
    session.trader().await.unwrap();
    assert_cut(&server, &mut feed).await;

    server.kick();
    until(|| server.connections() == 2 && session.state() == ConnState::Connected).await;
    assert_eq!(
        server.types_on(1),
        [
            P::ProtoOaApplicationAuthReq as u32,
            P::ProtoOaGetAccountsByAccessTokenReq as u32,
            P::ProtoOaAccountAuthReq as u32
        ]
    );
    assert_cut(&server, &mut feed).await;

    session.fault_switches().toggle_data();
    assert_eq!(next_spot(&mut feed).await.symbol_id, 1);
    assert_eq!(next_spot(&mut feed).await.symbol_id, 2);
    let sub: Vec<ProtoOaSubscribeSpotsReq> = server.requests_on(1, P::ProtoOaSubscribeSpotsReq);
    assert_eq!(sub.len(), 1);
    assert_eq!(sub[0].symbol_id, [1, 2]);
    assert_eq!(sub[0].ctid_trader_account_id, 1);
    assert_eq!(sub[0].subscribe_to_spot_timestamp, Some(true));
    assert_eq!(session.state(), ConnState::Connected);
    assert_eq!(server.connections(), 2);
    assert_eq!(server.count(P::ProtoOaNewOrderReq as u32), 0);
}

#[tokio::test]
async fn resubscribing_during_a_cut_does_not_resend_the_symbol_on_restore() {
    let server = spawn(Script::default()).await;
    let session = connect(&server).await;
    let mut feed = session.subscribe_spot_feed();
    session.subscribe_spots(vec![1, 2]).await.unwrap();
    assert_eq!(next_spot(&mut feed).await.symbol_id, 1);
    assert_eq!(next_spot(&mut feed).await.symbol_id, 2);

    session.fault_switches().toggle_data();
    until(|| server.count(P::ProtoOaUnsubscribeSpotsReq as u32) == 1).await;
    assert_cut(&server, &mut feed).await;

    session.subscribe_spots(vec![1]).await.unwrap();
    assert_eq!(next_spot(&mut feed).await.symbol_id, 1);
    push_spot(&server, 2);
    push_spot(&server, 1);
    assert_eq!(next_spot(&mut feed).await.symbol_id, 1);

    session.fault_switches().toggle_data();
    assert_eq!(next_spot(&mut feed).await.symbol_id, 2);
    let subs: Vec<ProtoOaSubscribeSpotsReq> = server.requests_on(0, P::ProtoOaSubscribeSpotsReq);
    assert_eq!(subs.len(), 3);
    assert_eq!(subs[0].symbol_id, [1, 2]);
    assert_eq!(subs[1].symbol_id, [1]);
    assert_eq!(subs[2].symbol_id, [2]);
    assert_eq!(subs[2].ctid_trader_account_id, 1);
    assert_eq!(subs[2].subscribe_to_spot_timestamp, Some(true));
    push_spot(&server, 1);
    push_spot(&server, 2);
    assert_eq!(next_spot(&mut feed).await.symbol_id, 1);
    assert_eq!(next_spot(&mut feed).await.symbol_id, 2);
    assert_eq!(session.state(), ConnState::Connected);
    assert_eq!(server.connections(), 1);
    assert_eq!(server.count(P::ProtoOaNewOrderReq as u32), 0);
}

#[tokio::test]
async fn link_cut_closes_socket_delays_reconnection_and_loses_pending_answer() {
    let server = spawn(Script::default()).await;
    let session = connect(&server).await;
    let mut feed = session.subscribe_spot_feed();
    session.subscribe_spots(vec![1]).await.unwrap();
    assert_eq!(next_spot(&mut feed).await.symbol_id, 1);
    server.set_silent(vec![P::ProtoOaNewOrderReq as u32]);
    let pending = tokio::spawn({
        let session = session.clone();
        async move {
            session
                .request(
                    P::ProtoOaNewOrderReq as u32,
                    &ProtoOaNewOrderReq {
                        ctid_trader_account_id: 1,
                        symbol_id: 1,
                        order_type: ProtoOaOrderType::Market as i32,
                        trade_side: ProtoOaTradeSide::Buy as i32,
                        volume: 100_000,
                        ..Default::default()
                    },
                )
                .await
        }
    });
    until(|| server.count(P::ProtoOaNewOrderReq as u32) == 1).await;
    let started = Instant::now();
    session.fault_switches().cut_link();
    let error = timeout(WAIT, pending).await.unwrap().unwrap().unwrap_err();
    assert!(matches!(
        error,
        SessionError::UnknownOutcome {
            reason: UnknownReason::ConnectionLost,
            ..
        }
    ));
    assert_eq!(session.state(), ConnState::Disconnected);
    until(|| server.active_connections() == 0).await;
    assert_eq!(
        session.trader().await.unwrap_err(),
        SessionError::Disconnected
    );
    sleep(LINK_DELAY / 2).await;
    assert_eq!(server.accepted_connections(), 1);
    until(|| server.connections() == 2 && session.state() == ConnState::Connected).await;
    assert!(server.accepted_at(1).unwrap().duration_since(started) >= LINK_DELAY);
    assert_eq!(
        server.types_on(1),
        [
            P::ProtoOaApplicationAuthReq as u32,
            P::ProtoOaGetAccountsByAccessTokenReq as u32,
            P::ProtoOaAccountAuthReq as u32,
            P::ProtoOaSubscribeSpotsReq as u32
        ]
    );
    assert_eq!(next_spot(&mut feed).await.symbol_id, 1);
    assert_eq!(server.count(P::ProtoOaNewOrderReq as u32), 1);
}

#[tokio::test]
async fn queued_data_toggle_after_link_cut_is_applied_before_reconnect() {
    let server = spawn(Script::default()).await;
    let session = connect(&server).await;
    let mut feed = session.subscribe_spot_feed();
    session.subscribe_spots(vec![1, 2]).await.unwrap();
    next_spot(&mut feed).await;
    next_spot(&mut feed).await;
    let switches = session.fault_switches();
    switches.cut_link();
    switches.toggle_data();
    until(|| server.connections() == 2 && session.state() == ConnState::Connected).await;
    assert_eq!(server.count(P::ProtoOaSubscribeSpotsReq as u32), 1);
    assert_cut(&server, &mut feed).await;
    switches.toggle_data();
    assert_eq!(next_spot(&mut feed).await.symbol_id, 1);
    assert_eq!(next_spot(&mut feed).await.symbol_id, 2);
}

#[tokio::test]
async fn data_cut_during_reconnect_authorization_skips_the_cut_symbols() {
    let server = spawn(Script::default()).await;
    let session = connect(&server).await;
    let mut feed = session.subscribe_spot_feed();
    session.subscribe_spots(vec![1, 2]).await.unwrap();
    next_spot(&mut feed).await;
    next_spot(&mut feed).await;
    server
        .script
        .lock()
        .unwrap()
        .delay
        .push((P::ProtoOaAccountAuthReq as u32, Duration::from_millis(300)));
    server.kick();
    until(|| server.count(P::ProtoOaAccountAuthReq as u32) == 2).await;
    assert_eq!(session.state(), ConnState::Disconnected);
    session.fault_switches().toggle_data();
    until(|| session.state() == ConnState::Connected).await;
    assert_eq!(server.count(P::ProtoOaSubscribeSpotsReq as u32), 1);
    assert_cut(&server, &mut feed).await;
    session.fault_switches().toggle_data();
    assert_eq!(next_spot(&mut feed).await.symbol_id, 1);
    assert_eq!(next_spot(&mut feed).await.symbol_id, 2);
}

// Run the real signal checks in child test processes, with independent environments and signal dispositions.
const SIGNAL_CHILD: &str = "TICKBREW_TEST_SIGNAL_CHILD";

fn signal_self(name: &str) {
    assert!(
        Command::new("kill")
            .arg(name)
            .arg(std::process::id().to_string())
            .status()
            .unwrap()
            .success()
    );
}

#[tokio::test]
async fn signal_child() {
    let Ok(mode) = std::env::var(SIGNAL_CHILD) else {
        return;
    };
    let server = spawn(Script::default()).await;
    let dir = tempfile::tempdir().unwrap();
    let session = Session::connect(config(&server), creds(&dir))
        .await
        .unwrap();
    let mut feed = session.subscribe_spot_feed();
    session.subscribe_spots(vec![1]).await.unwrap();
    assert_eq!(next_spot(&mut feed).await.symbol_id, 1);
    signal_self("-USR1");
    if mode == "armed" {
        until(|| server.count(P::ProtoOaUnsubscribeSpotsReq as u32) == 1).await;
        push_spot(&server, 1);
        push_spot(&server, 99);
        assert_eq!(next_spot(&mut feed).await.symbol_id, 99);
        signal_self("-USR1");
        assert_eq!(next_spot(&mut feed).await.symbol_id, 1);
        signal_self("-USR2");
        until(|| session.state() == ConnState::Disconnected).await;
        until(|| server.active_connections() == 0).await;
        until(|| server.connections() == 2 && session.state() == ConnState::Connected).await;
        assert_eq!(next_spot(&mut feed).await.symbol_id, 1);
    } else {
        signal_self("-USR2");
        // Give a signal handler a chance to act, then observe the original session and spot feed.
        sleep(Duration::from_millis(100)).await;
        assert_eq!(session.state(), ConnState::Connected);
        assert_eq!(server.accepted_connections(), 1);
        assert_eq!(server.count(P::ProtoOaUnsubscribeSpotsReq as u32), 0);
        assert_eq!(server.count(P::ProtoOaSubscribeSpotsReq as u32), 1);
        push_spot(&server, 1);
        assert_eq!(next_spot(&mut feed).await.symbol_id, 1);
    }
}

#[test]
fn signals_act_only_in_an_armed_process() {
    let exe = std::env::current_exe().unwrap();
    let armed = Command::new(&exe)
        .args(["--exact", "signal_child", "--nocapture"])
        .env(SIGNAL_CHILD, "armed")
        .env(ENV_ARM, "1")
        .env(ENV_LINK_DELAY, "1")
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&armed.stderr);
    assert!(
        armed.status.success(),
        "{}\n{stderr}",
        String::from_utf8_lossy(&armed.stdout)
    );
    let lines: Vec<_> = stderr
        .lines()
        .filter(|line| line.starts_with("tickbrew fault="))
        .collect();
    assert_eq!(lines.len(), 3, "{stderr}");
    for (line, fault) in lines
        .iter()
        .zip(["data_cut_on", "data_cut_off", "link_cut"])
    {
        let ts = line
            .strip_prefix(&format!("tickbrew fault={fault} ts="))
            .unwrap()
            .strip_suffix(" symbols=1")
            .unwrap();
        assert!(ts.parse::<u128>().unwrap() > 0);
    }

    // Inherit ignored dispositions so an unarmed process can receive the actual signals and remain alive.
    let unarmed = Command::new("sh")
        .args(["-c", "trap '' USR1 USR2; exec \"$@\"", "sh"])
        .arg(&exe)
        .args(["--exact", "signal_child", "--nocapture"])
        .env(SIGNAL_CHILD, "unarmed")
        .env_remove(ENV_ARM)
        .env_remove(ENV_LINK_DELAY)
        .output()
        .unwrap();
    assert!(
        unarmed.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&unarmed.stdout),
        String::from_utf8_lossy(&unarmed.stderr)
    );
    assert!(!String::from_utf8_lossy(&unarmed.stderr).contains("tickbrew fault="));
}
