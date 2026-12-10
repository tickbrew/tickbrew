mod common;

use std::time::Duration;

use common::*;
use ctrader_probe::{Options, ProbeError, run};
use serde_json::Value;
use tickbrew_ctrader::pb::*;

fn opts(s: &Server) -> Options {
    Options {
        url: s.url.clone(),
        spot_window: Duration::from_millis(300),
        timeout: Duration::from_millis(400),
        heartbeat: Duration::from_secs(10),
        ..Options::default()
    }
}

async fn go(mock: Mock, tweak: impl FnOnce(&mut Options)) -> (Server, Result<ctrader_probe::Summary, ProbeError>, Vec<Value>) {
    let dir = scratch();
    let s = spawn(mock).await;
    let mut o = opts(&s);
    tweak(&mut o);
    let mut out = Vec::new();
    let r = run(&o, &creds(&dir), &mut out).await;
    let lines = String::from_utf8(out).unwrap().lines().map(|l| serde_json::from_str(l).unwrap()).collect();
    (s, r, lines)
}

fn events<'a>(l: &'a [Value], name: &str) -> Vec<&'a Value> {
    l.iter().filter(|v| v["event"] == name).collect()
}

#[tokio::test]
async fn handshake_lists_accounts_and_stops_without_account() {
    let (s, r, l) = go(Mock::default(), |_| {}).await;
    r.unwrap();
    assert_eq!(s.types(), vec![P::ProtoOaApplicationAuthReq as u32, P::ProtoOaGetAccountsByAccessTokenReq as u32]);
    let app: Vec<ProtoOaApplicationAuthReq> = s.requests(P::ProtoOaApplicationAuthReq);
    assert_eq!((app[0].client_id.as_str(), app[0].client_secret.as_str()), ("CID-SECRET", "CSEC-SECRET"));
    assert_eq!(events(&l, "application_authenticated").len(), 1);
    assert_eq!(events(&l, "account")[0]["ctidTraderAccountId"], 1);
    assert!(s.log.lock().unwrap().iter().all(|m| m.client_msg_id.is_some()));
}

#[tokio::test]
async fn live_account_is_refused_and_never_authenticated() {
    let mock = Mock { accounts: vec![(1, Some(false)), (2, Some(true))], ..Mock::default() };
    let (s, r, l) = go(mock.clone(), |_| {}).await;
    r.unwrap();
    assert_eq!(events(&l, "account_refused")[0]["ctidTraderAccountId"], 2);
    assert_eq!(events(&l, "account").len(), 1);
    // Even when passed with --account.
    let (s2, r2, _) = go(mock, |o| o.account = Some(2)).await;
    assert!(matches!(r2, Err(ProbeError::Refused(_))));
    assert_eq!(s.count(P::ProtoOaAccountAuthReq) + s2.count(P::ProtoOaAccountAuthReq), 0);
}

#[tokio::test]
async fn account_flow_converts_spots_symbol_trader_and_deals() {
    let (s, r, l) = go(Mock::default(), |o| o.account = Some(1)).await;
    r.unwrap();
    let spots = events(&l, "spot");
    assert_eq!(spots.len(), 2);
    assert_eq!((spots[0]["bid"].as_str(), spots[0]["ask"].as_str()), (Some("1.10000"), Some("1.10020")));
    assert_eq!(spots[0]["ts_ns"], 1_700_000_000_000_000_000i64);
    let t = events(&l, "trader")[0];
    assert_eq!((t["accountType"].as_str(), t["balance"].as_str(), t["moneyDigits"].as_u64()), (Some("HEDGED"), Some("100.53099944"), Some(8)));
    let sym = events(&l, "symbol")[0];
    assert_eq!((sym["digits"].as_i64(), sym["minVolume"].as_str()), (Some(5), Some("1000.00")));
    assert_eq!(events(&l, "reconcile").len(), 1);
    assert_eq!(events(&l, "deal")[0]["price"], "1.10000");
    assert_eq!(events(&l, "deal_offsets")[0]["offsetBy"][0]["dealId"], 9);
    assert_eq!(s.count(P::ProtoOaNewOrderReq), 0, "no order without --trade");
}

#[tokio::test]
async fn trade_places_far_limit_amends_one_tick_and_cancels() {
    let (s, r, l) = go(Mock::default(), |o| {
        o.account = Some(1);
        o.trade = true;
    })
    .await;
    r.unwrap();
    let new: Vec<ProtoOaNewOrderReq> = s.requests(P::ProtoOaNewOrderReq);
    assert_eq!(new.len(), 1);
    let n = &new[0];
    assert_eq!((n.order_type, n.trade_side, n.volume), (ProtoOaOrderType::Limit as i32, ProtoOaTradeSide::Buy as i32, 100_000));
    // Last bid is 1.10010: 10% below, truncated to 5 digits.
    assert_eq!(n.limit_price, Some(0.99009));
    assert!(n.client_order_id.as_deref().is_some_and(|c| !c.is_empty() && c.len() <= 50));
    let amend: Vec<ProtoOaAmendOrderReq> = s.requests(P::ProtoOaAmendOrderReq);
    assert_eq!((amend[0].order_id, amend[0].limit_price), (42, Some(0.99008)));
    let cancel: Vec<ProtoOaCancelOrderReq> = s.requests(P::ProtoOaCancelOrderReq);
    assert_eq!(cancel[0].order_id, 42);
    let kinds: Vec<_> = events(&l, "execution").iter().map(|e| e["executionType"].as_str().unwrap().to_string()).collect();
    assert_eq!(kinds, ["ORDER_ACCEPTED", "ORDER_REPLACED", "ORDER_CANCELLED"]);
    let types = s.types();
    let pos = |p: P| types.iter().position(|&t| t == p as u32).unwrap();
    assert!(pos(P::ProtoOaNewOrderReq) < pos(P::ProtoOaAmendOrderReq) && pos(P::ProtoOaAmendOrderReq) < pos(P::ProtoOaCancelOrderReq));
}

#[tokio::test]
async fn trade_is_refused_unless_the_server_reports_a_demo_account() {
    let mock = Mock { accounts: vec![(1, None)], ..Mock::default() };
    let (s, r, _) = go(mock, |o| {
        o.account = Some(1);
        o.trade = true;
    })
    .await;
    assert!(matches!(r, Err(ProbeError::Refused(_))));
    assert_eq!(s.count(P::ProtoOaNewOrderReq), 0);
}

#[tokio::test]
async fn missing_response_is_unknown_and_never_resent() {
    let mock = Mock { silent: vec![P::ProtoOaTraderReq as u32], ..Mock::default() };
    let (s, r, l) = go(mock, |o| o.account = Some(1)).await;
    assert_eq!(r.unwrap().unknown, 1);
    let u = events(&l, "unknown");
    assert_eq!((u[0]["request"].as_str(), u.len()), (Some("Trader"), 1));
    assert_eq!(s.count(P::ProtoOaTraderReq), 1);
}

#[tokio::test]
async fn unanswered_order_is_unknown_and_the_sequence_stops() {
    let mock = Mock { silent: vec![P::ProtoOaNewOrderReq as u32], ..Mock::default() };
    let (s, r, l) = go(mock, |o| {
        o.account = Some(1);
        o.trade = true;
    })
    .await;
    assert_eq!(r.unwrap().unknown, 1);
    assert_eq!(events(&l, "unknown")[0]["request"], "NewOrder");
    assert_eq!((s.count(P::ProtoOaNewOrderReq), s.count(P::ProtoOaAmendOrderReq), s.count(P::ProtoOaCancelOrderReq)), (1, 0, 0));
}

#[tokio::test]
async fn token_invalidation_stops_with_a_refresh_message() {
    let mock = Mock { invalidate_on: Some(P::ProtoOaSubscribeSpotsReq as u32), ..Mock::default() };
    let (_, r, _) = go(mock, |o| o.account = Some(1)).await;
    let e = r.unwrap_err();
    assert!(matches!(e, ProbeError::TokenInvalidated(_)));
    assert_eq!(e.exit_code(), 3);
    assert!(e.to_string().contains("refresh"));
    assert!(!e.to_string().contains("SECRET"));
}

#[tokio::test]
async fn heartbeats_are_sent_while_waiting() {
    let (s, r, _) = go(Mock::default(), |o| {
        o.account = Some(1);
        o.heartbeat = Duration::from_millis(60);
    })
    .await;
    r.unwrap();
    assert!(s.types().contains(&(ProtoPayloadType::HeartbeatEvent as u32)));
}
