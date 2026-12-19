//! The `--stops-beyond-market` flow: how cTrader answers stops already beyond the market.
mod common;

use std::time::Duration;

use common::*;
use ctrader_probe::{Options, ProbeError, run};
use serde_json::Value;
use tickbrew_ctrader::pb::*;

async fn go(
    mock: Mock,
    tweak: impl FnOnce(&mut Options),
) -> (
    Server,
    Result<ctrader_probe::Summary, ProbeError>,
    Vec<Value>,
) {
    let dir = scratch();
    let s = spawn(mock).await;
    let mut o = Options {
        url: s.url.clone(),
        account: Some(1),
        spot_window: Duration::from_millis(300),
        timeout: Duration::from_millis(400),
        heartbeat: Duration::from_secs(10),
        stops_beyond_market: true,
        ..Options::default()
    };
    tweak(&mut o);
    let mut out = Vec::new();
    let r = run(&o, &creds(&dir), &mut out).await;
    let lines = String::from_utf8(out)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    (s, r, lines)
}

fn events<'a>(l: &'a [Value], name: &str) -> Vec<&'a Value> {
    l.iter().filter(|v| v["event"] == name).collect()
}

/// The trading requests the server saw, in order.
fn trading(s: &Server) -> Vec<u32> {
    let trading = [
        P::ProtoOaNewOrderReq,
        P::ProtoOaAmendOrderReq,
        P::ProtoOaCancelOrderReq,
        P::ProtoOaAmendPositionSltpReq,
        P::ProtoOaClosePositionReq,
    ]
    .map(|p| p as u32);
    s.types()
        .into_iter()
        .filter(|t| trading.contains(t))
        .collect()
}

fn px(v: Option<f64>) -> String {
    format!("{:.5}", v.unwrap())
}

#[test]
fn flag_is_parsed_and_documented_in_the_help() {
    let bin = env!("CARGO_BIN_EXE_ctrader-probe");
    let help = std::process::Command::new(bin)
        .arg("--help")
        .output()
        .unwrap();
    let text = String::from_utf8(help.stdout).unwrap();
    assert!(help.status.success());
    assert!(text.contains("--stops-beyond-market"), "{text}");
    assert!(text.contains("never on a live account"), "{text}");
    // The flag is known: the run fails later (no credentials file), not with a usage error.
    let dir = scratch();
    let out = std::process::Command::new(bin)
        .args(["--stops-beyond-market", "--config"])
        .arg(dir.path().join("missing.toml"))
        .output()
        .unwrap();
    assert_ne!(out.status.code(), Some(2));
    assert!(!String::from_utf8_lossy(&out.stderr).contains("unknown argument"));
}

#[tokio::test]
async fn sends_exactly_the_stop_cases_in_order_with_the_right_prices() {
    let (s, r, l) = go(Mock::default(), |_| {}).await;
    assert_eq!(r.unwrap().unknown, 0);
    assert_eq!(
        trading(&s),
        [
            P::ProtoOaNewOrderReq,    // buy stop below the ask
            P::ProtoOaCancelOrderReq, // it rested
            P::ProtoOaNewOrderReq,    // sell stop above the bid
            P::ProtoOaCancelOrderReq, // it rested
            P::ProtoOaNewOrderReq,    // buy stop far above the ask
            P::ProtoOaAmendOrderReq,  // amended below the ask
            P::ProtoOaCancelOrderReq, // it rested
            P::ProtoOaNewOrderReq,    // the one market buy
            P::ProtoOaAmendPositionSltpReq,
            P::ProtoOaClosePositionReq, // still open: closed
        ]
        .map(|p| p as u32)
    );
    // Fake spots end at bid 1.10010, ask 1.10030; pip position 4 (10 pips = 0.0010).
    let new: Vec<ProtoOaNewOrderReq> = s.requests(P::ProtoOaNewOrderReq);
    let kinds: Vec<_> = new.iter().map(|n| (n.order_type, n.trade_side)).collect();
    let stop = ProtoOaOrderType::Stop as i32;
    let (buy, sell) = (ProtoOaTradeSide::Buy as i32, ProtoOaTradeSide::Sell as i32);
    assert_eq!(
        kinds,
        vec![
            (stop, buy),
            (stop, sell),
            (stop, buy),
            (ProtoOaOrderType::Market as i32, buy)
        ]
    );
    assert!(new.iter().all(|n| n.volume == 100_000), "minimum volume");
    assert_eq!(px(new[0].stop_price), "1.09930"); // ask - 10 pips
    assert_eq!(px(new[1].stop_price), "1.10110"); // bid + 10 pips
    assert_eq!(px(new[2].stop_price), "1.10530"); // ask + 50 pips
    assert_eq!(new[3].stop_price, None);
    let amend: Vec<ProtoOaAmendOrderReq> = s.requests(P::ProtoOaAmendOrderReq);
    assert_eq!(
        (amend[0].order_id, px(amend[0].stop_price)),
        (50, "1.09930".into())
    );
    let sl: Vec<ProtoOaAmendPositionSltpReq> = s.requests(P::ProtoOaAmendPositionSltpReq);
    assert_eq!(
        (sl[0].position_id, px(sl[0].stop_loss)),
        (77, "1.10110".into())
    );
    let close: Vec<ProtoOaClosePositionReq> = s.requests(P::ProtoOaClosePositionReq);
    assert_eq!((close[0].position_id, close[0].volume), (77, 100_000));
    let cancels: Vec<ProtoOaCancelOrderReq> = s.requests(P::ProtoOaCancelOrderReq);
    assert!(cancels.iter().all(|c| c.order_id == 50));

    // One JSON line per step with the request and the answer.
    let steps = events(&l, "stops_step");
    assert_eq!(steps.len(), 10);
    let first = steps[0];
    assert_eq!(first["request"]["type"], "STOP");
    assert_eq!(first["request"]["side"], "BUY");
    assert_eq!(first["request"]["stopPrice"], "1.09930");
    assert_eq!(first["answer"][0]["executionType"], "ORDER_ACCEPTED");
    let last = steps[9];
    assert_eq!(last["request"]["positionId"], 77);
    assert_eq!(last["answer"][0]["executionType"], "ORDER_FILLED");
    let sum = events(&l, "stops_summary");
    assert_eq!(sum.len(), 1);
    assert_eq!(sum[0]["left_open"].as_array().unwrap().len(), 0);
    assert_eq!(sum[0]["cases"].as_array().unwrap().len(), 4);
}

#[tokio::test]
async fn market_order_only_with_the_flag_and_trade_runs_first() {
    let (s, r, _) = go(Mock::default(), |o| {
        o.stops_beyond_market = false;
        o.trade = true;
    })
    .await;
    r.unwrap();
    let new: Vec<ProtoOaNewOrderReq> = s.requests(P::ProtoOaNewOrderReq);
    assert_eq!(new.len(), 1);
    assert_eq!(new[0].order_type, ProtoOaOrderType::Limit as i32);
    assert_eq!(s.count(P::ProtoOaClosePositionReq), 0);
    assert_eq!(s.count(P::ProtoOaAmendPositionSltpReq), 0);

    let (s, r, _) = go(Mock::default(), |o| o.trade = true).await;
    r.unwrap();
    let new: Vec<ProtoOaNewOrderReq> = s.requests(P::ProtoOaNewOrderReq);
    assert_eq!(new[0].order_type, ProtoOaOrderType::Limit as i32);
    assert_eq!(new.len(), 5);
    let markets = new
        .iter()
        .filter(|n| n.order_type == ProtoOaOrderType::Market as i32)
        .count();
    assert_eq!(markets, 1);
    // trade: new, amend, cancel; then the stop flow starts with a NewOrder.
    assert_eq!(
        trading(&s)[..3],
        [
            P::ProtoOaNewOrderReq,
            P::ProtoOaAmendOrderReq,
            P::ProtoOaCancelOrderReq
        ]
        .map(|p| p as u32)
    );

    let (s, r, _) = go(Mock::default(), |o| o.stops_beyond_market = false).await;
    r.unwrap();
    assert_eq!(s.count(P::ProtoOaNewOrderReq), 0, "neither flag, no order");
}

#[tokio::test]
async fn rejection_and_order_error_are_printed_verbatim() {
    let mock = Mock {
        stop_new: StopNew::Reject,
        ..Mock::default()
    };
    let (s, r, l) = go(mock, |_| {}).await;
    r.unwrap();
    let steps = events(&l, "stops_step");
    assert_eq!(steps[0]["answer"][0]["executionType"], "ORDER_REJECTED");
    assert_eq!(steps[0]["answer"][0]["errorCode"], "TRADING_BAD_STOPS");
    // Nothing rests, so nothing is cancelled and there is no amend.
    assert_eq!(s.count(P::ProtoOaCancelOrderReq), 0);
    assert_eq!(s.count(P::ProtoOaAmendOrderReq), 0);

    let mock = Mock {
        stop_new: StopNew::OrderError,
        ..Mock::default()
    };
    let (s, r, l) = go(mock, |_| {}).await;
    r.unwrap();
    let a = &events(&l, "stops_step")[0]["answer"][0];
    assert_eq!(a["kind"], "order_error");
    assert_eq!(a["errorCode"], "TRADING_BAD_STOPS");
    assert_eq!(a["description"], "stop is beyond the market");
    assert_eq!(s.count(P::ProtoOaCancelOrderReq), 0);

    let mock = Mock {
        sl: SlAnswer::OrderError,
        ..Mock::default()
    };
    let (_, r, l) = go(mock, |_| {}).await;
    r.unwrap();
    let steps = events(&l, "stops_step");
    let sl = steps
        .iter()
        .find(|s| s["request"]["name"] == "AmendPositionSLTP")
        .unwrap();
    assert_eq!(sl["answer"][0]["errorCode"], "TRADING_BAD_STOPS");
}

#[tokio::test]
async fn missing_answer_is_unknown_never_resent_and_counted() {
    let mock = Mock {
        silent: vec![P::ProtoOaNewOrderReq as u32],
        ..Mock::default()
    };
    let (s, r, l) = go(mock, |_| {}).await;
    // Four new orders, each unanswered, each sent once.
    assert_eq!(r.unwrap().unknown, 4);
    assert_eq!(s.count(P::ProtoOaNewOrderReq), 4);
    assert_eq!(s.count(P::ProtoOaCancelOrderReq), 0);
    let steps = events(&l, "stops_step");
    assert_eq!(steps[0]["answer"], "unknown");
    // The market order's position is not known: nothing to close or amend.
    assert_eq!(s.count(P::ProtoOaAmendPositionSltpReq), 0);
    assert_eq!(s.count(P::ProtoOaClosePositionReq), 0);
    let sum = events(&l, "stops_summary")[0];
    assert_eq!(sum["cases"][0]["outcome"], "unknown");
    assert!(!sum["left_open"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn unknown_close_leaves_the_position_open_in_the_summary() {
    let mock = Mock {
        silent: vec![P::ProtoOaClosePositionReq as u32],
        ..Mock::default()
    };
    let (s, r, l) = go(mock, |_| {}).await;
    assert_eq!(r.unwrap().unknown, 1);
    assert_eq!(s.count(P::ProtoOaClosePositionReq), 1, "never resent");
    let sum = events(&l, "stops_summary")[0];
    assert_eq!(sum["left_open"][0]["positionId"], 77);
}

#[tokio::test]
async fn cleanup_closes_filled_positions_and_skips_the_one_a_stop_loss_closed() {
    let mock = Mock {
        stop_new: StopNew::Fill,
        ..Mock::default()
    };
    let (s, r, l) = go(mock, |_| {}).await;
    assert_eq!(r.unwrap().unknown, 0);
    let close: Vec<ProtoOaClosePositionReq> = s.requests(P::ProtoOaClosePositionReq);
    let ids: Vec<_> = close.iter().map(|c| (c.position_id, c.volume)).collect();
    assert_eq!(
        ids,
        vec![
            (600, 100_000),
            (600, 100_000),
            (600, 100_000),
            (77, 100_000)
        ]
    );
    // Filled orders never rest: no cancel, no amend.
    assert_eq!(s.count(P::ProtoOaCancelOrderReq), 0);
    assert_eq!(s.count(P::ProtoOaAmendOrderReq), 0);
    assert_eq!(
        events(&l, "stops_summary")[0]["left_open"]
            .as_array()
            .unwrap()
            .len(),
        0
    );

    let mock = Mock {
        sl: SlAnswer::ReplacedThenClosed,
        ..Mock::default()
    };
    let (s, r, l) = go(mock, |_| {}).await;
    r.unwrap();
    assert_eq!(s.count(P::ProtoOaClosePositionReq), 0);
    let steps = events(&l, "stops_step");
    let sl = steps
        .iter()
        .find(|s| s["request"]["name"] == "AmendPositionSLTP")
        .unwrap();
    assert_eq!(sl["answer"][0]["executionType"], "ORDER_REPLACED");
    assert_eq!(sl["answer"][1]["executionType"], "ORDER_FILLED");
}

#[tokio::test]
async fn live_account_is_refused_before_any_trading_request() {
    let mock = Mock {
        accounts: vec![(1, None)],
        ..Mock::default()
    };
    let (s, r, _) = go(mock, |_| {}).await;
    assert!(matches!(r, Err(ProbeError::Refused(_))));
    assert!(trading(&s).is_empty());
    let mock = Mock {
        accounts: vec![(1, Some(true))],
        ..Mock::default()
    };
    let (s, r, _) = go(mock, |_| {}).await;
    assert!(matches!(r, Err(ProbeError::Refused(_))));
    assert!(trading(&s).is_empty());
}

#[tokio::test]
async fn fill_delivered_in_the_cancel_answer_is_closed_with_its_volume() {
    let mock = Mock {
        cancel_fills: Some(100_000),
        ..Mock::default()
    };
    let (s, r, l) = go(mock, |_| {}).await;
    assert_eq!(r.unwrap().unknown, 0);
    let close: Vec<ProtoOaClosePositionReq> = s.requests(P::ProtoOaClosePositionReq);
    let ids: Vec<_> = close.iter().map(|c| (c.position_id, c.volume)).collect();
    // Three cancels filled (700), plus the market position 77; never a volume of 0.
    assert_eq!(
        ids,
        vec![
            (700, 100_000),
            (700, 100_000),
            (700, 100_000),
            (77, 100_000)
        ]
    );
    // A cancel answered ORDER_FILLED is not an order left open.
    let sum = events(&l, "stops_summary")[0];
    assert!(sum["left_open"].as_array().unwrap().is_empty(), "{sum}");
}

#[tokio::test]
async fn unknown_fill_volume_is_reported_not_closed_with_zero() {
    let mock = Mock {
        cancel_fills: Some(0),
        ..Mock::default()
    };
    let (s, r, l) = go(mock, |_| {}).await;
    let close: Vec<ProtoOaClosePositionReq> = s.requests(P::ProtoOaClosePositionReq);
    assert!(close.iter().all(|c| c.volume > 0));
    let left = events(&l, "stops_summary")[0]["left_open"]
        .as_array()
        .unwrap()
        .clone();
    assert!(left.iter().any(|x| x["positionId"] == 700), "{left:?}");
    assert!(r.unwrap().unknown > 0, "nonzero exit");
}

#[tokio::test]
async fn rejected_close_leaves_the_position_open_and_the_exit_nonzero() {
    let mock = Mock {
        close_error: true,
        ..Mock::default()
    };
    let (s, r, l) = go(mock, |_| {}).await;
    assert_eq!(s.count(P::ProtoOaClosePositionReq), 1, "never resent");
    let sum = events(&l, "stops_summary")[0];
    assert_eq!(sum["left_open"][0]["positionId"], 77);
    assert_eq!(
        sum["left_open"][0]["state"],
        "ORDER_ERROR:TRADING_BAD_STOPS"
    );
    assert!(
        r.unwrap().unknown > 0,
        "any left_open makes the exit nonzero"
    );
}

#[tokio::test]
async fn a_clean_two_event_close_leaves_nothing_open() {
    // cTrader answers a close ORDER_ACCEPTED (position still open) then ORDER_FILLED (closed).
    let mock = Mock {
        close_two_events: true,
        ..Mock::default()
    };
    let (_, r, l) = go(mock, |_| {}).await;
    assert_eq!(r.unwrap().unknown, 0);
    let sum = events(&l, "stops_summary");
    assert_eq!(
        sum[0]["left_open"].as_array().unwrap().len(),
        0,
        "{:?}",
        sum[0]
    );
}
