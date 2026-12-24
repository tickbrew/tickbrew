//! The `--hedging-volume` flow: adding to a hedged position and a partial close (demo only).
mod common;

use std::time::Duration;

use common::*;
use ctrader_probe::{Options, ProbeError, run};
use serde_json::Value;
use tickbrew_ctrader::pb::*;

const V: i64 = 100_000;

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
        hedging_volume: true,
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

/// `(payload type, volume, position id)` of the order requests and reconciles the server saw.
fn sent(s: &Server) -> Vec<(u32, Option<i64>, Option<i64>)> {
    let log = s.log.lock().unwrap();
    log.iter()
        .filter_map(|m| {
            let t = m.payload_type;
            let b = m.payload.as_deref().unwrap();
            if t == P::ProtoOaNewOrderReq as u32 {
                let r = <ProtoOaNewOrderReq as prost::Message>::decode(b).unwrap();
                assert_eq!(r.order_type, ProtoOaOrderType::Market as i32);
                assert_eq!(r.trade_side, ProtoOaTradeSide::Buy as i32);
                Some((t, Some(r.volume), r.position_id))
            } else if t == P::ProtoOaClosePositionReq as u32 {
                let r = <ProtoOaClosePositionReq as prost::Message>::decode(b).unwrap();
                Some((t, Some(r.volume), Some(r.position_id)))
            } else if t == P::ProtoOaReconcileReq as u32 {
                Some((t, None, None))
            } else {
                None
            }
        })
        .collect()
}

const NEW: u32 = P::ProtoOaNewOrderReq as u32;
const CLOSE: u32 = P::ProtoOaClosePositionReq as u32;
const REC: u32 = P::ProtoOaReconcileReq as u32;

fn summary(l: &[Value]) -> &Value {
    let s = events(l, "hedging_summary");
    assert_eq!(s.len(), 1, "one summary");
    s[0]
}

fn case<'a>(sum: &'a Value, name: &str) -> &'a Value {
    sum["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["case"] == name)
        .unwrap_or_else(|| panic!("case {name} in {sum}"))
}

#[tokio::test]
async fn the_add_grows_the_position_then_partial_close_and_cleanup() {
    let mock = Mock {
        hedge: Some(Hedge {
            add_grows: true,
            ..Hedge::default()
        }),
        ..Mock::default()
    };
    let (s, r, l) = go(mock, |_| {}).await;
    assert_eq!(r.unwrap().unknown, 0);
    // Session reconcile, then the flow's: reconcile, open, add, partial close, cleanup, reconcile.
    assert_eq!(
        sent(&s),
        vec![
            (REC, None, None),
            (REC, None, None),
            (NEW, Some(V), None),
            (NEW, Some(V), Some(1001)),
            (CLOSE, Some(V), Some(1001)),
            (CLOSE, Some(V), Some(1001)),
            (REC, None, None),
        ]
    );
    let sum = summary(&l);
    assert_eq!(
        case(sum, "add_same_side")["classification"],
        "added_to_position"
    );
    assert_eq!(sum["left_open"], serde_json::json!([]));
    assert_eq!(sum["positions_before"], serde_json::json!([]));
    assert_eq!(sum["positions_after"], serde_json::json!([]));
    // The partial close step records the closing order's fields, the deal and the remaining volume.
    let steps = events(&l, "hedging_step");
    let partial = steps
        .iter()
        .find(|v| v["case"] == "partial_close")
        .expect("partial_close step");
    assert_eq!(partial["request"]["name"], "ClosePosition");
    assert_eq!(partial["request"]["volume"], V);
    let a = &partial["answer"][0];
    assert_eq!(a["closingOrder"], true);
    assert_eq!(a["orderPositionId"], 1001);
    assert_eq!(a["clientOrderId"], "closing-cid");
    assert_eq!(a["orderId"], 62);
    assert_eq!(a["deal"]["filledVolume"], V);
    assert_eq!(a["position"]["volume"], V);
    for st in &steps {
        assert!(st["case"].is_string() && st["request"].is_object());
    }
}

#[tokio::test]
async fn the_add_opens_a_new_position_so_one_double_position_is_opened() {
    let (s, r, l) = go(
        Mock {
            hedge: Some(Hedge::default()),
            ..Mock::default()
        },
        |_| {},
    )
    .await;
    assert_eq!(r.unwrap().unknown, 0);
    assert_eq!(
        sent(&s),
        vec![
            (REC, None, None),
            (REC, None, None),
            (NEW, Some(V), None),
            (NEW, Some(V), Some(1001)),
            (NEW, Some(2 * V), None),
            (CLOSE, Some(V), Some(1003)),
            (CLOSE, Some(V), Some(1001)),
            (CLOSE, Some(V), Some(1002)),
            (CLOSE, Some(V), Some(1003)),
            (REC, None, None),
        ]
    );
    let sum = summary(&l);
    assert_eq!(case(sum, "add_same_side")["classification"], "new_position");
    assert_eq!(sum["left_open"], serde_json::json!([]));
    assert!(
        events(&l, "hedging_step")
            .iter()
            .any(|v| v["case"] == "open_double")
    );
}

#[tokio::test]
async fn an_unanswered_partial_close_is_unknown_never_resent_and_left_open() {
    let mock = Mock {
        hedge: Some(Hedge {
            add_grows: true,
            silent_partial_close: true,
            ..Hedge::default()
        }),
        ..Mock::default()
    };
    let (s, r, l) = go(mock, |_| {}).await;
    assert!(
        r.unwrap().unknown >= 1,
        "unknown outcome raises the exit code"
    );
    let closes: Vec<_> = sent(&s).into_iter().filter(|x| x.0 == CLOSE).collect();
    assert_eq!(
        closes,
        vec![(CLOSE, Some(V), Some(1001))],
        "sent once, never resent"
    );
    let partial = events(&l, "hedging_step")
        .into_iter()
        .find(|v| v["case"] == "partial_close")
        .unwrap();
    assert_eq!(partial["answer"], "unknown");
    let sum = summary(&l);
    let left = sum["left_open"].as_array().unwrap();
    assert_eq!(left.len(), 1, "{left:?}");
    assert_eq!(left[0]["positionId"], 1001);
    assert_eq!(sum["positions_after"][0]["positionId"], 1001);
}

#[tokio::test]
async fn refused_on_a_live_account_before_any_order() {
    let (s, r, _) = go(
        Mock {
            accounts: vec![(1, Some(true))],
            ..Mock::default()
        },
        |_| {},
    )
    .await;
    assert!(matches!(r, Err(ProbeError::Refused(_))), "{r:?}");
    assert_eq!(s.count(P::ProtoOaNewOrderReq), 0);
    // An account without isLive counts as live.
    let (s, r, _) = go(
        Mock {
            accounts: vec![(1, None)],
            ..Mock::default()
        },
        |_| {},
    )
    .await;
    assert!(matches!(r, Err(ProbeError::Refused(_))), "{r:?}");
    assert_eq!(s.count(P::ProtoOaNewOrderReq), 0);
}

#[tokio::test]
async fn refused_without_a_positive_minimum_volume_before_any_order() {
    let (s, r, l) = go(
        Mock {
            min_volume: 0,
            hedge: Some(Hedge::default()),
            ..Mock::default()
        },
        |_| {},
    )
    .await;
    match r {
        Err(ProbeError::Refused(m)) => assert!(m.contains("minimum volume"), "{m}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(s.count(P::ProtoOaNewOrderReq), 0);
    assert!(events(&l, "hedging_summary").is_empty());
}

#[test]
fn flag_is_parsed_and_documented_in_the_help() {
    let bin = env!("CARGO_BIN_EXE_ctrader-probe");
    let help = std::process::Command::new(bin)
        .arg("--help")
        .output()
        .unwrap();
    let text = String::from_utf8(help.stdout).unwrap();
    assert!(text.contains("--hedging-volume"), "{text}");
    assert!(text.contains("minimum-volume"), "{text}");
    let dir = scratch();
    let out = std::process::Command::new(bin)
        .args(["--hedging-volume", "--config"])
        .arg(dir.path().join("missing.toml"))
        .output()
        .unwrap();
    assert_ne!(out.status.code(), Some(2));
    assert!(!String::from_utf8_lossy(&out.stderr).contains("unknown argument"));
}

#[tokio::test]
async fn an_unanswered_add_skips_the_double_position_and_the_partial_close() {
    let mock = Mock {
        hedge: Some(Hedge {
            silent_add: true,
            ..Hedge::default()
        }),
        ..Mock::default()
    };
    let (s, r, l) = go(mock, |_| {}).await;
    assert!(
        r.unwrap().unknown >= 1,
        "unknown outcome raises the exit code"
    );
    let sent = sent(&s);
    assert_eq!(
        sent.iter().filter(|x| x.0 == NEW).count(),
        2,
        "open and add only"
    );
    // Only the cleanup close of P1 (its confirmed volume); no partial close.
    let closes: Vec<_> = sent.iter().filter(|x| x.0 == CLOSE).collect();
    assert_eq!(closes, vec![&(CLOSE, Some(V), Some(1001))]);
    let sum = summary(&l);
    assert_eq!(case(sum, "add_same_side")["classification"], "unknown");
    assert_eq!(case(sum, "partial_close")["skipped"], "add outcome unknown");
    assert!(
        !events(&l, "hedging_step")
            .iter()
            .any(|v| v["case"] == "open_double" || v["case"] == "partial_close")
    );
    assert!(!sum["left_open"].as_array().unwrap().is_empty());
}

fn hedge(f: impl FnOnce(&mut Hedge)) -> Mock {
    let mut h = Hedge::default();
    f(&mut h);
    Mock {
        hedge: Some(h),
        ..Mock::default()
    }
}

fn news(s: &Server) -> usize {
    s.count(P::ProtoOaNewOrderReq)
}

#[tokio::test]
async fn a_rejected_add_is_classified_then_the_double_position_and_partial_close_proceed() {
    let (s, r, l) = go(hedge(|h| h.reject_add = true), |_| {}).await;
    assert_eq!(r.unwrap().unknown, 0);
    let sum = summary(&l);
    assert_eq!(case(sum, "add_same_side")["classification"], "rejected");
    assert_eq!(news(&s), 3, "open, add, open_double");
    assert!(
        events(&l, "hedging_step")
            .iter()
            .any(|v| v["case"] == "partial_close")
    );
    assert_eq!(sum["left_open"], serde_json::json!([]));
}

#[tokio::test]
async fn an_error_response_on_the_add_still_cleans_up_and_emits_the_summary() {
    let (s, r, l) = go(hedge(|h| h.error_on_add = true), |_| {}).await;
    assert!(matches!(r, Err(ProbeError::Remote { .. })), "{r:?}");
    let closes: Vec<_> = sent(&s).into_iter().filter(|x| x.0 == CLOSE).collect();
    assert_eq!(
        closes,
        vec![(CLOSE, Some(V), Some(1001))],
        "P1 closed in cleanup"
    );
    let sum = summary(&l);
    assert_eq!(sum["left_open"], serde_json::json!([]));
    assert_eq!(sum["positions_after"], serde_json::json!([]));
}

#[tokio::test]
async fn an_accepted_only_open_sends_nothing_more_and_is_left_open() {
    let (s, r, l) = go(hedge(|h| h.accepted_only_order = Some(0)), |_| {}).await;
    assert!(r.unwrap().unknown >= 1);
    assert_eq!(news(&s), 1);
    assert_eq!(s.count(P::ProtoOaClosePositionReq), 0);
    let sum = summary(&l);
    assert!(!sum["left_open"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn an_accepted_only_add_is_unknown_and_skips_case_three() {
    let (s, r, l) = go(hedge(|h| h.accepted_only_order = Some(1)), |_| {}).await;
    assert!(r.unwrap().unknown >= 1);
    assert_eq!(news(&s), 2);
    let sum = summary(&l);
    assert_eq!(case(sum, "add_same_side")["classification"], "unknown");
    assert_eq!(case(sum, "partial_close")["skipped"], "add outcome unknown");
}

#[tokio::test]
async fn an_accepted_only_partial_close_is_never_followed_by_a_second_close() {
    let (s, r, l) = go(
        hedge(|h| {
            h.add_grows = true;
            h.accepted_only_partial_close = true;
        }),
        |_| {},
    )
    .await;
    assert!(r.unwrap().unknown >= 1);
    assert_eq!(
        s.count(P::ProtoOaClosePositionReq),
        1,
        "only the partial close"
    );
    let sum = summary(&l);
    let left = sum["left_open"].as_array().unwrap();
    assert!(left.iter().any(|x| x["positionId"] == 1001), "{left:?}");
}

#[tokio::test]
async fn a_close_whose_position_stays_open_is_left_open_with_its_volume() {
    let (_, r, l) = go(
        hedge(|h| {
            h.add_grows = true;
            h.close_reports_open = true;
        }),
        |_| {},
    )
    .await;
    assert!(r.unwrap().unknown >= 1);
    let left = summary(&l)["left_open"].as_array().unwrap().clone();
    assert!(
        left.iter()
            .any(|x| x["positionId"] == 1001 && x["volume"] == V),
        "{left:?}"
    );
}

#[tokio::test]
async fn an_unknown_reconcile_before_the_first_order_sends_no_order() {
    // The session's own reconcile is silent: an unknown outcome already exists.
    let (s, r, l) = go(
        Mock {
            silent: vec![P::ProtoOaReconcileReq as u32],
            hedge: Some(Hedge::default()),
            ..Mock::default()
        },
        |_| {},
    )
    .await;
    assert!(r.unwrap().unknown >= 1);
    assert_eq!(news(&s), 0);
    assert_eq!(summary(&l)["positions_before"], Value::Null);
    // Only the flow's own reconcile is silent.
    let (s, r, l) = go(hedge(|h| h.silent_reconcile_from = Some(1)), |_| {}).await;
    assert!(r.unwrap().unknown >= 1);
    assert_eq!(news(&s), 0);
    assert_eq!(summary(&l)["positions_before"], Value::Null);
}

#[tokio::test]
async fn an_overflowing_double_volume_is_refused_before_any_order() {
    let (s, r, _) = go(
        Mock {
            min_volume: i64::MAX,
            hedge: Some(Hedge::default()),
            ..Mock::default()
        },
        |_| {},
    )
    .await;
    assert!(matches!(r, Err(ProbeError::Refused(_))), "{r:?}");
    assert_eq!(news(&s), 0);
}

#[tokio::test]
async fn the_deal_price_is_a_decimal_string() {
    let (_, _, l) = go(hedge(|h| h.add_grows = true), |_| {}).await;
    let partial = events(&l, "hedging_step")
        .into_iter()
        .find(|v| v["case"] == "partial_close")
        .unwrap();
    assert_eq!(partial["answer"][0]["deal"]["executionPrice"], "1.10005");
}

#[tokio::test]
async fn real_two_event_closes_leave_nothing_open() {
    let mock = Mock {
        close_two_events: true,
        hedge: Some(Hedge {
            add_grows: true,
            ..Hedge::default()
        }),
        ..Mock::default()
    };
    let (s, r, l) = go(mock, |_| {}).await;
    assert_eq!(r.unwrap().unknown, 0);
    assert_eq!(summary(&l)["left_open"], serde_json::json!([]));
    assert_eq!(
        s.count(P::ProtoOaClosePositionReq),
        2,
        "partial close and one cleanup close"
    );
}

#[tokio::test]
async fn a_two_event_partial_close_keeps_the_remaining_volume_tracked() {
    let mock = Mock {
        close_two_events: true,
        hedge: Some(Hedge {
            add_grows: true,
            ..Hedge::default()
        }),
        ..Mock::default()
    };
    let (s, _, _) = go(mock, |_| {}).await;
    let closes: Vec<_> = sent(&s).into_iter().filter(|x| x.0 == CLOSE).collect();
    assert_eq!(
        closes,
        vec![(CLOSE, Some(V), Some(1001)), (CLOSE, Some(V), Some(1001))],
        "the partial close, then the cleanup close of the remaining v, once"
    );
}
