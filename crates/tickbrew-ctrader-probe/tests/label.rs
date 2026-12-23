//! The `--label-check` flow: what cTrader does with the order label (demo only).
mod common;

use std::time::Duration;

use common::*;
use ctrader_probe::{Options, ProbeError, run};
use serde_json::{Value, json};
use tickbrew_ctrader::pb::*;

const V: i64 = 100_000;

async fn go(
    mock: Mock,
) -> (
    Server,
    Result<ctrader_probe::Summary, ProbeError>,
    Vec<Value>,
) {
    let dir = scratch();
    let s = spawn(mock).await;
    let o = Options {
        url: s.url.clone(),
        account: Some(1),
        spot_window: Duration::from_millis(300),
        timeout: Duration::from_millis(400),
        heartbeat: Duration::from_secs(10),
        label_check: true,
        ..Options::default()
    };
    let mut out = Vec::new();
    let r = run(&o, &creds(&dir), &mut out).await;
    let lines = String::from_utf8(out)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    (s, r, lines)
}

fn model(f: impl FnOnce(&mut Hedge)) -> Mock {
    let mut h = Hedge {
        add_grows: true,
        ..Hedge::default()
    };
    f(&mut h);
    Mock {
        hedge: Some(h),
        ..Mock::default()
    }
}

/// The order requests the server saw, in order.
fn sent(s: &Server) -> Vec<String> {
    let log = s.log.lock().unwrap();
    log.iter()
        .filter_map(|m| {
            let t = m.payload_type;
            let b = m.payload.as_deref().unwrap_or_default();
            if t == P::ProtoOaNewOrderReq as u32 {
                let r = <ProtoOaNewOrderReq as prost::Message>::decode(b).unwrap();
                assert_eq!(r.trade_side, ProtoOaTradeSide::Buy as i32);
                let kind = if r.order_type == ProtoOaOrderType::Limit as i32 {
                    format!("limit@{}", r.limit_price.unwrap())
                } else {
                    "market".into()
                };
                Some(format!(
                    "new {kind} v={} pos={:?} label={:?}",
                    r.volume, r.position_id, r.label
                ))
            } else if t == P::ProtoOaClosePositionReq as u32 {
                let r = <ProtoOaClosePositionReq as prost::Message>::decode(b).unwrap();
                Some(format!("close {} v={}", r.position_id, r.volume))
            } else if t == P::ProtoOaCancelOrderReq as u32 {
                let r = <ProtoOaCancelOrderReq as prost::Message>::decode(b).unwrap();
                Some(format!("cancel {}", r.order_id))
            } else {
                None
            }
        })
        .collect()
}

fn summary(l: &[Value]) -> &Value {
    let s: Vec<_> = l.iter().filter(|v| v["event"] == "label_summary").collect();
    assert_eq!(s.len(), 1, "one summary");
    assert!(std::ptr::eq(s[0], l.last().unwrap()), "summary is last");
    s[0]
}

/// The labels in `field` after every step of one case.
fn step_labels(sum: &Value, case: &str, field: &str) -> Vec<(String, Vec<Value>)> {
    let c = sum["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["case"] == case)
        .unwrap_or_else(|| panic!("case {case} in {sum}"));
    c["steps"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            let labels = s[field]
                .as_array()
                .unwrap()
                .iter()
                .map(|p| p["label"].clone())
                .collect();
            (s["step"].as_str().unwrap().to_string(), labels)
        })
        .collect()
}

fn steps(v: &[(&str, &[Option<&str>])]) -> Vec<(String, Vec<Value>)> {
    v.iter()
        .map(|(n, l)| (n.to_string(), l.iter().map(|x| json!(x)).collect()))
        .collect()
}

/// `0.7 * bid` of the mock's last spot (1.10010), truncated to 5 digits.
const LIMIT: &str = "limit@0.77007";

#[tokio::test]
async fn the_full_sequence_records_the_labels_and_leaves_nothing() {
    let (s, r, l) = go(model(|_| {})).await;
    assert_eq!(r.unwrap().unknown, 0);
    assert_eq!(
        sent(&s),
        vec![
            format!("new market v={V} pos=None label=Some(\"tickbrew\")"),
            format!("new market v={V} pos=Some(1001) label=Some(\"other\")"),
            format!("close 1001 v={V}"),
            format!("close 1001 v={V}"),
            format!("new market v={V} pos=None label=None"),
            format!("new market v={V} pos=Some(1002) label=Some(\"tickbrew\")"),
            format!("close 1002 v={}", 2 * V),
            format!("new {LIMIT} v={V} pos=None label=Some(\"tickbrew\")"),
            "cancel 70".to_string(),
        ]
    );
    let sum = summary(&l);
    let t: &[Option<&str>] = &[Some("tickbrew")];
    assert_eq!(
        step_labels(sum, "A", "positions"),
        steps(&[
            ("open", t),
            ("add", t),
            ("partial_close", t),
            ("close", &[])
        ])
    );
    assert_eq!(
        step_labels(sum, "B", "positions"),
        steps(&[("open", &[None]), ("add", &[None]), ("close", &[])])
    );
    assert_eq!(
        step_labels(sum, "C", "orders"),
        steps(&[("limit", t), ("cancel", &[])])
    );
    assert_eq!(sum["left_open"], json!([]));
    assert_eq!(sum["positions_after"], json!([]));
    assert_eq!(sum["orders_after"], json!([]));
    // Each execution event records the labels, volumes and prices.
    let add = l
        .iter()
        .find(|v| v["event"] == "label_step" && v["request"]["label"] == "other")
        .unwrap();
    let filled = &add["answer"][1];
    assert_eq!(filled["positionLabel"], "tickbrew");
    assert_eq!(filled["orderLabel"], "other");
    assert_eq!(filled["positionVolume"], 2 * V);
    assert_eq!(filled["orderVolume"], V);
    assert_eq!(filled["positionPrice"], "1.10000");
    // A fresh reconcile after every step records volume and price.
    let rec: Vec<_> = l
        .iter()
        .filter(|v| v["event"] == "label_reconcile")
        .collect();
    assert_eq!(rec.len(), 9);
    assert_eq!(rec[1]["positions"][0]["volume"], 2 * V);
    assert_eq!(rec[1]["positions"][0]["price"], "1.10000");
    assert_eq!(rec[7]["orders"][0]["limitPrice"], "0.77007");
    assert_eq!(rec[7]["orders"][0]["volume"], V);
}

#[tokio::test]
async fn an_account_that_is_not_flat_sends_nothing() {
    for mock in [
        model(|h| h.preopened_position = true),
        model(|h| h.preopened_order = true),
    ] {
        let (s, r, _) = go(mock).await;
        match r {
            Err(ProbeError::Refused(m)) => assert!(m.contains("not flat"), "{m}"),
            other => panic!("{other:?}"),
        }
        assert_eq!(sent(&s), Vec::<String>::new());
    }
}

#[tokio::test]
async fn refused_on_a_live_account_before_any_order() {
    for live in [Some(true), None] {
        let (s, r, _) = go(Mock {
            accounts: vec![(1, live)],
            ..model(|_| {})
        })
        .await;
        assert!(matches!(r, Err(ProbeError::Refused(_))), "{r:?}");
        assert_eq!(sent(&s), Vec::<String>::new());
    }
}

#[tokio::test]
async fn an_add_that_opens_a_second_position_skips_the_partial_close_and_closes_both() {
    let (s, r, l) = go(model(|h| h.add_grows = false)).await;
    assert_eq!(r.unwrap().unknown, 0);
    assert_eq!(
        sent(&s)[2..4],
        [format!("close 1001 v={V}"), format!("close 1002 v={V}")]
    );
    let sum = summary(&l);
    let a = &sum["cases"][0];
    assert!(
        a["skipped"].as_str().unwrap().contains("partial close"),
        "{a}"
    );
    assert_eq!(
        step_labels(sum, "A", "positions")[1].1,
        [json!("tickbrew"), json!("other")]
    );
    assert_eq!(sum["left_open"], json!([]));
}

#[tokio::test]
async fn a_position_still_reported_after_the_close_stops_the_sequence() {
    let (s, r, l) = go(model(|h| h.close_reports_open = true)).await;
    assert!(r.unwrap().unknown >= 1);
    let sent = sent(&s);
    assert_eq!(
        sent.iter().filter(|x| x.starts_with("new")).count(),
        2,
        "{sent:?}"
    );
    assert!(!summary(&l)["left_open"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn a_rejected_add_stops_cleans_up_and_fails() {
    let (s, r, l) = go(model(|h| h.reject_add = true)).await;
    assert!(matches!(r, Err(ProbeError::Remote { .. })), "{r:?}");
    assert_eq!(sent(&s).len(), 3, "{:?}", sent(&s));
    assert_eq!(sent(&s)[2], format!("close 1001 v={V}"));
    let sum = summary(&l);
    assert_eq!(sum["left_open"], json!([]));
    assert_eq!(sum["positions_after"], json!([]));
}

#[tokio::test]
async fn an_error_response_on_the_add_still_cleans_up() {
    let (s, r, l) = go(model(|h| h.error_on_add = true)).await;
    assert!(matches!(r, Err(ProbeError::Remote { .. })), "{r:?}");
    assert_eq!(sent(&s)[2..], [format!("close 1001 v={V}")]);
    assert_eq!(summary(&l)["left_open"], json!([]));
}

#[tokio::test]
async fn a_lost_add_is_not_resent_and_the_reconciled_volume_is_closed() {
    let (s, r, l) = go(model(|h| h.silent_applied_add = true)).await;
    assert!(r.unwrap().unknown >= 1);
    assert_eq!(sent(&s).len(), 3, "{:?}", sent(&s));
    assert_eq!(sent(&s)[2], format!("close 1001 v={}", 2 * V));
    let sum = summary(&l);
    assert!(!sum["left_open"].as_array().unwrap().is_empty());
    assert_eq!(sum["positions_after"], json!([]));
}

#[tokio::test]
async fn a_lost_partial_close_is_never_followed_by_another_close() {
    let (s, r, l) = go(model(|h| h.silent_partial_close = true)).await;
    assert!(r.unwrap().unknown >= 1);
    assert_eq!(sent(&s).len(), 3, "{:?}", sent(&s));
    let sum = summary(&l);
    assert_eq!(sum["left_open"][0]["positionId"], 1001);
    assert_eq!(sum["positions_after"][0]["positionId"], 1001);
}

#[tokio::test]
async fn a_lost_limit_order_that_rests_is_cancelled_by_its_client_order_id() {
    let (s, r, l) = go(model(|h| h.silent_limit = true)).await;
    assert!(r.unwrap().unknown >= 1);
    assert_eq!(sent(&s).last().unwrap(), "cancel 70");
    let sum = summary(&l);
    assert!(!sum["left_open"].as_array().unwrap().is_empty());
    assert_eq!(sum["orders_after"], json!([]));
}

#[tokio::test]
async fn a_lost_cancel_is_not_resent_and_the_order_is_left_open() {
    let (s, r, l) = go(model(|h| h.silent_cancel = true)).await;
    assert!(r.unwrap().unknown >= 1);
    assert_eq!(s.count(P::ProtoOaCancelOrderReq), 1);
    let sum = summary(&l);
    let left = sum["left_open"].as_array().unwrap();
    assert!(left.iter().any(|x| x["orderId"] == 70), "{sum}");
}

#[tokio::test]
async fn without_a_positive_bid_no_limit_order_is_sent() {
    for mock in [
        Mock {
            no_spots: true,
            ..model(|_| {})
        },
        // One spot with a zero bid and one with only an ask.
        Mock {
            bid: 0,
            split_spots: true,
            ..model(|_| {})
        },
    ] {
        let (s, r, l) = go(mock).await;
        assert_eq!(r.unwrap().unknown, 0);
        let sent = sent(&s);
        assert!(!sent.iter().any(|x| x.contains("limit")), "{sent:?}");
        assert_eq!(sent.len(), 7);
        let c = &summary(&l)["cases"][2];
        assert_eq!(c["case"], "C");
        assert!(c["skipped"].as_str().unwrap().contains("bid"), "{c}");
    }
}

#[test]
fn flag_is_parsed_and_documented_in_the_help() {
    let bin = env!("CARGO_BIN_EXE_ctrader-probe");
    let help = std::process::Command::new(bin)
        .arg("--help")
        .output()
        .unwrap();
    let text = String::from_utf8(help.stdout).unwrap();
    assert!(text.contains("--label-check"), "{text}");
    let dir = scratch();
    let out = std::process::Command::new(bin)
        .args(["--label-check", "--config"])
        .arg(dir.path().join("missing.toml"))
        .output()
        .unwrap();
    assert_ne!(out.status.code(), Some(2));
    assert!(!String::from_utf8_lossy(&out.stderr).contains("unknown argument"));
}
