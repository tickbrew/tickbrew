//! `--hedging-volume` (demo only): how cTrader treats volume on a hedged position. Measures a
//! same-side market order carrying the `positionId` of an open position, and a partial
//! `ClosePositionReq` by volume. Every step prints one JSON line with the request and cTrader's
//! exact answer; an outcome that never arrives is `unknown` and nothing is resent.

use serde_json::{Value, json};
use tickbrew_ctrader::pb::*;

use crate::conn::{Conn, Got, Ids};
use crate::flow::{now_ms, reconcile_state, valid_digits};
use crate::stops::{Answers, Flow, labels, positions};
use crate::{ProbeError, ProbeError::Refused};

/// Sends one BUY market order (optionally carrying `position_id`) and tracks its positions.
async fn market_buy(
    fl: &mut Flow,
    c: &mut Conn<'_>,
    case: &str,
    volume: i64,
    position_id: Option<i64>,
) -> Result<Answers, ProbeError> {
    let cid = format!(
        "tbhedge-{}-{}",
        now_ms(),
        c.unknown + fl.cases.len() + fl.open.len()
    );
    let req = ProtoOaNewOrderReq {
        ctid_trader_account_id: fl.id,
        symbol_id: fl.symbol_id,
        order_type: ProtoOaOrderType::Market as i32,
        trade_side: ProtoOaTradeSide::Buy as i32,
        volume,
        position_id,
        client_order_id: Some(cid.clone()),
        ..Default::default()
    };
    let desc = json!({"type":"MARKET","side":"BUY","volume":volume,"positionId":position_id});
    let ids = Ids {
        client_order_id: Some(&cid),
        ..Default::default()
    };
    let a = fl
        .step(
            c,
            case,
            "NewOrder",
            ProtoOaPayloadType::ProtoOaNewOrderReq,
            &req,
            desc,
            ids,
            false,
        )
        .await?;
    if a.is_none() {
        fl.left_open
            .push(json!({"clientOrderId":cid,"state":"unknown"}));
    }
    fl.track(&a);
    Ok(a)
}

/// How cTrader answered the add: see the feature document, S3.
fn classify_add(a: &Answers, p1: i64, v: i64) -> &'static str {
    let Some(answers) = a else {
        return "unknown";
    };
    let ps = positions(a);
    if ps.iter().any(|&(id, vol, _, _)| id == p1 && vol == 2 * v) {
        "added_to_position"
    } else if ps.iter().any(|&(id, ..)| id != p1) {
        "new_position"
    } else if answers.iter().any(|g| match g {
        Got::Err(_) => true,
        Got::Exec(e) => e.execution_type == ProtoOaExecutionType::OrderRejected as i32,
    }) {
        "rejected"
    } else {
        "unclassified"
    }
}

pub(crate) async fn run(c: &mut Conn<'_>, id: i64, sym: &ProtoOaSymbol) -> Result<(), ProbeError> {
    let d = valid_digits(sym.digits)?;
    let v = sym
        .min_volume
        .filter(|&v| v > 0)
        .ok_or_else(|| Refused("symbol has no positive minimum volume".into()))?;
    let mut fl = Flow::new(id, sym.symbol_id, v, d, "hedging_step");
    fl.detail = true;

    let before = reconcile_state(c, id).await?;

    // Case 1: open one minimum-volume position.
    let a = market_buy(&mut fl, c, "open", v, None).await?;
    let p1 = positions(&a).first().map(|&(p, ..)| p);
    fl.case("open", &[("NewOrder", labels(&a))]);

    if let Some(p1) = p1 {
        // Case 2: add to it with a same-side market order carrying its position id.
        let a = market_buy(&mut fl, c, "add_same_side", v, Some(p1)).await?;
        let class = classify_add(&a, p1, v);
        fl.case("add_same_side", &[("NewOrder", labels(&a))]);
        if let Some(last) = fl.cases.last_mut() {
            last["classification"] = class.into();
        }

        // Case 3 runs only when the add's outcome is known: nothing more is opened on top of a
        // state this flow does not know.
        if matches!(class, "unknown" | "unclassified") {
            fl.cases
                .push(json!({"case":"partial_close","skipped":"add outcome unknown"}));
            fl.cleanup(c, "cleanup").await?;
            return finish(c, id, fl, before).await;
        }

        // Case 3: partial close by `v` of a position holding `2v`.
        let target = if class == "added_to_position" {
            positions(&a)
                .iter()
                .any(|&(x, vol, ..)| x == p1 && vol == 2 * v)
                .then_some(p1)
        } else {
            None
        };
        let target = match target {
            Some(t) => Some(t),
            None => {
                let a = market_buy(&mut fl, c, "open_double", 2 * v, None).await?;
                fl.case("open_double", &[("NewOrder", labels(&a))]);
                positions(&a).first().map(|&(p, ..)| p)
            }
        };
        if let Some(pid) = target {
            partial_close(&mut fl, c, pid, v).await?;
        }
    }

    // Case 4: close everything this flow opened, with the latest volume seen for each.
    fl.cleanup(c, "cleanup").await?;
    finish(c, id, fl, before).await
}

/// Final reconcile, `left_open` from what appeared during the run, and the summary line.
type State = Option<(Vec<Value>, Vec<Value>)>;

async fn finish(c: &mut Conn<'_>, id: i64, mut fl: Flow, before: State) -> Result<(), ProbeError> {
    let after = reconcile_state(c, id).await?;
    if let (Some((bp, bo)), Some((ap, ao))) = (&before, &after) {
        let known = |l: &[Value], key: &str, x: &Value| l.iter().any(|y| y[key] == x[key]);
        for p in ap.iter().filter(|p| !known(bp, "positionId", p)) {
            if !known(&fl.left_open, "positionId", p) {
                fl.left_open.push(json!({"positionId":p["positionId"],"state":"present after the run, not before"}));
            }
        }
        for o in ao.iter().filter(|o| !known(bo, "orderId", o)) {
            if !known(&fl.left_open, "orderId", o) {
                fl.left_open.push(
                    json!({"orderId":o["orderId"],"state":"present after the run, not before"}),
                );
            }
        }
    }
    let to_value = |s: State| match s {
        Some((p, o)) => (Value::Array(p), Value::Array(o)),
        None => (Value::Null, Value::Null),
    };
    let ((bp, bo), (ap, ao)) = (to_value(before), to_value(after));
    // Anything left open makes the exit nonzero (the count feeds the exit code 4).
    c.unknown = c.unknown.max(fl.left_open.len());
    c.emit(json!({"event":"hedging_summary","cases":fl.cases,
        "positions_before":bp,"orders_before":bo,"positions_after":ap,"orders_after":ao,
        "left_open":fl.left_open}))
}

/// Partially closes `pid` by `volume`. An unanswered close is unknown: the position's volume is
/// no longer known, so it is reported as left open and never closed or resent.
async fn partial_close(
    fl: &mut Flow,
    c: &mut Conn<'_>,
    pid: i64,
    volume: i64,
) -> Result<(), ProbeError> {
    let req = ProtoOaClosePositionReq {
        ctid_trader_account_id: fl.id,
        position_id: pid,
        volume,
        ..Default::default()
    };
    let ids = Ids {
        position_id: Some(pid),
        ..Default::default()
    };
    let a = fl
        .step(
            c,
            "partial_close",
            "ClosePosition",
            ProtoOaPayloadType::ProtoOaClosePositionReq,
            &req,
            json!({"positionId":pid,"volume":volume}),
            ids,
            false,
        )
        .await?;
    if a.is_none() {
        fl.open.retain(|(x, _)| *x != pid);
        fl.left_open
            .push(json!({"positionId":pid,"state":"unknown"}));
    }
    fl.track(&a);
    fl.case("partial_close", &[("ClosePosition", labels(&a))]);
    Ok(())
}
