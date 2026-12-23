//! `--hedging-volume` (demo only): how cTrader treats volume on a hedged position. Measures a
//! same-side market order carrying the `positionId` of an open position, and a partial
//! `ClosePositionReq` by volume. Every step prints one JSON line with the request and cTrader's
//! exact answer. Guiding rule: nothing new is opened once any outcome is unknown, every position
//! the flow may have opened ends confirmed closed or listed in `left_open`, nothing is resent.

use serde_json::{Value, json};
use tickbrew_ctrader::pb::*;

use crate::conn::{Conn, Got, Ids};
use crate::flow::{now_ms, reconcile_state, valid_digits};
use crate::stops::{Answers, Flow, is_exec, labels, positions};
use crate::{ProbeError, ProbeError::Refused};

const SUMMARY: &str = "hedging_summary";

pub(crate) type State = Option<(Vec<Value>, Vec<Value>)>;

/// An answer that ends the request: a fill, a rejection, a cancel, an expiry or an error.
fn terminal(a: &Answers) -> bool {
    a.iter().flatten().any(|g| match g {
        Got::Err(_) => true,
        Got::Exec(e) => [
            ProtoOaExecutionType::OrderFilled,
            ProtoOaExecutionType::OrderRejected,
            ProtoOaExecutionType::OrderCancelled,
            ProtoOaExecutionType::OrderExpired,
        ]
        .iter()
        .any(|t| e.execution_type == *t as i32),
    })
}

/// Positions confirmed by an `ORDER_FILLED` event in these answers: `(id, volume)`.
fn filled_positions(a: &Answers) -> Vec<(i64, i64)> {
    positions(a)
        .into_iter()
        .filter(|&(_, vol, status, filled)| {
            filled && vol > 0 && status != ProtoOaPositionStatus::PositionStatusCreated as i32
        })
        .map(|(p, vol, ..)| (p, vol))
        .collect()
}

/// Sends one BUY market order (optionally carrying `position_id` and `label`) and tracks its
/// positions. An
/// answer without a terminal event is an unknown outcome and is recorded as left open.
pub(crate) async fn market_buy(
    fl: &mut Flow,
    c: &mut Conn<'_>,
    case: &str,
    volume: i64,
    position_id: Option<i64>,
    label: Option<&str>,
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
        label: label.map(Into::into),
        ..Default::default()
    };
    let mut desc = json!({"type":"MARKET","side":"BUY","volume":volume,"positionId":position_id});
    if let Some(l) = label {
        desc["label"] = l.into();
    }
    let ids = Ids {
        client_order_id: Some(&cid),
        ..Default::default()
    };
    let r = fl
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
        .await;
    let a = match r {
        Ok(a) => a,
        Err(e) => {
            // A server error answer is definitive; anything else leaves the order unknown.
            if !matches!(e, ProbeError::Remote { .. }) {
                fl.left_open
                    .push(json!({"clientOrderId":cid,"state":"unknown"}));
            }
            return Err(e);
        }
    };
    if a.is_none() {
        fl.left_open
            .push(json!({"clientOrderId":cid,"state":"unknown"}));
    } else if !terminal(&a) {
        c.unknown += 1;
        fl.left_open
            .push(json!({"clientOrderId":cid,"state":"unknown (no terminal event)"}));
    }
    fl.track(&a);
    Ok(a)
}

/// How cTrader answered the add: see the feature document, S3.
fn classify_add(a: &Answers, p1: i64, v: i64) -> &'static str {
    let Some(answers) = a else {
        return "unknown";
    };
    if answers.iter().any(|g| match g {
        Got::Err(_) => true,
        Got::Exec(e) => e.execution_type == ProtoOaExecutionType::OrderRejected as i32,
    }) {
        return "rejected";
    }
    if !is_exec(a, ProtoOaExecutionType::OrderFilled) {
        return "unknown";
    }
    let ps = filled_positions(a);
    if ps.iter().any(|&(id, vol)| id == p1 && vol == 2 * v) {
        "added_to_position"
    } else if ps.iter().any(|&(id, _)| id != p1) {
        "new_position"
    } else {
        "unclassified"
    }
}

pub(crate) fn skip_summary(c: &mut Conn<'_>, event: &str, reason: &str) -> Result<(), ProbeError> {
    c.emit(
        json!({"event":event,"cases":[{"case":"all","skipped":reason}],
        "positions_before":null,"orders_before":null,"positions_after":null,"orders_after":null,
        "left_open":[]}),
    )
}

pub(crate) async fn run(c: &mut Conn<'_>, id: i64, sym: &ProtoOaSymbol) -> Result<(), ProbeError> {
    let d = valid_digits(sym.digits)?;
    let v = sym
        .min_volume
        .filter(|&v| v > 0)
        .ok_or_else(|| Refused("symbol has no positive minimum volume".into()))?;
    let double_v = v
        .checked_mul(2)
        .ok_or_else(|| Refused("minimum volume is too large to double".into()))?;
    let mut fl = Flow::new(id, sym.symbol_id, v, d, "hedging_step");
    fl.detail = true;

    // Nothing is opened on top of an earlier unknown outcome or an unknown starting state.
    if c.unknown > 0 {
        return skip_summary(c, SUMMARY, "an earlier outcome is unknown");
    }
    let Some(before) = reconcile_state(c, id).await? else {
        return skip_summary(c, SUMMARY, "the initial reconcile has no answer");
    };
    let before = Some(before);

    let mut result = body(&mut fl, c, v, double_v).await;
    if matches!(&result, Ok(()) | Err(ProbeError::Remote { .. })) {
        // The socket is usable: close what was confirmed open, then reconcile and report.
        if let Err(e) = fl.cleanup(c, "cleanup").await {
            result = Err(e);
        }
    }
    if matches!(&result, Err(e) if !matches!(e, ProbeError::Remote { .. })) {
        // Transport or protocol failure: whatever is still tracked may be open.
        for (p, vol) in std::mem::take(&mut fl.open) {
            fl.left_open
                .push(json!({"positionId":p,"volume":vol,"state":"unknown"}));
        }
        summary(c, SUMMARY, fl, before, None)?;
        return result;
    }
    let after = match reconcile_state(c, id).await {
        Ok(a) => a,
        Err(e) => {
            summary(c, SUMMARY, fl, before, None)?;
            return Err(e);
        }
    };
    summary(c, SUMMARY, fl, before, after)?;
    result
}

/// Cases 1 to 3. Returns early without opening anything new when an outcome is unknown.
async fn body(fl: &mut Flow, c: &mut Conn<'_>, v: i64, double_v: i64) -> Result<(), ProbeError> {
    // Case 1: open one minimum-volume position; P1 only from a confirmed fill.
    let a = market_buy(fl, c, "open", v, None, None).await?;
    fl.case("open", &[("NewOrder", labels(&a))]);
    let p1 = if is_exec(&a, ProtoOaExecutionType::OrderFilled) {
        filled_positions(&a)
            .into_iter()
            .find(|&(p, _)| fl.open.iter().any(|(x, _)| *x == p))
            .map(|(p, _)| p)
    } else {
        None
    };
    let Some(p1) = p1 else {
        return Ok(());
    };

    // Case 2: add to it with a same-side market order carrying its position id.
    let a = market_buy(fl, c, "add_same_side", v, Some(p1), None).await?;
    let class = classify_add(&a, p1, v);
    fl.case("add_same_side", &[("NewOrder", labels(&a))]);
    if let Some(last) = fl.cases.last_mut() {
        last["classification"] = class.into();
    }
    // Case 3 runs only when the add's outcome is known.
    if matches!(class, "unknown" | "unclassified") {
        fl.cases
            .push(json!({"case":"partial_close","skipped":"add outcome unknown"}));
        return Ok(());
    }

    // Case 3: partial close by `v` of a position holding `2v`.
    let target = if class == "added_to_position" && fl.open.contains(&(p1, double_v)) {
        Some(p1)
    } else {
        let a = market_buy(fl, c, "open_double", double_v, None, None).await?;
        fl.case("open_double", &[("NewOrder", labels(&a))]);
        if is_exec(&a, ProtoOaExecutionType::OrderFilled) {
            filled_positions(&a)
                .into_iter()
                .find(|p| *p != (p1, v) && fl.open.contains(p) && p.1 == double_v)
                .map(|(p, _)| p)
        } else {
            None
        }
    };
    match target {
        Some(pid) => partial_close(fl, c, "partial_close", pid, v)
            .await
            .map(drop),
        None => {
            fl.cases.push(
                json!({"case":"partial_close","skipped":"no confirmed position with double volume"}),
            );
            Ok(())
        }
    }
}

/// `left_open` from what appeared during the run, and the summary line.
pub(crate) fn summary(
    c: &mut Conn<'_>,
    event: &str,
    mut fl: Flow,
    before: State,
    after: State,
) -> Result<(), ProbeError> {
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
    c.emit(json!({"event":event,"cases":fl.cases,
        "positions_before":bp,"orders_before":bo,"positions_after":ap,"orders_after":ao,
        "left_open":fl.left_open}))
}

/// Partially closes `pid` by `volume`. The position stays tracked only after a confirmed fill
/// that reports it (its new volume) or a definitive rejection; any other answer leaves its
/// volume unknown: it is listed as left open and never closed or resent.
pub(crate) async fn partial_close(
    fl: &mut Flow,
    c: &mut Conn<'_>,
    case: &str,
    pid: i64,
    volume: i64,
) -> Result<Answers, ProbeError> {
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
            case,
            "ClosePosition",
            ProtoOaPayloadType::ProtoOaClosePositionReq,
            &req,
            json!({"positionId":pid,"volume":volume}),
            ids,
            false,
        )
        .await?;
    fl.track(&a);
    let filled = is_exec(&a, ProtoOaExecutionType::OrderFilled);
    let reported = positions(&a).iter().any(|&(p, ..)| p == pid);
    let rejected = a.iter().flatten().any(|g| match g {
        Got::Err(_) => true,
        Got::Exec(e) => e.execution_type == ProtoOaExecutionType::OrderRejected as i32,
    });
    if !(filled && reported) && !rejected {
        fl.open.retain(|(x, _)| *x != pid);
        if a.is_some() {
            c.unknown += 1;
        }
        fl.left_open
            .push(json!({"positionId":pid,"state":"unknown"}));
    }
    fl.case(case, &[("ClosePosition", labels(&a))]);
    Ok(a)
}
