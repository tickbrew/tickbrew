//! `--label-check` (demo only): what cTrader does with `ProtoOANewOrderReq.label`. Every request
//! prints one JSON line with cTrader's answers, and a fresh reconcile after it prints another with
//! the labels, volumes and prices. It starts only on a flat account, opens nothing new after a
//! failed step, resends nothing and lists in `left_open` what is not confirmed closed or canceled.

use rust_decimal::prelude::*;
use serde_json::{Value, json};
use tickbrew_ctrader::convert;
use tickbrew_ctrader::pb::*;

use crate::conn::{Conn, Ids, payload};
use crate::flow::{now_ms, valid_digits};
use crate::hedging::{State, market_buy, partial_close, skip_summary, summary};
use crate::stops::{Answers, Flow, is_exec, labels, resting};
use crate::{ProbeError, ProbeError::Refused};

const EVENT: &str = "label_step";
const SUMMARY: &str = "label_summary";
const LABEL: &str = "tickbrew";

struct Run {
    fl: Flow,
    /// The summary's cases: each step with what the reconcile after it showed.
    cases: Vec<Value>,
    /// Client order id of the limit order. A market order with no final answer keeps its id in
    /// `left_open`.
    limit_cid: Option<String>,
    /// Orders whose cancel was already sent; never sent again.
    cancel_sent: Vec<i64>,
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
    let mut fl = Flow::new(id, sym.symbol_id, v, d, EVENT);
    fl.detail = true;
    fl.tags = true;

    if c.unknown > 0 {
        return skip_summary(c, SUMMARY, "an earlier outcome is unknown");
    }
    let Some(before) = snapshot(c, id).await? else {
        return skip_summary(c, SUMMARY, "the initial reconcile has no answer");
    };
    if !before.0.is_empty() || !before.1.is_empty() {
        return Err(Refused(format!(
            "account is not flat ({} positions, {} orders); --label-check sends nothing",
            before.0.len(),
            before.1.len()
        )));
    }
    let before = Some(before);
    let mut r = Run {
        fl,
        cases: vec![],
        limit_cid: None,
        cancel_sent: vec![],
    };

    let mut result = body(&mut r, c, v, double_v, d).await;
    if matches!(&result, Ok(()) | Err(ProbeError::Remote { .. })) {
        // The socket is usable: cancel and close what the run opened.
        if let Err(e) = cleanup(&mut r, c, "cleanup").await {
            result = Err(e);
        }
    }
    let after = if matches!(&result, Err(e) if !matches!(e, ProbeError::Remote { .. })) {
        Ok(None)
    } else {
        snapshot(c, id).await
    };
    let mut fl = r.fl;
    fl.cases = r.cases;
    // Whatever is still tracked was never confirmed closed.
    for (p, vol) in std::mem::take(&mut fl.open) {
        fl.left_open
            .push(json!({"positionId":p,"volume":vol,"state":"unknown"}));
    }
    match after {
        Ok(after) => summary(c, SUMMARY, fl, before, after)?,
        Err(e) => {
            summary(c, SUMMARY, fl, before, None)?;
            return Err(e);
        }
    }
    result
}

/// Cases A to C. `Ok(false)` from a step means nothing new may be opened.
async fn body(
    r: &mut Run,
    c: &mut Conn<'_>,
    v: i64,
    double_v: i64,
    d: u32,
) -> Result<(), ProbeError> {
    // Case A: labelled open, same-side add with another label, partial close, close.
    r.case("A");
    let Some(p1) = open(r, c, "A", v, Some(LABEL)).await? else {
        return Ok(());
    };
    if !add(r, c, "A", v, p1, "other").await? {
        return Ok(());
    }
    if !r.fl.open.contains(&(p1, double_v)) {
        r.skip("partial close: the add did not grow the position");
    } else {
        let a = partial_close(&mut r.fl, c, "A", p1, v).await?;
        r.record(c, "A", "partial_close", &a).await?;
        if !r.ok(c, &a)? {
            return Ok(());
        }
    }
    if !close(r, c, "A").await? {
        return Ok(());
    }

    // Case B: unlabelled open, labelled add, close.
    r.case("B");
    let Some(p1) = open(r, c, "B", v, None).await? else {
        return Ok(());
    };
    if !add(r, c, "B", v, p1, LABEL).await? || !close(r, c, "B").await? {
        return Ok(());
    }

    // Case C: a labelled limit order far below the bid, then its cancel.
    r.case("C");
    let price = c
        .bid
        .filter(|b| *b > Decimal::ZERO)
        .and_then(|b| b.checked_mul(Decimal::new(7, 1)))
        .map(|p| p.round_dp_with_strategy(d, RoundingStrategy::ToZero))
        .filter(|p| *p > Decimal::ZERO)
        .and_then(|p| Some((p, convert::price_to_f64(p, d)?)));
    let Some((price, wire)) = price else {
        r.skip("no positive bid to price the limit order");
        return Ok(());
    };
    limit(r, c, v, price, wire).await
}

async fn open(
    r: &mut Run,
    c: &mut Conn<'_>,
    case: &str,
    v: i64,
    label: Option<&str>,
) -> Result<Option<i64>, ProbeError> {
    let a = market_buy(&mut r.fl, c, case, v, None, label).await?;
    r.record(c, case, "open", &a).await?;
    if !r.ok(c, &a)? {
        return Ok(None);
    }
    Ok(r.fl.open.first().map(|&(p, _)| p))
}

async fn add(
    r: &mut Run,
    c: &mut Conn<'_>,
    case: &str,
    v: i64,
    p1: i64,
    label: &str,
) -> Result<bool, ProbeError> {
    let a = market_buy(&mut r.fl, c, case, v, Some(p1), Some(label)).await?;
    r.record(c, case, "add", &a).await?;
    r.ok(c, &a)
}

async fn close(r: &mut Run, c: &mut Conn<'_>, case: &str) -> Result<bool, ProbeError> {
    r.fl.cleanup(c, case).await?;
    // The next case opens only on a flat account.
    let flat = r.record(c, case, "close", &None).await?;
    Ok(flat && c.unknown == 0 && r.fl.left_open.is_empty())
}

async fn limit(
    r: &mut Run,
    c: &mut Conn<'_>,
    volume: i64,
    price: Decimal,
    wire: f64,
) -> Result<(), ProbeError> {
    let cid = format!("tblabel-{}", now_ms());
    let req = ProtoOaNewOrderReq {
        ctid_trader_account_id: r.fl.id,
        symbol_id: r.fl.symbol_id,
        order_type: ProtoOaOrderType::Limit as i32,
        trade_side: ProtoOaTradeSide::Buy as i32,
        volume,
        limit_price: Some(wire),
        label: Some(LABEL.into()),
        client_order_id: Some(cid.clone()),
        ..Default::default()
    };
    let desc = json!({"type":"LIMIT","side":"BUY","volume":volume,"limitPrice":price.to_string(),
        "label":LABEL});
    let ids = Ids {
        client_order_id: Some(&cid),
        ..Default::default()
    };
    // Registered before sending: a lost answer is cleaned up by this id.
    r.limit_cid = Some(cid.clone());
    let sent =
        r.fl.step(
            c,
            "C",
            "NewOrder",
            ProtoOaPayloadType::ProtoOaNewOrderReq,
            &req,
            desc,
            ids,
            false,
        )
        .await;
    let a = match sent {
        Ok(a) => a,
        Err(e) => {
            if !matches!(e, ProbeError::Remote { .. }) {
                r.fl.left_open
                    .push(json!({"clientOrderId":cid,"state":"unknown"}));
            }
            return Err(e);
        }
    };
    r.fl.track(&a);
    let accepted = resting(&a);
    let filled = is_exec(&a, ProtoOaExecutionType::OrderFilled);
    if accepted.is_none() && !filled && !rejected(&a) {
        // No answer is already counted as unknown by `exchange`.
        c.unknown += usize::from(a.is_some());
        r.fl.left_open
            .push(json!({"clientOrderId":cid,"state":"unknown"}));
    }
    r.record(c, "C", "limit", &a).await?;
    if rejected(&a) {
        return Err(failure(&a));
    }
    let Some(order_id) = accepted else {
        return Ok(());
    };
    r.cancel_sent.push(order_id);
    r.fl.cancel(c, "C", order_id).await?;
    r.record(c, "C", "cancel", &None).await?;
    Ok(())
}

/// Cancels the run's orders still resting and closes its positions still open, each request at
/// most once. The volumes to close come from a fresh reconcile.
async fn cleanup(r: &mut Run, c: &mut Conn<'_>, case: &str) -> Result<(), ProbeError> {
    let state = match snapshot(c, r.fl.id).await {
        Ok(s) => s,
        Err(ProbeError::Remote { .. }) => None,
        Err(e) => return Err(e),
    };
    if let Some((positions, orders)) = state {
        for (p, vol) in &mut r.fl.open {
            let now = positions.iter().find(|x| x["positionId"] == *p);
            if let Some(n) = now.and_then(|x| x["volume"].as_i64()).filter(|&n| n > 0) {
                *vol = n;
            }
        }
        for o in &orders {
            let ours = o["clientOrderId"].as_str().is_some_and(|x| {
                r.limit_cid.as_deref() == Some(x)
                    || r.fl.left_open.iter().any(|l| l["clientOrderId"] == x)
            });
            if let Some(oid) = o["orderId"].as_i64()
                && ours
                && !r.cancel_sent.contains(&oid)
            {
                r.cancel_sent.push(oid);
                match r.fl.cancel(c, case, oid).await {
                    Ok(_) => {}
                    // The positions below are still closed.
                    Err(ProbeError::Remote { code, .. }) => {
                        r.fl.left_open
                            .push(json!({"orderId":oid,"state":format!("error {code}")}))
                    }
                    Err(e) => return Err(e),
                }
            }
        }
    }
    r.fl.cleanup(c, case).await
}

fn rejected(a: &Answers) -> bool {
    is_exec(a, ProtoOaExecutionType::OrderRejected)
        || a.iter()
            .flatten()
            .any(|g| matches!(g, crate::conn::Got::Err(_)))
}

fn failure(a: &Answers) -> ProbeError {
    ProbeError::Remote {
        code: labels(a),
        description: "a label-check step was not carried out".into(),
    }
}

impl Run {
    fn skip(&mut self, reason: &str) {
        if let Some(case) = self.cases.last_mut() {
            case["skipped"] = reason.into();
        }
    }

    fn case(&mut self, name: &str) {
        self.cases.push(json!({"case":name,"steps":[]}));
    }

    /// Whether the sequence may go on after an order step; a rejection fails the run.
    fn ok(&self, c: &Conn<'_>, a: &Answers) -> Result<bool, ProbeError> {
        if rejected(a) {
            return Err(failure(a));
        }
        Ok(c.unknown == 0
            && self.fl.left_open.is_empty()
            && is_exec(a, ProtoOaExecutionType::OrderFilled))
    }

    /// Reconciles after a step, prints what it shows and adds it to the case. `true` when the
    /// reconcile shows no position and no order.
    async fn record(
        &mut self,
        c: &mut Conn<'_>,
        case: &str,
        step: &str,
        a: &Answers,
    ) -> Result<bool, ProbeError> {
        let state = snapshot(c, self.fl.id).await?;
        let flat = matches!(&state, Some((p, o)) if p.is_empty() && o.is_empty());
        let (positions, orders) = match state {
            Some((p, o)) => (Value::Array(p), Value::Array(o)),
            None => (Value::Null, Value::Null),
        };
        c.emit(json!({"event":"label_reconcile","case":case,"after":step,
            "positions":positions,"orders":orders}))?;
        let mut entry = json!({"step":step,"positions":positions,"orders":orders});
        if a.is_some() {
            entry["outcome"] = labels(a).into();
        }
        if let Some(steps) = self
            .cases
            .last_mut()
            .and_then(|x| x["steps"].as_array_mut())
        {
            steps.push(entry);
        }
        Ok(flat)
    }
}

/// The open positions and pending orders with their labels, or `None` when the reconcile answer
/// is missing (reported as unknown by `request`).
async fn snapshot(c: &mut Conn<'_>, id: i64) -> Result<State, ProbeError> {
    let req = ProtoOaReconcileReq {
        ctid_trader_account_id: id,
        ..Default::default()
    };
    let Some(m) = c
        .request(
            "Reconcile",
            ProtoOaPayloadType::ProtoOaReconcileReq as u32,
            ProtoOaPayloadType::ProtoOaReconcileRes as u32,
            &req,
        )
        .await?
    else {
        return Ok(None);
    };
    let r: ProtoOaReconcileRes = payload(&m)?;
    let digits = |c: &Conn<'_>, symbol: i64, p: Option<f64>| {
        let d = c.digits.get(&symbol).copied()?;
        convert::price_from_f64(p?, d).map(|p| p.to_string())
    };
    let positions = r
        .position
        .iter()
        .map(|p| {
            json!({"positionId":p.position_id,"label":p.trade_data.label,
            "volume":p.trade_data.volume,"price":digits(c, p.trade_data.symbol_id, p.price)})
        })
        .collect();
    let orders = r
        .order
        .iter()
        .map(|o| {
            json!({"orderId":o.order_id,"clientOrderId":o.client_order_id,
            "label":o.trade_data.label,"volume":o.trade_data.volume,
            "limitPrice":digits(c, o.trade_data.symbol_id, o.limit_price)})
        })
        .collect();
    Ok(Some((positions, orders)))
}
