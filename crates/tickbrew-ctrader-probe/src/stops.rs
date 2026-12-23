//! `--stops-beyond-market` (demo only): how cTrader answers stops already beyond the market.
//! Every step prints one JSON line with the request and cTrader's exact answer; an outcome that
//! never arrives is `unknown` and nothing is resent. Positions and orders it leaves are listed.

use rust_decimal::prelude::*;
use serde_json::{Value, json};
use tickbrew_ctrader::convert;
use tickbrew_ctrader::pb::*;

use crate::conn::{Conn, Got, Ids};
use crate::flow::{now_ms, valid_digits};
use crate::{ProbeError, ProbeError::Protocol};

pub(crate) type Answers = Option<Vec<Got>>;

pub(crate) struct Flow {
    pub(crate) id: i64,
    pub(crate) symbol_id: i64,
    pub(crate) volume: i64,
    d: u32,
    /// Name of the JSON event every step prints.
    event: &'static str,
    /// Also record each execution's deal and position (`--hedging-volume`).
    pub(crate) detail: bool,
    /// With `detail`, also record the labels, volumes and prices (`--label-check`).
    pub(crate) tags: bool,
    /// Orders and positions that could not be confirmed cleaned up.
    pub(crate) left_open: Vec<Value>,
    pub(crate) cases: Vec<Value>,
    /// Open positions this flow opened: `(positionId, volume)`.
    pub(crate) open: Vec<(i64, i64)>,
}

pub(crate) fn label(g: &Got) -> String {
    match g {
        Got::Exec(e) => {
            let n = ProtoOaExecutionType::try_from(e.execution_type)
                .map_or("UNKNOWN", |x| x.as_str_name());
            match e.error_code.as_deref() {
                Some(c) if !c.is_empty() => format!("{n}:{c}"),
                _ => n.into(),
            }
        }
        Got::Err(e) => format!("ORDER_ERROR:{}", e.error_code),
    }
}

pub(crate) fn labels(a: &Answers) -> String {
    match a {
        None => "unknown".into(),
        Some(v) => v.iter().map(label).collect::<Vec<_>>().join(","),
    }
}

pub(crate) fn answer_json(g: &Got) -> Value {
    match g {
        Got::Exec(e) => json!({"kind":"execution",
            "executionType":ProtoOaExecutionType::try_from(e.execution_type).map_or("UNKNOWN", |x| x.as_str_name()),
            "errorCode":e.error_code,"description":null,
            "orderId":e.order.as_ref().map(|o| o.order_id),
            "positionId":e.position.as_ref().map(|p| p.position_id),
            "orderType":e.order.as_ref().map(|o| ProtoOaOrderType::try_from(o.order_type).map_or("UNKNOWN", |x| x.as_str_name())),
            "closingOrder":e.order.as_ref().and_then(|o| o.closing_order),
            "clientOrderId":e.order.as_ref().and_then(|o| o.client_order_id.clone()),
            "isStopOut":e.order.as_ref().and_then(|o| o.is_stop_out),
            "orderPositionId":e.order.as_ref().and_then(|o| o.position_id)}),
        Got::Err(e) => json!({"kind":"order_error","executionType":null,"errorCode":e.error_code,
            "description":e.description,"orderId":e.order_id,"positionId":e.position_id}),
    }
}

/// `answer_json` plus the execution's deal and position, as cTrader reports them.
fn detailed_json(g: &Got, digits: u32) -> Value {
    let mut v = answer_json(g);
    if let Got::Exec(e) = g {
        v["deal"] = e.deal.as_ref().map_or(Value::Null, |d| {
            json!({"dealId":d.deal_id,"orderId":d.order_id,"positionId":d.position_id,
            "volume":d.volume,"filledVolume":d.filled_volume,
            "executionPrice":d.execution_price
                .and_then(|p| convert::price_from_f64(p, digits))
                .map(|p| p.to_string())})
        });
        v["position"] = e.position.as_ref().map_or(Value::Null, |p| {
            json!({"positionId":p.position_id,"volume":p.trade_data.volume,
            "status":ProtoOaPositionStatus::try_from(p.position_status).map_or("UNKNOWN", |x| x.as_str_name())})
        });
    }
    v
}

pub(crate) fn is_exec(a: &Answers, t: ProtoOaExecutionType) -> bool {
    a.iter()
        .flatten()
        .any(|g| matches!(g, Got::Exec(e) if e.execution_type == t as i32))
}

/// Adds the labels, volumes and prices of an execution's order and position.
fn tag(v: &mut Value, g: &Got, digits: u32) {
    let Got::Exec(e) = g else { return };
    let price = |p: Option<f64>| {
        p.and_then(|p| convert::price_from_f64(p, digits))
            .map(|p| p.to_string())
    };
    if let Some(p) = &e.position {
        v["positionLabel"] = json!(p.trade_data.label);
        v["positionVolume"] = p.trade_data.volume.into();
        v["positionPrice"] = json!(price(p.price));
    }
    if let Some(o) = &e.order {
        v["orderLabel"] = json!(o.trade_data.label);
        v["orderVolume"] = o.trade_data.volume.into();
        v["orderLimitPrice"] = json!(price(o.limit_price));
        v["orderExecutionPrice"] = json!(price(o.execution_price));
    }
}

/// The id of an order that was accepted and is still resting after these answers.
pub(crate) fn resting(a: &Answers) -> Option<i64> {
    let v = a.as_ref()?;
    let ended = v.iter().any(|g| match g {
        Got::Err(_) => true,
        Got::Exec(e) => [
            ProtoOaExecutionType::OrderFilled,
            ProtoOaExecutionType::OrderRejected,
            ProtoOaExecutionType::OrderCancelled,
            ProtoOaExecutionType::OrderExpired,
        ]
        .iter()
        .any(|t| e.execution_type == *t as i32),
    });
    if ended {
        return None;
    }
    v.iter().find_map(|g| match g {
        Got::Exec(e) if e.execution_type == ProtoOaExecutionType::OrderAccepted as i32 => {
            e.order.as_ref().map(|o| o.order_id)
        }
        _ => None,
    })
}

/// Positions in these answers: `(id, volume, status, from a fill)`. The volume falls back to
/// the deal's filled volume.
pub(crate) fn positions(a: &Answers) -> Vec<(i64, i64, i32, bool)> {
    a.iter()
        .flatten()
        .filter_map(|g| match g {
            Got::Exec(e) => e.position.as_ref().map(|p| {
                let deal = e.deal.as_ref().map_or(0, |d| d.filled_volume);
                (
                    p.position_id,
                    if p.trade_data.volume > 0 {
                        p.trade_data.volume
                    } else {
                        deal
                    },
                    p.position_status,
                    e.execution_type == ProtoOaExecutionType::OrderFilled as i32,
                )
            }),
            Got::Err(_) => None,
        })
        .collect()
}

impl Flow {
    pub(crate) fn new(id: i64, symbol_id: i64, volume: i64, d: u32, event: &'static str) -> Self {
        Self {
            id,
            symbol_id,
            volume,
            d,
            event,
            detail: false,
            tags: false,
            left_open: vec![],
            cases: vec![],
            open: vec![],
        }
    }

    fn f(&self, p: Decimal) -> Result<f64, ProbeError> {
        convert::price_to_f64(p, self.d).ok_or_else(|| Protocol("price not representable".into()))
    }

    /// Sends one request, prints its step line and returns the answers.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn step<M: prost::Message>(
        &self,
        c: &mut Conn<'_>,
        case: &str,
        name: &str,
        ptype: ProtoOaPayloadType,
        msg: &M,
        mut request: Value,
        ids: Ids<'_>,
        linger: bool,
    ) -> Result<Answers, ProbeError> {
        let a = c.exchange(name, ptype as u32, msg, ids, linger).await?;
        request["name"] = name.into();
        let answer = match &a {
            None => json!("unknown"),
            Some(v) if self.detail => Value::Array(
                v.iter()
                    .map(|g| {
                        let mut x = detailed_json(g, self.d);
                        if self.tags {
                            tag(&mut x, g, self.d);
                        }
                        x
                    })
                    .collect(),
            ),
            Some(v) => Value::Array(v.iter().map(answer_json).collect()),
        };
        c.emit(json!({"event":self.event,"case":case,"request":request,"answer":answer}))?;
        Ok(a)
    }

    async fn place(
        &mut self,
        c: &mut Conn<'_>,
        case: &str,
        side: ProtoOaTradeSide,
        stop: Option<Decimal>,
    ) -> Result<(Answers, String), ProbeError> {
        let cid = format!("tbstops-{}-{}", now_ms(), c.unknown + self.cases.len());
        let ot = if stop.is_some() {
            ProtoOaOrderType::Stop
        } else {
            ProtoOaOrderType::Market
        };
        let req = ProtoOaNewOrderReq {
            ctid_trader_account_id: self.id,
            symbol_id: self.symbol_id,
            order_type: ot as i32,
            trade_side: side as i32,
            volume: self.volume,
            stop_price: stop.map(|p| self.f(p)).transpose()?,
            client_order_id: Some(cid.clone()),
            ..Default::default()
        };
        let desc = json!({"type":ot.as_str_name().trim_start_matches("ORDER_TYPE_"),
            "side":side.as_str_name(),"volume":self.volume,"stopPrice":stop.map(|p| p.to_string())});
        let ids = Ids {
            client_order_id: Some(&cid),
            ..Default::default()
        };
        let a = self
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
            self.left_open
                .push(json!({"clientOrderId":cid,"state":"unknown"}));
        }
        self.track(&a);
        Ok((a, cid))
    }

    /// Updates the open positions from the events of any step's answer. A `CREATED` position
    /// (the empty one cTrader reports for a pending order) is ignored; an open or filled one
    /// needs a positive volume, else it is reported as unknown and never closed with 0.
    pub(crate) fn track(&mut self, a: &Answers) {
        for (p, v, status, filled) in positions(a) {
            if status == ProtoOaPositionStatus::PositionStatusClosed as i32 {
                self.open.retain(|(x, _)| *x != p);
            } else if status == ProtoOaPositionStatus::PositionStatusOpen as i32
                || (filled && status != ProtoOaPositionStatus::PositionStatusCreated as i32)
            {
                self.open.retain(|(x, _)| *x != p);
                if v > 0 {
                    self.open.push((p, v));
                } else {
                    self.left_open
                        .push(json!({"positionId":p,"state":"unknown volume"}));
                }
            }
        }
    }

    pub(crate) async fn cancel(
        &mut self,
        c: &mut Conn<'_>,
        case: &str,
        order_id: i64,
    ) -> Result<String, ProbeError> {
        let req = ProtoOaCancelOrderReq {
            ctid_trader_account_id: self.id,
            order_id,
            ..Default::default()
        };
        let ids = Ids {
            order_id: Some(order_id),
            ..Default::default()
        };
        let a = self
            .step(
                c,
                case,
                "CancelOrder",
                ProtoOaPayloadType::ProtoOaCancelOrderReq,
                &req,
                json!({"orderId":order_id}),
                ids,
                false,
            )
            .await?;
        self.track(&a);
        let filled = is_exec(&a, ProtoOaExecutionType::OrderFilled);
        if !filled && !is_exec(&a, ProtoOaExecutionType::OrderCancelled) {
            eprintln!(
                "ctrader-probe: order {order_id} not confirmed cancelled ({})",
                labels(&a)
            );
            self.left_open
                .push(json!({"orderId":order_id,"state":labels(&a)}));
        }
        Ok(labels(&a))
    }

    /// Closes every position this flow opened that is still open, each once. A position is
    /// confirmed closed only by `ORDER_FILLED` with no event reporting it as anything but
    /// closed. An error answer for one position is recorded and the rest go on; a transport
    /// error records the current and every remaining position as left open before returning.
    pub(crate) async fn cleanup(&mut self, c: &mut Conn<'_>, case: &str) -> Result<(), ProbeError> {
        let mut todo = std::mem::take(&mut self.open).into_iter();
        while let Some((pid, vol)) = todo.next() {
            let req = ProtoOaClosePositionReq {
                ctid_trader_account_id: self.id,
                position_id: pid,
                volume: vol,
                ..Default::default()
            };
            let ids = Ids {
                position_id: Some(pid),
                ..Default::default()
            };
            let r = self
                .step(
                    c,
                    case,
                    "ClosePosition",
                    ProtoOaPayloadType::ProtoOaClosePositionReq,
                    &req,
                    json!({"positionId":pid,"volume":vol}),
                    ids,
                    false,
                )
                .await;
            let a = match r {
                Ok(a) => a,
                Err(ProbeError::Remote { code, description }) => {
                    eprintln!("ctrader-probe: position {pid} close failed ({code})");
                    self.left_open.push(
                        json!({"positionId":pid,"volume":vol,"state":format!("error {code}: {description}")}),
                    );
                    continue;
                }
                Err(e) => {
                    self.left_open
                        .push(json!({"positionId":pid,"volume":vol,"state":"unknown"}));
                    for (p, v) in todo {
                        self.left_open
                            .push(json!({"positionId":p,"volume":v,"state":"not attempted"}));
                    }
                    return Err(e);
                }
            };
            // Confirmed closed: an `ORDER_FILLED` arrived and the last event reporting the position
            // says closed (cTrader first answers `ORDER_ACCEPTED` with the position still open).
            if !is_exec(&a, ProtoOaExecutionType::OrderFilled) {
                eprintln!(
                    "ctrader-probe: position {pid} not confirmed closed ({})",
                    labels(&a)
                );
                self.left_open
                    .push(json!({"positionId":pid,"state":labels(&a)}));
            } else if let Some((_, reported, ..)) = positions(&a)
                .into_iter()
                .rev()
                .find(|&(p, ..)| p == pid)
                .filter(|&(_, _, status, _)| {
                    status != ProtoOaPositionStatus::PositionStatusClosed as i32
                })
            {
                self.left_open
                    .push(json!({"positionId":pid,"volume":reported,
                    "state":format!("position still reported open after close ({})", labels(&a))}));
            }
        }
        Ok(())
    }

    pub(crate) fn case(&mut self, name: &str, steps: &[(&str, String)]) {
        let mut outcome = String::new();
        for (i, (n, l)) in steps.iter().enumerate() {
            if i == 0 {
                outcome = l.clone();
            } else {
                outcome = format!("{outcome}; {n}:{l}");
            }
        }
        self.cases.push(json!({"case":name,"outcome":outcome}));
    }
}

pub(crate) async fn run(c: &mut Conn<'_>, id: i64, sym: &ProtoOaSymbol) -> Result<(), ProbeError> {
    let refuse = |m: &str| ProbeError::Refused(m.into());
    let d = valid_digits(sym.digits)?;
    let volume = sym
        .min_volume
        .filter(|&v| v > 0)
        .ok_or_else(|| refuse("symbol has no positive minimum volume"))?;
    let pip = Decimal::new(1, u32::try_from(sym.pip_position).unwrap_or(d));
    let (ten, far) = (pip * Decimal::from(10), pip * Decimal::from(50));
    let mut fl = Flow::new(id, sym.symbol_id, volume, d, "stops_step");
    let quote = |c: &Conn<'_>| {
        c.bid.zip(c.ask).ok_or_else(|| {
            ProbeError::Refused("no bid and ask received; cannot price the stops".into())
        })
    };

    // Case 1: new stop orders already beyond the market.
    for (case, side) in [
        ("new_stop_buy", ProtoOaTradeSide::Buy),
        ("new_stop_sell", ProtoOaTradeSide::Sell),
    ] {
        let (bid, ask) = quote(c)?;
        let stop = if side == ProtoOaTradeSide::Buy {
            ask - ten
        } else {
            bid + ten
        };
        let (a, _) = fl.place(c, case, side, Some(stop)).await?;
        let mut steps = vec![("NewOrder", labels(&a))];
        if let Some(oid) = resting(&a) {
            let l = fl.cancel(c, case, oid).await?;
            steps.push(("CancelOrder", l));
        }
        fl.case(case, &steps);
        fl.cleanup(c, case).await?;
    }

    // Case 2: an existing stop amended beyond the market.
    let case = "amended_stop";
    let (_, ask) = quote(c)?;
    let (a, _) = fl
        .place(c, case, ProtoOaTradeSide::Buy, Some(ask + far))
        .await?;
    let mut steps = vec![("NewOrder", labels(&a))];
    if let Some(oid) = resting(&a) {
        let (_, ask) = quote(c)?;
        let to = ask - ten;
        let req = ProtoOaAmendOrderReq {
            ctid_trader_account_id: id,
            order_id: oid,
            stop_price: Some(fl.f(to)?),
            ..Default::default()
        };
        let ids = Ids {
            order_id: Some(oid),
            ..Default::default()
        };
        let am = fl
            .step(
                c,
                case,
                "AmendOrder",
                ProtoOaPayloadType::ProtoOaAmendOrderReq,
                &req,
                json!({"orderId":oid,"stopPrice":to.to_string()}),
                ids,
                false,
            )
            .await?;
        steps.push(("AmendOrder", labels(&am)));
        fl.track(&am);
        if !is_exec(&am, ProtoOaExecutionType::OrderFilled) {
            let l = fl.cancel(c, case, oid).await?;
            steps.push(("CancelOrder", l));
        }
    }
    fl.case(case, &steps);
    fl.cleanup(c, case).await?;

    // Case 3: an amended position stop loss beyond the market (the only market order).
    let case = "position_sl";
    let (a, _) = fl.place(c, case, ProtoOaTradeSide::Buy, None).await?;
    let mut steps = vec![("NewOrder", labels(&a))];
    if let Some(&(pid, _)) = fl.open.first() {
        let (bid, _) = quote(c)?;
        let sl = bid + ten;
        let req = ProtoOaAmendPositionSltpReq {
            ctid_trader_account_id: id,
            position_id: pid,
            stop_loss: Some(fl.f(sl)?),
            ..Default::default()
        };
        let ids = Ids {
            position_id: Some(pid),
            ..Default::default()
        };
        let am = fl
            .step(
                c,
                case,
                "AmendPositionSLTP",
                ProtoOaPayloadType::ProtoOaAmendPositionSltpReq,
                &req,
                json!({"positionId":pid,"stopLoss":sl.to_string()}),
                ids,
                true,
            )
            .await?;
        steps.push(("AmendPositionSLTP", labels(&am)));
        fl.track(&am);
    }
    fl.case(case, &steps);
    fl.cleanup(c, case).await?;

    // Anything left open makes the exit nonzero (the count feeds the exit code 4).
    c.unknown = c.unknown.max(fl.left_open.len());
    c.emit(json!({"event":"stops_summary","cases":fl.cases,"left_open":fl.left_open}))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(with_order: bool) -> ProtoOaExecutionEvent {
        let order = ProtoOaOrder {
            order_id: 501,
            order_type: ProtoOaOrderType::Market as i32,
            closing_order: Some(true),
            client_order_id: None,
            is_stop_out: Some(false),
            position_id: Some(701),
            ..Default::default()
        };
        ProtoOaExecutionEvent {
            execution_type: ProtoOaExecutionType::OrderFilled as i32,
            order: with_order.then_some(order),
            position: Some(ProtoOaPosition {
                position_id: 701,
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[test]
    fn execution_answers_record_the_order_fields_the_close_matcher_reads() {
        let v = answer_json(&Got::Exec(event(true)));
        assert_eq!(v["kind"], "execution");
        assert_eq!(
            v["executionType"],
            ProtoOaExecutionType::OrderFilled.as_str_name()
        );
        assert_eq!(v["orderType"], ProtoOaOrderType::Market.as_str_name());
        assert_eq!(v["closingOrder"], json!(true));
        assert_eq!(v["clientOrderId"], Value::Null);
        assert_eq!(v["isStopOut"], json!(false));
        assert_eq!(v["orderPositionId"], json!(701));
        assert_eq!(v["positionId"], json!(701));
        assert_eq!(v["orderId"], json!(501));

        let v = answer_json(&Got::Exec(event(false)));
        assert_eq!(
            v["executionType"],
            ProtoOaExecutionType::OrderFilled.as_str_name()
        );
        for key in [
            "orderType",
            "closingOrder",
            "clientOrderId",
            "isStopOut",
            "orderPositionId",
            "orderId",
        ] {
            assert_eq!(v[key], Value::Null, "{key}");
        }
        assert_eq!(v["positionId"], json!(701));
    }
}
