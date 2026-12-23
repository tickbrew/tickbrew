//! A scripted local cTrader server: answers by `payloadType`, logs every request it receives.
#![allow(dead_code)]

use std::sync::{Arc, Mutex};

use ctrader_probe::config::{self, Credentials};
use futures_util::{SinkExt, StreamExt};
use prost::Message;
use tickbrew_ctrader::framing::{decode_ws, encode_ws, wrap};
use tickbrew_ctrader::pb::*;
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message as Ws};

pub type P = ProtoOaPayloadType;

/// How the fake answers a new STOP order (the `--stops-beyond-market` flow).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum StopNew {
    /// `ORDER_ACCEPTED`; the order rests.
    Accept,
    /// `ORDER_REJECTED` with `errorCode` `TRADING_BAD_STOPS`.
    Reject,
    /// A `ProtoOaOrderErrorEvent` (`TRADING_BAD_STOPS`, with a description) echoing the request id.
    OrderError,
    /// `ORDER_ACCEPTED` then `ORDER_FILLED`, opening position 600.
    Fill,
}

/// How the fake answers `ProtoOaAmendPositionSLTPReq`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum SlAnswer {
    /// `ORDER_REPLACED` only; the position stays open.
    Replaced,
    /// `ORDER_REPLACED`, then `ORDER_FILLED` closing the position (stop loss hit).
    ReplacedThenClosed,
    /// A `ProtoOaOrderErrorEvent` (`TRADING_BAD_STOPS`).
    OrderError,
}

/// A stateful hedging-account model for the `--hedging-volume` flow. Without it the mock keeps its
/// stateless behavior (every market order fills position 77).
#[derive(Clone, Copy, Default)]
pub struct Hedge {
    /// A same-side market order carrying the `positionId` of an open position grows it; otherwise
    /// it opens a new position.
    pub add_grows: bool,
    /// A close for less than the position's volume is never answered.
    pub silent_partial_close: bool,
    /// A market order carrying a `positionId` is never answered (and changes nothing).
    pub silent_add: bool,
    /// A market order carrying a `positionId` is rejected (`ORDER_REJECTED`).
    pub reject_add: bool,
    /// A market order carrying a `positionId` is answered with a `ProtoErrorRes`.
    pub error_on_add: bool,
    /// The market order with this 0-based index is answered `ORDER_ACCEPTED` only (position
    /// `CREATED`, volume 0) and changes nothing.
    pub accepted_only_order: Option<u32>,
    /// A partial close is answered `ORDER_ACCEPTED` only and changes nothing.
    pub accepted_only_partial_close: bool,
    /// A full close is filled but its position event still reports `POSITION_STATUS_OPEN`.
    pub close_reports_open: bool,
    /// Reconcile requests with this 0-based index or later are never answered.
    pub silent_reconcile_from: Option<u32>,
    /// The account already holds a position (id 5).
    pub preopened_position: bool,
    /// The account already holds a pending order (id 6).
    pub preopened_order: bool,
    /// A market order carrying a `positionId` is applied but never answered.
    pub silent_applied_add: bool,
    /// A LIMIT order rests but is never answered.
    pub silent_limit: bool,
    /// A cancel is never answered (the order keeps resting).
    pub silent_cancel: bool,
}

#[derive(Clone)]
pub struct Mock {
    /// `(ctidTraderAccountId, isLive)`
    pub accounts: Vec<(u64, Option<bool>)>,
    /// Payload types that are never answered.
    pub silent: Vec<u32>,
    /// Answer this request with a token-invalidated event instead of its response.
    pub invalidate_on: Option<u32>,
    /// Answer these request types with a proxy-level `ProtoErrorRes` (payload type 50).
    pub proto_error: Vec<(u32, String)>,
    /// Answer this request type with a response of the wrong type.
    pub wrong_reply: Option<u32>,
    /// Send an unrelated event of the wanted kind (order 99) before each real order event.
    pub noise: bool,
    /// Reject the amend instead of replacing.
    pub reject_amend: bool,
    /// Send the first spot bid-only and the second ask-only.
    pub split_spots: bool,
    pub stop_new: StopNew,
    /// Answer every cancel with `ORDER_FILLED` opening position 700 with this volume (the amend
    /// answer then carries that position as `CREATED` with volume 0, as cTrader does).
    pub cancel_fills: Option<i64>,
    /// Answer a close with an order error instead of a fill.
    pub close_error: bool,
    /// Answer a close as cTrader does: `ORDER_ACCEPTED` (position still open at its current
    /// volume), then `ORDER_FILLED` (closed, or open with the remaining volume).
    pub close_two_events: bool,
    pub sl: SlAnswer,
    pub hedge: Option<Hedge>,
    pub bid: u64,
    pub digits: i32,
    pub min_volume: i64,
    /// No spot is ever sent after the spot subscription.
    pub no_spots: bool,
}

impl Default for Mock {
    fn default() -> Self {
        Self {
            accounts: vec![(1, Some(false))],
            silent: vec![],
            invalidate_on: None,
            proto_error: vec![],
            wrong_reply: None,
            noise: false,
            reject_amend: false,
            split_spots: false,
            stop_new: StopNew::Accept,
            cancel_fills: None,
            close_error: false,
            close_two_events: false,
            sl: SlAnswer::Replaced,
            hedge: None,
            bid: 110_000,
            digits: 5,
            min_volume: 100_000,
            no_spots: false,
        }
    }
}

pub struct Server {
    pub url: String,
    pub log: Arc<Mutex<Vec<ProtoMessage>>>,
}

impl Server {
    pub fn types(&self) -> Vec<u32> {
        self.log
            .lock()
            .unwrap()
            .iter()
            .map(|m| m.payload_type)
            .collect()
    }
    pub fn count(&self, t: P) -> usize {
        self.types().iter().filter(|&&x| x == t as u32).count()
    }
    pub fn requests<M: Message + Default>(&self, t: P) -> Vec<M> {
        let log = self.log.lock().unwrap();
        log.iter()
            .filter(|m| m.payload_type == t as u32)
            .map(|m| M::decode(m.payload.as_deref().unwrap()).unwrap())
            .collect()
    }
}

fn msg<M: Message>(t: P, m: &M, id: &Option<String>) -> ProtoMessage {
    wrap(t as u32, m, id.clone())
}

fn exec(kind: ProtoOaExecutionType, order_id: i64, cid: Option<String>) -> ProtoMessage {
    let o = ProtoOaOrder {
        order_id,
        client_order_id: cid,
        ..Default::default()
    };
    let e = ProtoOaExecutionEvent {
        ctid_trader_account_id: 1,
        execution_type: kind as i32,
        order: Some(o),
        ..Default::default()
    };
    wrap(P::ProtoOaExecutionEvent as u32, &e, None)
}

fn position(id: i64, volume: i64, closed: bool) -> ProtoOaPosition {
    ProtoOaPosition {
        position_id: id,
        trade_data: ProtoOaTradeData {
            symbol_id: 1,
            volume,
            trade_side: ProtoOaTradeSide::Buy as i32,
            ..Default::default()
        },
        position_status: if closed {
            ProtoOaPositionStatus::PositionStatusClosed
        } else {
            ProtoOaPositionStatus::PositionStatusOpen
        } as i32,
        swap: 0,
        ..Default::default()
    }
}

/// An execution event carrying a position (open or closed) and an optional error code.
fn exec_pos(
    kind: ProtoOaExecutionType,
    order_id: i64,
    cid: Option<String>,
    pos: Option<ProtoOaPosition>,
    error: Option<&str>,
) -> ProtoMessage {
    let o = ProtoOaOrder {
        order_id,
        client_order_id: cid,
        ..Default::default()
    };
    let e = ProtoOaExecutionEvent {
        ctid_trader_account_id: 1,
        execution_type: kind as i32,
        order: Some(o),
        position: pos,
        error_code: error.map(Into::into),
        ..Default::default()
    };
    wrap(P::ProtoOaExecutionEvent as u32, &e, None)
}

fn order_error(
    order_id: Option<i64>,
    position_id: Option<i64>,
    id: &Option<String>,
) -> ProtoMessage {
    let e = ProtoOaOrderErrorEvent {
        ctid_trader_account_id: 1,
        error_code: "TRADING_BAD_STOPS".into(),
        order_id,
        position_id,
        description: Some("stop is beyond the market".into()),
        ..Default::default()
    };
    wrap(P::ProtoOaOrderErrorEvent as u32, &e, id.clone())
}

/// Events for an order request: optional unrelated noise first, then the real one.
fn order_events(
    cfg: &Mock,
    kind: ProtoOaExecutionType,
    order_id: i64,
    cid: Option<String>,
) -> Vec<ProtoMessage> {
    let mut v = Vec::new();
    if cfg.noise {
        v.push(exec(kind, 99, Some("other".into())));
        v.push(exec(
            ProtoOaExecutionType::OrderExpired,
            98,
            Some("other2".into()),
        ));
    }
    v.push(exec(kind, order_id, cid));
    v
}

/// Open positions of the hedging model: `(position id, volume)`.
#[derive(Default)]
struct Sim {
    orders: u32,
    reconciles: u32,
    next: i64,
    positions: Vec<(i64, i64)>,
    /// Label of each position's first order (the model keeps it).
    labels: std::collections::HashMap<i64, Option<String>>,
    /// Resting LIMIT orders.
    resting: Vec<ProtoOaOrder>,
    started: bool,
}

fn labelled(id: i64, volume: i64, closed: bool, sim: &Sim) -> ProtoOaPosition {
    let mut p = position(id, volume, closed);
    p.trade_data.label = sim.labels.get(&id).cloned().flatten();
    p.price = Some(1.1);
    p
}

fn new_order(order_id: i64, r: &ProtoOaNewOrderReq) -> ProtoOaOrder {
    ProtoOaOrder {
        order_id,
        order_type: r.order_type,
        client_order_id: r.client_order_id.clone(),
        limit_price: r.limit_price,
        trade_data: ProtoOaTradeData {
            symbol_id: r.symbol_id,
            volume: r.volume,
            trade_side: r.trade_side,
            label: r.label.clone(),
            ..Default::default()
        },
        ..Default::default()
    }
}

fn order_exec(kind: ProtoOaExecutionType, order: ProtoOaOrder) -> ProtoMessage {
    let e = ProtoOaExecutionEvent {
        ctid_trader_account_id: 1,
        execution_type: kind as i32,
        order: Some(order),
        ..Default::default()
    };
    wrap(P::ProtoOaExecutionEvent as u32, &e, None)
}

fn open_position(sim: &mut Sim, volume: i64) -> i64 {
    sim.next += 1;
    let id = 1000 + sim.next;
    sim.positions.push((id, volume));
    id
}

/// Answers `ReconcileReq`, market `NewOrderReq` and `ClosePositionReq` from the hedging model.
fn hedge_script(m: &ProtoMessage, h: Hedge, two: bool, sim: &mut Sim) -> Option<Vec<ProtoMessage>> {
    let id = &m.client_msg_id;
    let t = m.payload_type;
    if !sim.started {
        sim.started = true;
        if h.preopened_position {
            sim.positions.push((5, 100_000));
        }
        if h.preopened_order {
            sim.resting.push(ProtoOaOrder {
                order_id: 6,
                order_type: ProtoOaOrderType::Limit as i32,
                ..Default::default()
            });
        }
    }
    if t == P::ProtoOaReconcileReq as u32 {
        sim.reconciles += 1;
        if h.silent_reconcile_from.is_some_and(|n| sim.reconciles > n) {
            return Some(vec![]);
        }
        let r = ProtoOaReconcileRes {
            ctid_trader_account_id: 1,
            position: sim
                .positions
                .iter()
                .map(|&(p, v)| labelled(p, v, false, sim))
                .collect(),
            order: sim.resting.clone(),
            ..Default::default()
        };
        return Some(vec![msg(P::ProtoOaReconcileRes, &r, id)]);
    }
    if t == P::ProtoOaNewOrderReq as u32 {
        let r = ProtoOaNewOrderReq::decode(m.payload.as_deref().unwrap()).unwrap();
        if r.order_type == ProtoOaOrderType::Limit as i32 {
            let o = new_order(70, &r);
            sim.resting.push(o.clone());
            if h.silent_limit {
                return Some(vec![]);
            }
            return Some(vec![order_exec(ProtoOaExecutionType::OrderAccepted, o)]);
        }
        if r.order_type != ProtoOaOrderType::Market as i32 {
            return None;
        }
        let index = sim.orders;
        sim.orders += 1;
        if h.accepted_only_order == Some(index) {
            let mut p = position(0, 0, false);
            p.position_status = ProtoOaPositionStatus::PositionStatusCreated as i32;
            return Some(vec![exec_pos(
                ProtoOaExecutionType::OrderAccepted,
                60,
                r.client_order_id,
                Some(p),
                None,
            )]);
        }
        if h.silent_add && r.position_id.is_some() {
            return Some(vec![]);
        }
        if h.error_on_add && r.position_id.is_some() {
            let e = ProtoErrorRes {
                error_code: "BAD_ADD".into(),
                description: Some("scripted".into()),
                ..Default::default()
            };
            return Some(vec![wrap(
                ProtoPayloadType::ErrorRes as u32,
                &e,
                id.clone(),
            )]);
        }
        if h.reject_add && r.position_id.is_some() {
            return Some(vec![exec_pos(
                ProtoOaExecutionType::OrderRejected,
                60,
                r.client_order_id,
                None,
                Some("TRADING_BAD_VOLUME"),
            )]);
        }
        let grown = r
            .position_id
            .filter(|_| h.add_grows)
            .and_then(|p| sim.positions.iter_mut().find(|(x, _)| *x == p));
        let (pid, vol) = match grown {
            Some(e) => {
                e.1 += r.volume;
                *e
            }
            None => (open_position(sim, r.volume), r.volume),
        };
        sim.labels.entry(pid).or_insert_with(|| r.label.clone());
        if h.silent_applied_add && r.position_id.is_some() {
            return Some(vec![]);
        }
        let filled = ProtoOaExecutionEvent {
            ctid_trader_account_id: 1,
            execution_type: ProtoOaExecutionType::OrderFilled as i32,
            order: Some(new_order(60, &r)),
            position: Some(labelled(pid, vol, false, sim)),
            ..Default::default()
        };
        return Some(vec![
            exec(
                ProtoOaExecutionType::OrderAccepted,
                60,
                r.client_order_id.clone(),
            ),
            wrap(P::ProtoOaExecutionEvent as u32, &filled, None),
        ]);
    }
    if t == P::ProtoOaClosePositionReq as u32 {
        let r = ProtoOaClosePositionReq::decode(m.payload.as_deref().unwrap()).unwrap();
        let idx = sim
            .positions
            .iter()
            .position(|(x, _)| *x == r.position_id)?;
        let have = sim.positions[idx].1;
        if r.volume < have && h.silent_partial_close {
            return Some(vec![]);
        }
        if r.volume < have && h.accepted_only_partial_close {
            return Some(vec![exec_pos(
                ProtoOaExecutionType::OrderAccepted,
                62,
                None,
                Some(position(r.position_id, have, false)),
                None,
            )]);
        }
        if r.volume >= have && h.close_reports_open {
            return Some(vec![exec_pos(
                ProtoOaExecutionType::OrderFilled,
                62,
                None,
                Some(position(r.position_id, have, false)),
                None,
            )]);
        }
        let left = (have - r.volume).max(0);
        if left == 0 {
            sim.positions.remove(idx);
        } else {
            sim.positions[idx].1 = left;
        }
        let e = ProtoOaExecutionEvent {
            ctid_trader_account_id: 1,
            execution_type: ProtoOaExecutionType::OrderFilled as i32,
            order: Some(ProtoOaOrder {
                order_id: 62,
                client_order_id: Some("closing-cid".into()),
                closing_order: Some(true),
                position_id: Some(r.position_id),
                ..Default::default()
            }),
            position: Some(labelled(r.position_id, left, left == 0, sim)),
            deal: Some(ProtoOaDeal {
                deal_id: 900,
                order_id: 62,
                position_id: r.position_id,
                volume: r.volume,
                filled_volume: r.volume,
                execution_price: Some(1.10005),
                symbol_id: 1,
                ..Default::default()
            }),
            ..Default::default()
        };
        let filled = wrap(P::ProtoOaExecutionEvent as u32, &e, id.clone());
        if two {
            let accepted = exec_pos(
                ProtoOaExecutionType::OrderAccepted,
                62,
                None,
                Some(position(r.position_id, have, false)),
                None,
            );
            return Some(vec![accepted, filled]);
        }
        return Some(vec![filled]);
    }
    if t == P::ProtoOaCancelOrderReq as u32 {
        let r = ProtoOaCancelOrderReq::decode(m.payload.as_deref().unwrap()).unwrap();
        let idx = sim.resting.iter().position(|o| o.order_id == r.order_id)?;
        if h.silent_cancel {
            return Some(vec![]);
        }
        let o = sim.resting.remove(idx);
        return Some(vec![order_exec(ProtoOaExecutionType::OrderCancelled, o)]);
    }
    None
}

fn script(m: &ProtoMessage, cfg: &Mock, sim: &mut Sim) -> Vec<ProtoMessage> {
    let id = &m.client_msg_id;
    let a = 1;
    let t = m.payload_type;
    if cfg.invalidate_on == Some(t) {
        let e = ProtoOaAccountsTokenInvalidatedEvent {
            ctid_trader_account_ids: vec![1],
            reason: Some("revoked".into()),
            ..Default::default()
        };
        return vec![msg(P::ProtoOaAccountsTokenInvalidatedEvent, &e, &None)];
    }
    if let Some((_, code)) = cfg.proto_error.iter().find(|(pt, _)| *pt == t) {
        let e = ProtoErrorRes {
            error_code: code.clone(),
            description: Some("scripted".into()),
            ..Default::default()
        };
        return vec![wrap(ProtoPayloadType::ErrorRes as u32, &e, id.clone())];
    }
    if cfg.wrong_reply == Some(t) {
        return vec![msg(
            P::ProtoOaReconcileRes,
            &ProtoOaReconcileRes::default(),
            id,
        )];
    }
    if let Some(h) = cfg.hedge
        && let Some(v) = hedge_script(m, h, cfg.close_two_events, sim)
    {
        return v;
    }
    let spot = |bid, ask| {
        let e = ProtoOaSpotEvent {
            ctid_trader_account_id: a,
            symbol_id: 1,
            bid,
            ask,
            timestamp: Some(1_700_000_000_000),
            ..Default::default()
        };
        msg(P::ProtoOaSpotEvent, &e, &None)
    };
    let is = |p: P| t == p as u32;
    if is(P::ProtoOaApplicationAuthReq) {
        vec![msg(
            P::ProtoOaApplicationAuthRes,
            &ProtoOaApplicationAuthRes::default(),
            id,
        )]
    } else if is(P::ProtoOaGetAccountsByAccessTokenReq) {
        let list = cfg
            .accounts
            .iter()
            .map(|&(i, live)| ProtoOaCtidTraderAccount {
                ctid_trader_account_id: i,
                is_live: live,
                broker_title_short: Some("Fusion".into()),
                ..Default::default()
            })
            .collect();
        let r = ProtoOaGetAccountListByAccessTokenRes {
            access_token: "x".into(),
            ctid_trader_account: list,
            ..Default::default()
        };
        vec![msg(P::ProtoOaGetAccountsByAccessTokenRes, &r, id)]
    } else if is(P::ProtoOaAccountAuthReq) {
        vec![msg(
            P::ProtoOaAccountAuthRes,
            &ProtoOaAccountAuthRes {
                ctid_trader_account_id: a,
                ..Default::default()
            },
            id,
        )]
    } else if is(P::ProtoOaTraderReq) {
        let tr = ProtoOaTrader {
            ctid_trader_account_id: a,
            balance: 10_053_099_944,
            deposit_asset_id: 3,
            money_digits: Some(8),
            account_type: Some(0),
            ..Default::default()
        };
        vec![msg(
            P::ProtoOaTraderRes,
            &ProtoOaTraderRes {
                ctid_trader_account_id: a,
                trader: tr,
                ..Default::default()
            },
            id,
        )]
    } else if is(P::ProtoOaSymbolsListReq) {
        let s = ProtoOaLightSymbol {
            symbol_id: 1,
            symbol_name: Some("EURUSD".into()),
            ..Default::default()
        };
        vec![msg(
            P::ProtoOaSymbolsListRes,
            &ProtoOaSymbolsListRes {
                ctid_trader_account_id: a,
                symbol: vec![s],
                ..Default::default()
            },
            id,
        )]
    } else if is(P::ProtoOaSymbolByIdReq) {
        let req = ProtoOaSymbolByIdReq::decode(m.payload.as_deref().unwrap()).unwrap();
        let syms = req
            .symbol_id
            .iter()
            .map(|&i| ProtoOaSymbol {
                symbol_id: i,
                digits: if i == 2 { 3 } else { cfg.digits },
                pip_position: 4,
                min_volume: Some(cfg.min_volume),
                step_volume: Some(100_000),
                max_volume: Some(10_000_000_000),
                lot_size: Some(10_000_000),
                ..Default::default()
            })
            .collect();
        vec![msg(
            P::ProtoOaSymbolByIdRes,
            &ProtoOaSymbolByIdRes {
                ctid_trader_account_id: a,
                symbol: syms,
                ..Default::default()
            },
            id,
        )]
    } else if is(P::ProtoOaSubscribeSpotsReq) {
        let ok = msg(
            P::ProtoOaSubscribeSpotsRes,
            &ProtoOaSubscribeSpotsRes {
                ctid_trader_account_id: a,
                ..Default::default()
            },
            id,
        );
        if cfg.no_spots {
            vec![ok]
        } else if cfg.split_spots {
            vec![
                ok,
                spot(Some(cfg.bid), None),
                spot(None, Some(cfg.bid + 20)),
            ]
        } else {
            vec![
                ok,
                spot(Some(cfg.bid), Some(cfg.bid + 20)),
                spot(Some(cfg.bid + 10), Some(cfg.bid + 30)),
            ]
        }
    } else if is(P::ProtoOaReconcileReq) {
        vec![msg(
            P::ProtoOaReconcileRes,
            &ProtoOaReconcileRes {
                ctid_trader_account_id: a,
                ..Default::default()
            },
            id,
        )]
    } else if is(P::ProtoOaDealListReq) {
        let d = ProtoOaDeal {
            deal_id: 5,
            order_id: 6,
            position_id: 7,
            volume: 100_000,
            symbol_id: 1,
            execution_timestamp: 1_700_000_000_000,
            execution_price: Some(1.1),
            ..Default::default()
        };
        let d2 = ProtoOaDeal {
            deal_id: 8,
            symbol_id: 2,
            execution_price: Some(1.5),
            ..d.clone()
        };
        vec![msg(
            P::ProtoOaDealListRes,
            &ProtoOaDealListRes {
                ctid_trader_account_id: a,
                deal: vec![d, d2],
                has_more: false,
                ..Default::default()
            },
            id,
        )]
    } else if is(P::ProtoOaDealOffsetListReq) {
        let o = ProtoOaDealOffset {
            deal_id: 9,
            volume: 100_000,
            ..Default::default()
        };
        vec![msg(
            P::ProtoOaDealOffsetListRes,
            &ProtoOaDealOffsetListRes {
                ctid_trader_account_id: a,
                offset_by: vec![o],
                ..Default::default()
            },
            id,
        )]
    } else if is(P::ProtoOaNewOrderReq) {
        let r = ProtoOaNewOrderReq::decode(m.payload.as_deref().unwrap()).unwrap();
        let ot = ProtoOaOrderType::try_from(r.order_type).unwrap();
        if ot == ProtoOaOrderType::Market {
            return vec![
                exec(
                    ProtoOaExecutionType::OrderAccepted,
                    60,
                    r.client_order_id.clone(),
                ),
                exec_pos(
                    ProtoOaExecutionType::OrderFilled,
                    60,
                    r.client_order_id,
                    Some(position(77, r.volume, false)),
                    None,
                ),
            ];
        }
        if ot == ProtoOaOrderType::Stop {
            let cid = r.client_order_id.clone();
            return match cfg.stop_new {
                StopNew::Accept => vec![exec(ProtoOaExecutionType::OrderAccepted, 50, cid)],
                StopNew::Reject => vec![exec_pos(
                    ProtoOaExecutionType::OrderRejected,
                    50,
                    cid,
                    None,
                    Some("TRADING_BAD_STOPS"),
                )],
                StopNew::OrderError => vec![order_error(None, None, id)],
                StopNew::Fill => vec![
                    exec(ProtoOaExecutionType::OrderAccepted, 50, cid.clone()),
                    exec_pos(
                        ProtoOaExecutionType::OrderFilled,
                        50,
                        cid,
                        Some(position(600, r.volume, false)),
                        None,
                    ),
                ],
            };
        }
        order_events(
            cfg,
            ProtoOaExecutionType::OrderAccepted,
            42,
            r.client_order_id,
        )
    } else if is(P::ProtoOaAmendOrderReq) {
        let r = ProtoOaAmendOrderReq::decode(m.payload.as_deref().unwrap()).unwrap();
        let kind = if cfg.reject_amend {
            ProtoOaExecutionType::OrderRejected
        } else {
            ProtoOaExecutionType::OrderReplaced
        };
        if cfg.cancel_fills.is_some() && !cfg.reject_amend {
            let mut p = position(700, 0, false);
            p.position_status = ProtoOaPositionStatus::PositionStatusCreated as i32;
            return vec![exec_pos(kind, r.order_id, None, Some(p), None)];
        }
        order_events(cfg, kind, r.order_id, None)
    } else if is(P::ProtoOaAmendPositionSltpReq) {
        let r = ProtoOaAmendPositionSltpReq::decode(m.payload.as_deref().unwrap()).unwrap();
        let replaced = exec_pos(
            ProtoOaExecutionType::OrderReplaced,
            0,
            None,
            Some(position(r.position_id, cfg.min_volume, false)),
            None,
        );
        match cfg.sl {
            SlAnswer::Replaced => vec![replaced],
            SlAnswer::ReplacedThenClosed => vec![
                replaced,
                exec_pos(
                    ProtoOaExecutionType::OrderFilled,
                    61,
                    None,
                    Some(position(r.position_id, cfg.min_volume, true)),
                    None,
                ),
            ],
            SlAnswer::OrderError => vec![order_error(None, Some(r.position_id), id)],
        }
    } else if is(P::ProtoOaClosePositionReq) {
        let r = ProtoOaClosePositionReq::decode(m.payload.as_deref().unwrap()).unwrap();
        if cfg.close_error {
            return vec![order_error(None, Some(r.position_id), id)];
        }
        let filled = exec_pos(
            ProtoOaExecutionType::OrderFilled,
            62,
            None,
            Some(position(r.position_id, r.volume, true)),
            None,
        );
        if cfg.close_two_events {
            let accepted = exec_pos(
                ProtoOaExecutionType::OrderAccepted,
                62,
                None,
                Some(position(r.position_id, r.volume, false)),
                None,
            );
            return vec![accepted, filled];
        }
        vec![filled]
    } else if is(P::ProtoOaCancelOrderReq) {
        let r = ProtoOaCancelOrderReq::decode(m.payload.as_deref().unwrap()).unwrap();
        if let Some(v) = cfg.cancel_fills {
            return vec![exec_pos(
                ProtoOaExecutionType::OrderFilled,
                r.order_id,
                None,
                Some(position(700, v, false)),
                None,
            )];
        }
        order_events(cfg, ProtoOaExecutionType::OrderCancelled, r.order_id, None)
    } else {
        vec![]
    }
}

pub async fn spawn(cfg: Mock) -> Server {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let log = Arc::new(Mutex::new(Vec::new()));
    let l = log.clone();
    tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(tcp).await.unwrap();
        let mut sim = Sim::default();
        while let Some(Ok(Ws::Binary(b))) = ws.next().await {
            let m = decode_ws(&b).unwrap();
            l.lock().unwrap().push(m.clone());
            if cfg.silent.contains(&m.payload_type) {
                continue;
            }
            for r in script(&m, &cfg, &mut sim) {
                if ws.send(Ws::Binary(encode_ws(&r).into())).await.is_err() {
                    return;
                }
            }
        }
    });
    Server { url, log }
}

/// Writes a credentials file (mode 600) in a scratch directory under /var/tmp.
pub fn creds(dir: &tempfile::TempDir) -> Credentials {
    let p = write_config(dir, "demo", 0o600);
    config::load(&p).unwrap()
}

pub fn write_config(dir: &tempfile::TempDir, env: &str, mode: u32) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let p = dir.path().join("c.toml");
    std::fs::write(&p, format!("environment = \"{env}\"\nclient_id = \"CID-SECRET\"\nclient_secret = \"CSEC-SECRET\"\naccess_token = \"ACC-SECRET\"\nrefresh_token = \"REF-SECRET\"\n")).unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(mode)).unwrap();
    p
}

pub fn scratch() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("ctrader-probe-test-")
        .tempdir_in("/var/tmp")
        .unwrap()
}
