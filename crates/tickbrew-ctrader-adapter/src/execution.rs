//! The cTrader NautilusTrader execution client: reconciliation and a minimal, demo-only order path.
//!
//! Account state, orders, positions and fills come from the shared session's read-only requests.
//! The only trading requests this client writes are `ProtoOANewOrderReq` (market, limit, stop and
//! stop-limit when cTrader can represent it), `ProtoOAAmendOrderReq` and `ProtoOACancelOrderReq`, and
//! `ProtoOAClosePositionReq` for an opposite-side market order tied to an open hedged position. A same-side
//! market order adds to that position through `ProtoOANewOrderReq.positionId` unless reduce-only; the session's allow-list
//! refuses every other trading payload type. The close request takes no client order id, so it is sent with the close
//! order's client order id as its `clientMsgId`, and cTrader copies that into `order.clientOrderId` of the closing
//! order's events (measured on the demo): they match the close by client order id like any other order. A closing
//! order that carries no client order id (`closingOrder` true) is matched to the pending close by position id.
//!
//! Ownership: every new order carries the label [`ORDER_LABEL`]; the labels of the positions and orders cTrader reports,
//! in a reconciliation or an execution event, are kept in [`CtraderExecutionClientConfig::owners`].
//!
//! Event ownership: `OrderSubmitted` is emitted when the request is sent. An execution event cTrader
//! answers with (or pushes later) for an order this client sent or amended is turned into NautilusTrader
//! order events by the event pump only, in the venue's order; the request's own answer is published by the
//! session to the pump, so the request task emits nothing for it. A request refused by cTrader with an
//! error (an order error event or an error response) is the request's to report, as a rejected,
//! modify-rejected or cancel-rejected event with `<errorCode>: <description>` verbatim. An unknown outcome
//! emits nothing and is logged. Execution events for orders this client did not send keep flowing as reports.

use std::any::Any;
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{anyhow, bail};
use async_trait::async_trait;
use nautilus_common::cache::CacheView;
use nautilus_common::clients::ExecutionClient;
use nautilus_common::clock::Clock;
use nautilus_common::factories::{ClientConfig, ExecutionClientFactory, OrderEventFactory};
use nautilus_common::live::runner::try_get_exec_event_sender;
use nautilus_common::live::sender::EventSender;
use nautilus_common::messages::execution::{
    BatchCancelOrders, CancelAllOrders, CancelOrder, GenerateFillReports,
    GenerateOrderStatusReport, GenerateOrderStatusReports, GeneratePositionStatusReports,
    ModifyOrder, SubmitOrder, SubmitOrderList,
};
use nautilus_common::messages::{ExecutionEvent, ExecutionReport};
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_core::{DurationNanos, Params, UUID4, UnixNanos};
use nautilus_model::accounts::AccountAny;
use nautilus_model::enums::{
    AccountType, LiquiditySide, OmsType, OrderSide, OrderStatus, OrderType, PositionSide,
    TimeInForce, TriggerType,
};
use nautilus_model::events::{
    OrderAccepted, OrderCancelRejected, OrderCanceled, OrderDenied, OrderEventAny, OrderExpired,
    OrderFilled, OrderInitialized, OrderModifyRejected, OrderRejected, OrderSubmitted,
    OrderUpdated,
};
use nautilus_model::identifiers::{
    AccountId, ClientId, ClientOrderId, InstrumentId, PositionId, StrategyId, TradeId, TraderId,
    Venue, VenueOrderId,
};
use nautilus_model::instruments::Instrument;
use nautilus_model::orders::Order;
use nautilus_model::reports::{
    ExecutionMassStatus, FillReport, OrderStatusReport, PositionStatusReport,
};
use nautilus_model::types::{AccountBalance, Currency, MarginBalance, Money, Price, Quantity};
use prost::Message as _;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use tickbrew_ctrader::convert::{
    money_from_scaled, ms_to_ns, price_from_f64, price_to_f64, volume_from_cents,
};
use tickbrew_ctrader::pb::*;
use tickbrew_ctrader::session::{Session, SessionError, SessionEvent};
use tokio::task::JoinHandle;

use crate::instruments::{LoadedInstrument, SharedInstruments, call};
use crate::owners::{ORDER_LABEL, SharedOwners};

/// The venue serves deal history in windows of at most one week.
const MAX_DEAL_WINDOW_MS: i64 = 7 * 24 * 60 * 60 * 1000;

#[path = "catch_up.rs"]
pub mod catch_up;

const NS_PER_MS: u64 = 1_000_000;

#[derive(Clone)]
pub struct CtraderExecutionClientConfig {
    pub client_id: ClientId,
    /// The NautilusTrader account the reports and events belong to.
    pub account_id: AccountId,
    pub venue: Venue,
    /// The venue OMS, resolved before the node is built (see [`resolve_oms_type`]): NautilusTrader
    /// copies it when the client is registered, before `connect`.
    pub oms_type: OmsType,
    /// Shared with the data client; the cTrader account comes from `Session::account()`.
    pub session: Session,
    /// The resolved symbols, shared with the data client (`CtraderDataClientConfig::instruments`).
    pub instruments: Arc<SharedInstruments>,
    /// Who opened each position and working order; the client fills it from what the venue reports.
    pub owners: Arc<SharedOwners>,
    /// Link state and questions answered on the node thread.
    pub catch_up: Arc<catch_up::SharedCatchUp>,
}

impl CtraderExecutionClientConfig {
    #[must_use]
    pub fn new(
        client_id: ClientId,
        account_id: AccountId,
        venue: Venue,
        oms_type: OmsType,
        session: Session,
        instruments: Arc<SharedInstruments>,
    ) -> Self {
        Self {
            client_id,
            account_id,
            venue,
            oms_type,
            session,
            instruments,
            owners: Arc::default(),
            catch_up: Arc::default(),
        }
    }
}

impl std::fmt::Debug for CtraderExecutionClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CtraderExecutionClientConfig")
            .field("client_id", &self.client_id)
            .field("account_id", &self.account_id)
            .field("venue", &self.venue)
            .finish_non_exhaustive()
    }
}

impl ClientConfig for CtraderExecutionClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Counters for what the client could not turn into reports. Nothing is dropped silently.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExecStats {
    /// Execution events (or parts of them) that map to no NautilusTrader report.
    pub events_dropped: u64,
    /// Reconciliation entries (orders, positions, deals) that could not be converted.
    pub reports_dropped: u64,
    /// Session events lost because the client fell behind; execution events may be missing.
    pub events_lagged: u64,
}

#[derive(Default)]
struct Counters {
    events_dropped: AtomicU64,
    reports_dropped: AtomicU64,
    events_lagged: AtomicU64,
}

/// How a venue symbol becomes an instrument.
struct Sym {
    symbol_id: i64,
    instrument_id: InstrumentId,
    quote_currency: Currency,
    price_precision: u8,
    size_precision: u8,
}

#[derive(Clone)]
struct Tracked {
    strategy_id: StrategyId,
    instrument_id: InstrumentId,
    client_order_id: ClientOrderId,
}

/// Turns venue entities into NautilusTrader reports. Built at connect time from the trader and
/// the shared instruments; every conversion that cannot be exact is an error, never a guess.
struct Mapper {
    trader_id: TraderId,
    account_id: AccountId,
    hedged: bool,
    currency: Currency,
    money_digits: u32,
    symbols: HashMap<i64, Sym>,
    /// Orders this client sent or amended, by client order id: their execution events become order events.
    /// Keys are `c:<client order id>` and `v:<venue order id>`: events without a client order id (orders placed
    /// elsewhere that this client amends or cancels) map by venue order id. `p:<position id>` is a pending close
    /// whose closing order is not seen yet: cTrader echoes the close request's `clientMsgId` (the close order's client
    /// order id, `c:`) in the closing order's events, and a closing order without a client order id maps by position
    /// id (`p:`) as a fallback.
    tracked: Mutex<HashMap<String, Tracked>>,
    /// Shared with the configuration's holder.
    owners: Arc<SharedOwners>,
}

fn ms_to_unix(ms: i64) -> Result<UnixNanos, String> {
    ms_to_ns(ms)
        .and_then(|n| u64::try_from(n).ok())
        .map(UnixNanos::from)
        .ok_or_else(|| format!("timestamp {ms} ms is out of range"))
}

/// The trigger type of a stop order. The protocol default is TRADE; OPPOSITE (buy on the bid, sell on
/// the ask) has no NautilusTrader equivalent.
fn trigger_type_of(raw: Option<i32>) -> Result<TriggerType, String> {
    let raw = raw.unwrap_or(ProtoOaOrderTriggerMethod::Trade as i32);
    match ProtoOaOrderTriggerMethod::try_from(raw) {
        Ok(ProtoOaOrderTriggerMethod::Trade) => Ok(TriggerType::BidAsk),
        Ok(ProtoOaOrderTriggerMethod::DoubleTrade) => Ok(TriggerType::DoubleBidAsk),
        Ok(ProtoOaOrderTriggerMethod::Opposite | ProtoOaOrderTriggerMethod::DoubleOpposite) => {
            Err("the OPPOSITE stop trigger methods have no NautilusTrader trigger type".into())
        }
        Err(_) => Err(format!("unknown stop trigger method {raw}")),
    }
}

fn order_type_of(raw: i32) -> Result<OrderType, String> {
    match ProtoOaOrderType::try_from(raw) {
        Ok(ProtoOaOrderType::Market | ProtoOaOrderType::MarketRange) => Ok(OrderType::Market),
        Ok(ProtoOaOrderType::Limit) => Ok(OrderType::Limit),
        Ok(ProtoOaOrderType::Stop) => Ok(OrderType::StopMarket),
        Ok(ProtoOaOrderType::StopLimit) => Ok(OrderType::StopLimit),
        Ok(ProtoOaOrderType::StopLossTakeProfit) => {
            Err("stop loss / take profit orders have no NautilusTrader order report".into())
        }
        Err(_) => Err(format!("unknown order type {raw}")),
    }
}

/// `<errorCode>: <description>` as cTrader sent it.
fn venue_reason(code: &str, description: Option<&str>) -> String {
    match description {
        Some(d) if !d.is_empty() => format!("{code}: {d}"),
        _ => code.to_string(),
    }
}

fn side_of(raw: i32) -> Result<OrderSide, String> {
    match ProtoOaTradeSide::try_from(raw) {
        Ok(ProtoOaTradeSide::Buy) => Ok(OrderSide::Buy),
        Ok(ProtoOaTradeSide::Sell) => Ok(OrderSide::Sell),
        Err(_) => Err(format!("unknown trade side {raw}")),
    }
}

impl Mapper {
    fn sym(&self, symbol_id: i64) -> Result<&Sym, String> {
        self.symbols
            .get(&symbol_id)
            .ok_or_else(|| format!("symbol {symbol_id} is not a configured instrument"))
    }

    fn quantity(sym: &Sym, cents: i64) -> Result<Quantity, String> {
        Quantity::from_decimal_dp(volume_from_cents(cents), sym.size_precision)
            .map_err(|e| format!("volume {cents} cents: {e}"))
    }

    fn decimal_price(sym: &Sym, price: f64) -> Result<Decimal, String> {
        price_from_f64(price, u32::from(sym.price_precision))
            .ok_or_else(|| format!("price {price} cannot be converted"))
    }

    fn price(sym: &Sym, price: f64) -> Result<Price, String> {
        Price::from_decimal_dp(Self::decimal_price(sym, price)?, sym.price_precision)
            .map_err(|e| format!("price {price}: {e}"))
    }

    fn money(&self, raw: i64, digits: Option<u32>) -> Result<Money, String> {
        let d = money_from_scaled(raw, digits.unwrap_or(self.money_digits))
            .ok_or_else(|| format!("money {raw} cannot be converted"))?;
        Money::from_decimal_exact(d, self.currency).map_err(|e| format!("money {raw}: {e}"))
    }

    fn venue_position_id(&self, position_id: i64) -> Result<Option<PositionId>, String> {
        if !self.hedged {
            return Ok(None);
        }
        PositionId::new_checked(position_id.to_string())
            .map(Some)
            .map_err(|e| format!("position id {position_id}: {e}"))
    }

    fn order_report(
        &self,
        o: &ProtoOaOrder,
        ts_init: UnixNanos,
    ) -> Result<OrderStatusReport, String> {
        let td = &o.trade_data;
        let sym = self.sym(td.symbol_id)?;
        let order_type = order_type_of(o.order_type)?;
        let tif_raw = o
            .time_in_force
            .unwrap_or(ProtoOaTimeInForce::ImmediateOrCancel as i32);
        let time_in_force = match ProtoOaTimeInForce::try_from(tif_raw) {
            Ok(ProtoOaTimeInForce::GoodTillDate) => TimeInForce::Gtd,
            Ok(ProtoOaTimeInForce::GoodTillCancel) => TimeInForce::Gtc,
            Ok(ProtoOaTimeInForce::ImmediateOrCancel) => TimeInForce::Ioc,
            Ok(ProtoOaTimeInForce::FillOrKill) => TimeInForce::Fok,
            Ok(ProtoOaTimeInForce::MarketOnOpen) => TimeInForce::AtTheOpen,
            Err(_) => return Err(format!("unknown time in force {tif_raw}")),
        };
        let mut status = match ProtoOaOrderStatus::try_from(o.order_status) {
            Ok(ProtoOaOrderStatus::OrderStatusAccepted) => OrderStatus::Accepted,
            Ok(ProtoOaOrderStatus::OrderStatusFilled) => OrderStatus::Filled,
            Ok(ProtoOaOrderStatus::OrderStatusRejected) => OrderStatus::Rejected,
            Ok(ProtoOaOrderStatus::OrderStatusExpired) => OrderStatus::Expired,
            Ok(ProtoOaOrderStatus::OrderStatusCancelled) => OrderStatus::Canceled,
            Err(_) => return Err(format!("unknown order status {}", o.order_status)),
        };
        let filled_cents = o
            .executed_volume
            .unwrap_or(if status == OrderStatus::Filled {
                td.volume
            } else {
                0
            });
        if status == OrderStatus::Accepted && filled_cents > 0 && filled_cents < td.volume {
            status = OrderStatus::PartiallyFilled;
        }
        let ts_last = o.utc_last_update_timestamp.map(ms_to_unix).transpose()?;
        let ts_accepted = td
            .open_timestamp
            .map(ms_to_unix)
            .transpose()?
            .or(ts_last)
            .unwrap_or(ts_init);
        let venue_order_id = VenueOrderId::new_checked(o.order_id.to_string())
            .map_err(|e| format!("order id {}: {e}", o.order_id))?;
        let client_order_id = o
            .client_order_id
            .as_deref()
            .and_then(|c| ClientOrderId::new_checked(c).ok());
        // Stop kinds only exist in NautilusTrader with a trigger price and a trigger type.
        let stop = matches!(order_type, OrderType::StopMarket | OrderType::StopLimit);
        let stop_price = if stop {
            Some(
                o.stop_price
                    .ok_or_else(|| format!("stop order {} has no stopPrice", o.order_id))?,
            )
        } else {
            None
        };
        let trigger_type = if stop {
            Some(trigger_type_of(o.stop_trigger_method)?)
        } else {
            None
        };
        // cTrader STOP_LIMIT orders carry a stopPrice and slippageInPoints, which the protocol does not
        // define as a price: only a limitPrice the venue sent is a limit price.
        if order_type == OrderType::StopLimit && o.limit_price.is_none() {
            return Err(format!(
                "stop-limit order {} has no limitPrice (the venue sends slippageInPoints, which is not a price)",
                o.order_id
            ));
        }
        let mut r = OrderStatusReport::new(
            self.account_id,
            sym.instrument_id,
            client_order_id,
            venue_order_id,
            Some(side_of(td.trade_side)?),
            order_type,
            time_in_force,
            status,
            Self::quantity(sym, td.volume)?,
            Self::quantity(sym, filled_cents)?,
            ts_accepted,
            ts_last.unwrap_or(ts_accepted),
            ts_init,
            None,
        );
        if let Some(p) = o.limit_price {
            r = r.with_price(Self::price(sym, p)?);
        }
        if let (Some(p), Some(t)) = (stop_price, trigger_type) {
            r = r
                .with_trigger_price(Self::price(sym, p)?)
                .with_trigger_type(t);
        }
        if let Some(p) = o.execution_price {
            r = r.with_avg_px(Self::decimal_price(sym, p)?);
        }
        if let Some(id) = o.position_id
            && let Some(id) = self.venue_position_id(id)?
        {
            r = r.with_venue_position_id(id);
        }
        if let Some(ms) = o.expiration_timestamp {
            r = r.with_expire_time(ms_to_unix(ms)?);
        }
        Ok(r)
    }

    /// Records who opened what the venue reports, under the ids the reports use. It is called before the reports or
    /// events of the same message are sent, so whoever handles one already reads the owner. An entry that maps to no
    /// report is recorded too.
    fn record_owners<'a>(
        &self,
        orders: impl IntoIterator<Item = &'a ProtoOaOrder>,
        positions: impl IntoIterator<Item = &'a ProtoOaPosition>,
    ) {
        self.record_owners_except(orders, positions, &Default::default());
    }

    /// `newer` are positions that an event changed while this was being read: their price stays
    /// the event's.
    fn record_owners_except<'a>(
        &self,
        orders: impl IntoIterator<Item = &'a ProtoOaOrder>,
        positions: impl IntoIterator<Item = &'a ProtoOaPosition>,
        newer: &std::collections::HashSet<i64>,
    ) {
        for o in orders {
            if let Ok(id) = VenueOrderId::new_checked(o.order_id.to_string()) {
                self.owners.record_order(id, o.trade_data.label.as_deref());
            }
        }
        for p in positions {
            // The empty placeholder of a pending order is no position yet: nobody opened it.
            if ProtoOaPositionStatus::try_from(p.position_status)
                == Ok(ProtoOaPositionStatus::PositionStatusCreated)
            {
                continue;
            }
            if let Ok(Some(id)) = self.venue_position_id(p.position_id) {
                self.owners
                    .record_position(id, p.trade_data.label.as_deref());
                if newer.contains(&p.position_id) {
                    continue;
                }
                // Averages need not lie on the instrument's tick grid. Use the wire's nine decimal places.
                let price = (ProtoOaPositionStatus::try_from(p.position_status)
                    == Ok(ProtoOaPositionStatus::PositionStatusOpen))
                .then_some(p.price)
                .flatten()
                .and_then(|price| price_from_f64(price, 9))
                .map(|price| price.normalize().to_string());
                self.owners.record_venue_price(id, price);
            }
        }
    }

    /// `None` for the empty placeholder the venue creates for a pending order.
    fn position_report(
        &self,
        p: &ProtoOaPosition,
        ts_init: UnixNanos,
    ) -> Result<Option<PositionStatusReport>, String> {
        let td = &p.trade_data;
        let sym = self.sym(td.symbol_id)?;
        let (side, quantity) = match ProtoOaPositionStatus::try_from(p.position_status) {
            Ok(ProtoOaPositionStatus::PositionStatusOpen) => {
                let side = if side_of(td.trade_side)? == OrderSide::Buy {
                    PositionSide::Long
                } else {
                    PositionSide::Short
                };
                (side, Self::quantity(sym, td.volume)?)
            }
            Ok(ProtoOaPositionStatus::PositionStatusClosed) => {
                (PositionSide::Flat, Quantity::zero(sym.size_precision))
            }
            Ok(ProtoOaPositionStatus::PositionStatusCreated) => return Ok(None),
            Ok(_) | Err(_) => {
                return Err(format!(
                    "position {} has status {}, which is not a position",
                    p.position_id, p.position_status
                ));
            }
        };
        let ts_last = p
            .utc_last_update_timestamp
            .or(td.open_timestamp)
            .map(ms_to_unix)
            .transpose()?
            .unwrap_or(ts_init);
        let avg_px_open = if side == PositionSide::Flat {
            None
        } else {
            p.price.map(|px| Self::decimal_price(sym, px)).transpose()?
        };
        Ok(Some(PositionStatusReport::new(
            self.account_id,
            sym.instrument_id,
            side,
            quantity,
            ts_last,
            ts_init,
            None,
            self.venue_position_id(p.position_id)?,
            avg_px_open,
        )))
    }

    /// `None` for a deal that executed nothing (rejected, missed, ...).
    fn fill_report(
        &self,
        d: &ProtoOaDeal,
        ts_init: UnixNanos,
    ) -> Result<Option<FillReport>, String> {
        if !matches!(
            ProtoOaDealStatus::try_from(d.deal_status),
            Ok(ProtoOaDealStatus::Filled | ProtoOaDealStatus::PartiallyFilled)
        ) || d.filled_volume <= 0
        {
            return Ok(None);
        }
        let sym = self.sym(d.symbol_id)?;
        let price = Self::price(
            sym,
            d.execution_price
                .ok_or_else(|| format!("deal {} has no execution price", d.deal_id))?,
        )?;
        // cTrader reports a charge as a negative amount; NautilusTrader reports it as a positive one.
        let commission = match d.commission {
            Some(c) => self.money(
                c.checked_neg()
                    .ok_or_else(|| "commission out of range".to_string())?,
                d.money_digits,
            )?,
            None => self.money(0, None)?,
        };
        Ok(Some(FillReport::new(
            self.account_id,
            sym.instrument_id,
            VenueOrderId::new_checked(d.order_id.to_string())
                .map_err(|e| format!("order id {}: {e}", d.order_id))?,
            TradeId::new_checked(d.deal_id.to_string())
                .map_err(|e| format!("deal id {}: {e}", d.deal_id))?,
            side_of(d.trade_side)?,
            Self::quantity(sym, d.filled_volume)?,
            price,
            commission,
            LiquiditySide::NoLiquiditySide,
            None,
            self.venue_position_id(d.position_id)?,
            ms_to_unix(d.execution_timestamp)?,
            ts_init,
            None,
        )))
    }

    fn tracked_map(&self) -> std::sync::MutexGuard<'_, HashMap<String, Tracked>> {
        self.tracked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn track(
        &self,
        client_order_id: ClientOrderId,
        strategy_id: StrategyId,
        instrument_id: InstrumentId,
        venue_order_id: Option<VenueOrderId>,
    ) {
        let t = Tracked {
            strategy_id,
            instrument_id,
            client_order_id,
        };
        let mut map = self.tracked_map();
        map.insert(format!("c:{client_order_id}"), t.clone());
        if let Some(v) = venue_order_id {
            map.insert(format!("v:{v}"), t);
        }
    }

    /// Registers a close of `position_id` before its request is sent, as pending (`p:`: its closing order is not seen
    /// yet). `false` when a close of that position is already pending or in flight (`q:`: its closing order is bound):
    /// its events could not be told apart, so nothing is registered.
    fn track_close(
        &self,
        client_order_id: ClientOrderId,
        strategy_id: StrategyId,
        instrument_id: InstrumentId,
        position_id: i64,
    ) -> bool {
        let mut map = self.tracked_map();
        let key = format!("p:{position_id}");
        if map.contains_key(&key) || map.contains_key(&format!("q:{position_id}")) {
            return false;
        }
        let t = Tracked {
            strategy_id,
            instrument_id,
            client_order_id,
        };
        map.insert(format!("c:{client_order_id}"), t.clone());
        map.insert(key, t);
        true
    }

    /// Forgets an order under all of its keys (client order id, venue order id, pending or in-flight close position).
    fn untrack(&self, client_order_id: &ClientOrderId) {
        self.tracked_map()
            .retain(|_, t| t.client_order_id != *client_order_id);
    }

    /// The order events of an execution event for an order this client sent or amended; `None` when the order is
    /// not tracked (the event then goes out as reports). The second element counts the parts that map to none.
    fn tracked_events(
        &self,
        ev: &ProtoOaExecutionEvent,
        ts_init: UnixNanos,
    ) -> Option<(Vec<OrderEventAny>, u64)> {
        use ProtoOaExecutionType as T;
        let o = ev.order.as_ref()?;
        let found = {
            let mut map = self.tracked_map();
            let by_client = o
                .client_order_id
                .as_deref()
                .and_then(|c| map.get(&format!("c:{c}")).cloned());
            let t = match by_client.or_else(|| map.get(&format!("v:{}", o.order_id)).cloned()) {
                Some(t) => t,
                // cTrader's closing order of a `ProtoOAClosePositionReq` carries the request's `clientMsgId`,
                // which is the close's client order id: `c:` above found it. A closing market order with no
                // client order id maps, until its venue id is learned, by its position. Nothing else does: an
                // order with another client order id (a stop-out, SL/TP or other client's order) is not the close.
                None if is_close_position_order(o) => o
                    .position_id
                    .and_then(|p| map.get(&format!("p:{p}")).cloned())?,
                None => return None,
            };
            // The venue id is learned from the first event: later ones map by it too.
            map.insert(format!("v:{}", o.order_id), t.clone());
            // The close is bound: its pending entry matches no more (a second closing order of the position is
            // not this close's), but it still blocks a second close of the position until the order is terminal.
            let pending: Vec<String> = map
                .iter()
                .filter(|(k, v)| k.starts_with("p:") && v.client_order_id == t.client_order_id)
                .map(|(k, _)| k.clone())
                .collect();
            for key in pending {
                map.remove(&key);
                map.insert(format!("q:{}", &key[2..]), t.clone());
            }
            t
        };
        let Tracked {
            strategy_id,
            instrument_id,
            client_order_id,
        } = found;
        let kind = T::try_from(ev.execution_type).ok()?;
        let built = (|| -> Result<Option<(OrderEventAny, bool)>, String> {
            let venue_order_id = VenueOrderId::new_checked(o.order_id.to_string())
                .map_err(|e| format!("order id {}: {e}", o.order_id))?;
            let ts_event = o
                .utc_last_update_timestamp
                .map(ms_to_unix)
                .transpose()?
                .unwrap_or(ts_init);
            let (trader_id, account_id) = (self.trader_id, self.account_id);
            Ok(Some(match kind {
                T::OrderAccepted => (
                    OrderEventAny::Accepted(OrderAccepted::new(
                        trader_id,
                        strategy_id,
                        instrument_id,
                        client_order_id,
                        venue_order_id,
                        account_id,
                        UUID4::new(),
                        ts_event,
                        ts_init,
                        false,
                    )),
                    false,
                ),
                T::OrderRejected => (
                    OrderEventAny::Rejected(OrderRejected::new(
                        trader_id,
                        strategy_id,
                        instrument_id,
                        client_order_id,
                        account_id,
                        ev.error_code
                            .clone()
                            .unwrap_or_else(|| "ORDER_REJECTED".into())
                            .into(),
                        UUID4::new(),
                        ts_event,
                        ts_init,
                        false,
                        false,
                    )),
                    true,
                ),
                T::OrderReplaced => {
                    let sym = self.sym(o.trade_data.symbol_id)?;
                    (
                        OrderEventAny::Updated(OrderUpdated::new(
                            trader_id,
                            strategy_id,
                            instrument_id,
                            client_order_id,
                            Self::quantity(sym, o.trade_data.volume)?,
                            UUID4::new(),
                            ts_event,
                            ts_init,
                            false,
                            Some(venue_order_id),
                            Some(account_id),
                            o.limit_price.map(|p| Self::price(sym, p)).transpose()?,
                            o.stop_price.map(|p| Self::price(sym, p)).transpose()?,
                            None,
                            false,
                        )),
                        false,
                    )
                }
                T::OrderCancelRejected => (
                    OrderEventAny::CancelRejected(OrderCancelRejected::new(
                        trader_id,
                        strategy_id,
                        instrument_id,
                        client_order_id,
                        ev.error_code
                            .clone()
                            .unwrap_or_else(|| "ORDER_CANCEL_REJECTED".into())
                            .into(),
                        UUID4::new(),
                        ts_event,
                        ts_init,
                        false,
                        Some(venue_order_id),
                        Some(account_id),
                    )),
                    false,
                ),
                T::OrderCancelled => (
                    OrderEventAny::Canceled(OrderCanceled::new(
                        trader_id,
                        strategy_id,
                        instrument_id,
                        client_order_id,
                        UUID4::new(),
                        ts_event,
                        ts_init,
                        false,
                        Some(venue_order_id),
                        Some(account_id),
                        None,
                    )),
                    true,
                ),
                T::OrderExpired => (
                    OrderEventAny::Expired(OrderExpired::new(
                        trader_id,
                        strategy_id,
                        instrument_id,
                        client_order_id,
                        UUID4::new(),
                        ts_event,
                        ts_init,
                        false,
                        Some(venue_order_id),
                        Some(account_id),
                    )),
                    true,
                ),
                T::OrderFilled | T::OrderPartialFill => {
                    let Some(deal) = ev.deal.as_ref() else {
                        return Err("a fill without a deal".into());
                    };
                    let Some(f) = self.fill_report(deal, ts_init)? else {
                        return Ok(None);
                    };
                    let sym = self.sym(deal.symbol_id)?;
                    let done = ProtoOaOrderStatus::try_from(o.order_status)
                        == Ok(ProtoOaOrderStatus::OrderStatusFilled);
                    (
                        OrderEventAny::Filled(OrderFilled::new(
                            trader_id,
                            strategy_id,
                            instrument_id,
                            client_order_id,
                            f.venue_order_id,
                            account_id,
                            f.trade_id,
                            f.order_side,
                            order_type_of(o.order_type)?,
                            f.last_qty,
                            f.last_px,
                            sym.quote_currency,
                            f.liquidity_side,
                            UUID4::new(),
                            f.ts_event,
                            ts_init,
                            false,
                            f.venue_position_id,
                            Some(f.commission),
                            None,
                        )),
                        done,
                    )
                }
                _ => {
                    return Err(format!(
                        "execution type {} has no order event",
                        ev.execution_type
                    ));
                }
            }))
        })();
        match built {
            Ok(Some((event, terminal))) => {
                if terminal {
                    self.untrack(&client_order_id);
                }
                Some((vec![event], 0))
            }
            Ok(None) => Some((Vec::new(), 0)),
            Err(e) => {
                log::error!("execution event for order {} was dropped: {e}", o.order_id);
                Some((Vec::new(), 1))
            }
        }
    }

    /// The reports one execution event stands for, and how many of its parts map to none.
    fn event_reports(
        &self,
        ev: &ProtoOaExecutionEvent,
        ts_init: UnixNanos,
    ) -> (Vec<ExecutionReport>, u64) {
        use ProtoOaExecutionType as T;
        let kind = T::try_from(ev.execution_type);
        let fills = matches!(kind, Ok(T::OrderFilled | T::OrderPartialFill));
        if !matches!(
            kind,
            Ok(T::OrderAccepted
                | T::OrderReplaced
                | T::OrderCancelled
                | T::OrderExpired
                | T::OrderRejected
                | T::OrderFilled
                | T::OrderPartialFill)
        ) {
            log::warn!(
                "execution event of type {} maps to no NautilusTrader report and was dropped",
                ev.execution_type
            );
            return (Vec::new(), 1);
        }
        let (mut out, mut dropped) = (Vec::new(), 0);
        // A fill is mapped whether or not the order part maps: a server-side stop loss closes a
        // position with an order of its own kind (STOP_LOSS_TAKE_PROFIT) that has no report.
        let fill = ev
            .deal
            .as_ref()
            .filter(|_| fills)
            .map(|d| (d, self.fill_report(d, ts_init)));
        let order = ev
            .order
            .as_ref()
            .map(|o| (o, self.order_report(o, ts_init)));
        match (order, fill) {
            (Some((_, Ok(r))), Some((_, Ok(Some(fill))))) => {
                out.push(ExecutionReport::OrderWithFills(Box::new(r), vec![fill]))
            }
            (Some((_, Ok(r))), None | Some((_, Ok(None)))) => {
                out.push(ExecutionReport::Order(Box::new(r)))
            }
            (Some((o, Ok(_))), Some((d, Err(e)))) => {
                log::error!(
                    "execution event for order {} was dropped: deal {}: {e}",
                    o.order_id,
                    d.deal_id
                );
                dropped += 1;
            }
            (order, fill) => {
                if let Some((o, Err(e))) = order {
                    log::error!(
                        "the order part of an execution event for order {} was dropped: {e}",
                        o.order_id
                    );
                    dropped += 1;
                }
                match fill {
                    Some((_, Ok(Some(f)))) => out.push(ExecutionReport::Fill(Box::new(f))),
                    Some((d, Err(e))) => {
                        log::error!(
                            "the deal {} of an execution event was dropped: {e}",
                            d.deal_id
                        );
                        dropped += 1;
                    }
                    Some((_, Ok(None))) | None => {}
                }
            }
        }
        if let Some(position) = &ev.position {
            match self.position_report(position, ts_init) {
                Ok(Some(r)) => out.push(ExecutionReport::Position(Box::new(r))),
                Ok(None) => {}
                Err(e) => {
                    log::error!(
                        "execution event for position {} was dropped: {e}",
                        position.position_id
                    );
                    dropped += 1;
                }
            }
        }
        (out, dropped)
    }
}

const NOT_CONNECTED: &str = "the cTrader execution client is not connected";

/// Which order operation a request is, for the rejection it can end in.
#[derive(Clone, Copy)]
enum Kind {
    Submit,
    Modify,
    Cancel,
}

/// The order a request is about.
struct Ident {
    strategy_id: StrategyId,
    instrument_id: InstrumentId,
    client_order_id: ClientOrderId,
    venue_order_id: Option<VenueOrderId>,
    causation_id: Option<UUID4>,
}

/// Sends order events of the requests this client writes.
#[derive(Clone)]
struct Events {
    trader_id: TraderId,
    account_id: AccountId,
    sender: EventSender<ExecutionEvent>,
}

impl Events {
    fn emit(&self, event: OrderEventAny) -> anyhow::Result<()> {
        self.sender
            .send(ExecutionEvent::Order(event))
            .map_err(|e| anyhow!("failed to emit an execution event: {e}"))
    }

    fn submitted(&self, id: &Ident) -> anyhow::Result<()> {
        let ts = now();
        self.emit(OrderEventAny::Submitted(OrderSubmitted::new(
            self.trader_id,
            id.strategy_id,
            id.instrument_id,
            id.client_order_id,
            self.account_id,
            UUID4::new(),
            ts,
            ts,
        )))
    }

    /// A command refused before anything was sent: the order never left NautilusTrader (an order released by the
    /// emulator cannot be rejected, only denied).
    fn denied(&self, id: &Ident, reason: &str) -> anyhow::Result<()> {
        let ts = now();
        self.emit(OrderEventAny::Denied(OrderDenied::new(
            self.trader_id,
            id.strategy_id,
            id.instrument_id,
            id.client_order_id,
            reason.into(),
            UUID4::new(),
            ts,
            ts,
        )))
    }

    fn rejected(&self, id: &Ident, reason: &str) -> anyhow::Result<()> {
        let ts = now();
        self.emit(OrderEventAny::Rejected(OrderRejected::new(
            self.trader_id,
            id.strategy_id,
            id.instrument_id,
            id.client_order_id,
            self.account_id,
            reason.into(),
            UUID4::new(),
            ts,
            ts,
            false,
            false,
        )))
    }

    fn modify_rejected(&self, id: &Ident, reason: &str) -> anyhow::Result<()> {
        let ts = now();
        let mut event = OrderModifyRejected::new(
            self.trader_id,
            id.strategy_id,
            id.instrument_id,
            id.client_order_id,
            reason.into(),
            UUID4::new(),
            ts,
            ts,
            false,
            id.venue_order_id,
            Some(self.account_id),
        );
        event.causation_id = id.causation_id;
        self.emit(OrderEventAny::ModifyRejected(event))
    }

    fn cancel_rejected(&self, id: &Ident, reason: &str) -> anyhow::Result<()> {
        let ts = now();
        let mut event = OrderCancelRejected::new(
            self.trader_id,
            id.strategy_id,
            id.instrument_id,
            id.client_order_id,
            reason.into(),
            UUID4::new(),
            ts,
            ts,
            false,
            id.venue_order_id,
            Some(self.account_id),
        );
        event.causation_id = id.causation_id;
        self.emit(OrderEventAny::CancelRejected(event))
    }
}

/// Whether `o`, which no tracked client order id or venue order id names, can be the closing order of a pending
/// close by position id (the fallback): a market order that closes a position, with no client order id (absent or
/// empty), and not a server stop-out. cTrader's own closing order of a `ProtoOAClosePositionReq` carries the
/// request's `clientMsgId` (the close's client order id) and matches by it before this is asked. A stop loss or take
/// profit order, an order with a client order id of its own and a stop-out are other orders of the position and
/// never match a pending close.
fn is_close_position_order(o: &ProtoOaOrder) -> bool {
    o.closing_order == Some(true)
        && o.client_order_id.as_deref().is_none_or(str::is_empty)
        && o.is_stop_out != Some(true)
        && matches!(
            ProtoOaOrderType::try_from(o.order_type),
            Ok(ProtoOaOrderType::Market | ProtoOaOrderType::MarketRange)
        )
}

/// Ends a request. An execution event answer is the pump's (the session published it before resolving the
/// request); an error from cTrader is a rejection carrying its code and description verbatim; a lost answer
/// emits nothing, because nothing was reported.
fn settle(
    result: Result<ProtoMessage, SessionError>,
    kind: Kind,
    events: &Events,
    mapper: &Mapper,
    id: &Ident,
) {
    let reason = match result {
        Ok(m) if m.payload_type == ProtoOaPayloadType::ProtoOaExecutionEvent as u32 => {
            // The pump owns an execution event that names an order. One that names none cannot reach an order
            // there, so a refusal in it is this request's to report.
            match ProtoOaExecutionEvent::decode(m.payload.as_deref().unwrap_or_default()) {
                Ok(ev)
                    if ev.order.is_none()
                        && matches!(
                            ProtoOaExecutionType::try_from(ev.execution_type),
                            Ok(ProtoOaExecutionType::OrderRejected
                                | ProtoOaExecutionType::OrderCancelRejected)
                        ) =>
                {
                    venue_reason(ev.error_code.as_deref().unwrap_or("ORDER_REJECTED"), None)
                }
                _ => return,
            }
        }
        Ok(m) if m.payload_type == ProtoOaPayloadType::ProtoOaOrderErrorEvent as u32 => {
            match ProtoOaOrderErrorEvent::decode(m.payload.as_deref().unwrap_or_default()) {
                Ok(e) => venue_reason(&e.error_code, e.description.as_deref()),
                Err(e) => {
                    log::error!(
                        "order {}: undecodable order error answer ({e}); the outcome is unknown",
                        id.client_order_id
                    );
                    return;
                }
            }
        }
        Ok(m) => {
            log::error!(
                "order {}: unexpected answer of payload type {}; the outcome is unknown",
                id.client_order_id,
                m.payload_type
            );
            return;
        }
        Err(SessionError::UnknownOutcome {
            client_msg_id,
            reason,
        }) => {
            log::error!(
                "order {}: the outcome of request {client_msg_id} is unknown ({reason:?}); it was not resent and the order keeps its last reported state",
                id.client_order_id
            );
            return;
        }
        Err(SessionError::Protocol(e)) => {
            log::error!(
                "order {}: protocol error ({e}); the outcome is unknown",
                id.client_order_id
            );
            return;
        }
        Err(SessionError::Remote { code, description }) => venue_reason(&code, Some(&description)),
        // Not sent: refused by the session, not connected, or closed.
        Err(e) => e.to_string(),
    };
    let sent = match kind {
        Kind::Submit => {
            mapper.untrack(&id.client_order_id);
            events.rejected(id, &reason)
        }
        Kind::Modify => events.modify_rejected(id, &reason),
        Kind::Cancel => events.cancel_rejected(id, &reason),
    };
    if let Err(e) = sent {
        log::error!("order {}: {e}", id.client_order_id);
    }
}

impl Mapper {
    fn price_f64(sym_price_precision: u8, p: Price) -> Result<f64, String> {
        price_to_f64(p.as_decimal(), u32::from(sym_price_precision))
            .ok_or_else(|| format!("price {p} cannot be sent"))
    }

    fn volume_cents(q: Quantity) -> Result<i64, String> {
        let cents = q.as_decimal() * Decimal::from(100);
        if cents.fract() != Decimal::ZERO {
            return Err(format!(
                "quantity {q} is not a whole number of cents of a unit"
            ));
        }
        cents
            .to_i64()
            .filter(|c| *c > 0)
            .ok_or_else(|| format!("quantity {q} cannot be sent"))
    }

    /// The flags and links no cTrader order of this client can carry. Reduce-only is what a close is, so only the
    /// close path allows it.
    fn check_plain_order(init: &OrderInitialized, reduce_only_allowed: bool) -> Result<(), String> {
        if init.post_only
            || (init.reduce_only && !reduce_only_allowed)
            || init.quote_quantity
            || init.display_qty.is_some()
        {
            return Err(if reduce_only_allowed {
                "post-only, quote-quantity and display-quantity orders are not supported by the cTrader order path".into()
            } else {
                "post-only, reduce-only, quote-quantity and display-quantity orders are not supported by the cTrader order path".into()
            });
        }
        if init.contingency_type.is_some()
            || init.parent_order_id.is_some()
            || init
                .linked_order_ids
                .as_ref()
                .is_some_and(|l| !l.is_empty())
        {
            return Err(
                "contingent (bracket, OCO, OTO) orders are not supported by the cTrader order path"
                    .into(),
            );
        }
        Ok(())
    }

    /// The cTrader position id a NautilusTrader position id names: a positive number in its canonical form (no
    /// leading zeros), as the venue issues them: the fills carry the same text back.
    fn ctrader_position_id(position_id: PositionId) -> Result<i64, String> {
        let raw = position_id.to_string();
        raw.chars()
            .all(|c| c.is_ascii_digit())
            .then(|| raw.parse::<i64>().ok())
            .flatten()
            .filter(|id| *id > 0 && id.to_string() == raw)
            .ok_or_else(|| format!("position id {raw} is not a cTrader position id"))
    }

    /// The `ProtoOAClosePositionReq` for an opposite-side market order tied to a position, or why cTrader cannot take
    /// it as given. The request carries the position and the volume only: cTrader closes against the position's
    /// side, and takes no client order id, order side or time in force. The order's client order id travels as the
    /// message's `clientMsgId` (see `close_one`), so it must fit the 50 characters cTrader keeps for a client order id.
    fn close_position_req(
        &self,
        account: i64,
        init: &OrderInitialized,
        position_id: PositionId,
    ) -> Result<ProtoOaClosePositionReq, String> {
        self.symbol_for(init.instrument_id)?;
        let position_id = Self::ctrader_position_id(position_id)?;
        let client_order_id = init.client_order_id.to_string();
        if client_order_id.len() > 50 {
            return Err(format!(
                "client order id {client_order_id} is longer than the 50 characters cTrader echoes for the closing order"
            ));
        }
        // The id is the close request's `clientMsgId`, and the session refuses an empty one and one starting with
        // `tb-` (the prefix it names its own requests with) before writing: deny here, before the order is tracked.
        if client_order_id.is_empty() || client_order_id.starts_with("tb-") {
            return Err(format!(
                "client order id {client_order_id:?} is empty or starts with \"tb-\", which the session reserves for its own requests"
            ));
        }
        Self::check_plain_order(init, true)?;
        if init.time_in_force != TimeInForce::Gtc {
            return Err(format!(
                "time in force {:?} is not supported when closing a position",
                init.time_in_force
            ));
        }
        Ok(ProtoOaClosePositionReq {
            ctid_trader_account_id: account,
            position_id,
            volume: Self::volume_cents(init.quantity)?,
            ..Default::default()
        })
    }

    fn symbol_for(&self, instrument_id: InstrumentId) -> Result<&Sym, String> {
        self.symbols
            .values()
            .find(|s| s.instrument_id == instrument_id)
            .ok_or_else(|| format!("instrument {instrument_id} is not a configured cTrader symbol"))
    }

    /// The `ProtoOANewOrderReq` for an order, or why cTrader cannot take it as given: nothing is approximated.
    fn new_order_req(
        &self,
        account: i64,
        init: &OrderInitialized,
    ) -> Result<ProtoOaNewOrderReq, String> {
        let sym = self.symbol_for(init.instrument_id)?;
        let pp = sym.price_precision;
        let client_order_id = init.client_order_id.to_string();
        if client_order_id.len() > 50 {
            return Err(format!(
                "client order id {client_order_id} is longer than the 50 characters cTrader accepts"
            ));
        }
        Self::check_plain_order(init, false)?;
        let mut req = ProtoOaNewOrderReq {
            ctid_trader_account_id: account,
            symbol_id: sym.symbol_id,
            trade_side: match init.order_side {
                OrderSide::Buy => ProtoOaTradeSide::Buy,
                OrderSide::Sell => ProtoOaTradeSide::Sell,
            } as i32,
            volume: Self::volume_cents(init.quantity)?,
            client_order_id: Some(client_order_id),
            label: Some(ORDER_LABEL.into()),
            ..Default::default()
        };
        let order_type = match init.order_type {
            OrderType::Market => {
                req.order_type = ProtoOaOrderType::Market as i32;
                OrderType::Market
            }
            OrderType::Limit => {
                req.order_type = ProtoOaOrderType::Limit as i32;
                let p = init.price.ok_or("a limit order has no price")?;
                req.limit_price = Some(Self::price_f64(pp, p)?);
                OrderType::Limit
            }
            OrderType::StopMarket => {
                req.order_type = ProtoOaOrderType::Stop as i32;
                let p = init
                    .trigger_price
                    .ok_or("a stop order has no trigger price")?;
                req.stop_price = Some(Self::price_f64(pp, p)?);
                req.stop_trigger_method = match init.trigger_type {
                    None | Some(TriggerType::Default) => None,
                    Some(TriggerType::BidAsk) => Some(ProtoOaOrderTriggerMethod::Trade as i32),
                    Some(TriggerType::DoubleBidAsk) => {
                        Some(ProtoOaOrderTriggerMethod::DoubleTrade as i32)
                    }
                    Some(other) => {
                        return Err(format!(
                            "trigger type {other:?} has no cTrader stop trigger method"
                        ));
                    }
                };
                OrderType::StopMarket
            }
            OrderType::StopLimit => {
                return Err("a stop-limit order cannot be sent exactly: cTrader's STOP_LIMIT takes a stop price and slippageInPoints, not a limit price, so the order's limit price has no cTrader equivalent".into());
            }
            other => {
                return Err(format!(
                    "order type {other:?} is not supported by the cTrader order path"
                ));
            }
        };
        match init.time_in_force {
            // GTC is NautilusTrader's default for every order type; a market order executes at once, so it
            // sends no time in force and cTrader applies its own.
            TimeInForce::Gtc if order_type == OrderType::Market => {}
            TimeInForce::Gtc => req.time_in_force = Some(ProtoOaTimeInForce::GoodTillCancel as i32),
            TimeInForce::Gtd => {
                let at = init.expire_time.ok_or("a GTD order has no expire time")?;
                req.time_in_force = Some(ProtoOaTimeInForce::GoodTillDate as i32);
                req.expiration_timestamp = Some(ns_to_ms(at));
            }
            TimeInForce::Ioc => {
                req.time_in_force = Some(ProtoOaTimeInForce::ImmediateOrCancel as i32)
            }
            TimeInForce::Fok => req.time_in_force = Some(ProtoOaTimeInForce::FillOrKill as i32),
            other => {
                return Err(format!(
                    "time in force {other:?} is not supported by cTrader"
                ));
            }
        }
        Ok(req)
    }

    fn amend_order_req(
        &self,
        account: i64,
        cmd: &ModifyOrder,
    ) -> Result<ProtoOaAmendOrderReq, String> {
        let sym = self.symbol_for(cmd.instrument_id)?;
        let order_id = cmd
            .venue_order_id
            .ok_or("the order has no venue order id yet, so cTrader cannot be asked to amend it")?
            .to_string()
            .parse::<i64>()
            .map_err(|_| "the venue order id is not a cTrader order id".to_string())?;
        if cmd.quantity.is_none() && cmd.price.is_none() && cmd.trigger_price.is_none() {
            return Err("nothing to amend: no quantity, price or trigger price".into());
        }
        Ok(ProtoOaAmendOrderReq {
            ctid_trader_account_id: account,
            order_id,
            volume: cmd.quantity.map(Self::volume_cents).transpose()?,
            limit_price: cmd
                .price
                .map(|p| Self::price_f64(sym.price_precision, p))
                .transpose()?,
            stop_price: cmd
                .trigger_price
                .map(|p| Self::price_f64(sym.price_precision, p))
                .transpose()?,
            ..Default::default()
        })
    }
}

pub struct CtraderExecutionClient {
    config: CtraderExecutionClientConfig,
    trader_id: TraderId,
    cache: CacheView,
    sender: Option<EventSender<ExecutionEvent>>,
    mapper: Option<Arc<Mapper>>,
    factory: Option<OrderEventFactory>,
    counters: Arc<Counters>,
    task: Option<JoinHandle<()>>,
}

fn now() -> UnixNanos {
    get_atomic_clock_realtime().get_time_ns()
}

fn ns_to_ms(ns: UnixNanos) -> i64 {
    i64::try_from(ns.as_u64() / NS_PER_MS).unwrap_or(i64::MAX)
}

impl CtraderExecutionClient {
    /// The execution event sender is taken from the runner when one is installed and again at
    /// `start`; commands and `connect` fail until one exists.
    ///
    /// # Errors
    /// The configured OMS is `Unspecified`: NautilusTrader would then net the positions of a hedged
    /// account into one.
    pub fn new(
        config: CtraderExecutionClientConfig,
        trader_id: TraderId,
        cache: CacheView,
    ) -> anyhow::Result<Self> {
        if config.oms_type == OmsType::Unspecified {
            bail!("the cTrader execution client needs a resolved OMS type (see resolve_oms_type)");
        }
        Ok(Self {
            config,
            trader_id,
            cache,
            sender: try_get_exec_event_sender(),
            mapper: None,
            factory: None,
            counters: Arc::default(),
            task: None,
        })
    }

    #[must_use]
    pub fn stats(&self) -> ExecStats {
        ExecStats {
            events_dropped: self.counters.events_dropped.load(Ordering::Relaxed),
            reports_dropped: self.counters.reports_dropped.load(Ordering::Relaxed),
            events_lagged: self.counters.events_lagged.load(Ordering::Relaxed),
        }
    }

    fn mapper(&self) -> anyhow::Result<&Arc<Mapper>> {
        self.mapper
            .as_ref()
            .ok_or_else(|| anyhow!("the cTrader execution client is not connected"))
    }

    fn emit(&self, event: ExecutionEvent) -> anyhow::Result<()> {
        let sender = self
            .sender
            .as_ref()
            .ok_or_else(|| anyhow!("the execution event sender is not initialized"))?;
        sender
            .send(event)
            .map_err(|e| anyhow!("failed to emit an execution event: {e}"))
    }

    fn release(&mut self) {
        if let Some(task) = self.task.take() {
            self.config.catch_up.lost();
            task.abort();
        }
        self.mapper = None;
        self.factory = None;
    }

    fn events(&self) -> anyhow::Result<Events> {
        Ok(Events {
            trader_id: self.trader_id,
            account_id: self.config.account_id,
            sender: self
                .sender
                .clone()
                .ok_or_else(|| anyhow!("the execution event sender is not initialized"))?,
        })
    }

    /// Sends one request on the runtime and settles it: see the module documentation for who owns which event.
    fn spawn_request<M: prost::Message + Send + 'static>(
        &self,
        events: Events,
        mapper: Arc<Mapper>,
        kind: Kind,
        id: Ident,
        payload: ProtoOaPayloadType,
        msg: M,
    ) -> anyhow::Result<()> {
        let handle = tokio::runtime::Handle::try_current()
            .map_err(|e| anyhow!("no async runtime to send the request on: {e}"))?;
        let session = self.config.session.clone();
        handle.spawn(async move {
            let result = session.request(payload as u32, &msg).await;
            settle(result, kind, &events, &mapper, &id);
        });
        Ok(())
    }

    /// Sends a `ProtoOAClosePositionReq` under `client_msg_id`, the close order's client order id, which cTrader
    /// echoes as `order.clientOrderId` of the closing order's events; then settles it like `spawn_request`.
    fn spawn_close_request(
        &self,
        events: Events,
        mapper: Arc<Mapper>,
        id: Ident,
        msg: ProtoOaClosePositionReq,
        client_msg_id: String,
    ) -> anyhow::Result<()> {
        let handle = tokio::runtime::Handle::try_current()
            .map_err(|e| anyhow!("no async runtime to send the request on: {e}"))?;
        let session = self.config.session.clone();
        handle.spawn(async move {
            let result = session
                .request_with_id(
                    &client_msg_id,
                    ProtoOaPayloadType::ProtoOaClosePositionReq as u32,
                    &msg,
                )
                .await;
            settle(result, Kind::Submit, &events, &mapper, &id);
        });
        Ok(())
    }

    fn submit_one(
        &self,
        strategy_id: StrategyId,
        init: &OrderInitialized,
        position_id: Option<PositionId>,
    ) -> anyhow::Result<()> {
        let events = self.events()?;
        let id = Ident {
            strategy_id,
            instrument_id: init.instrument_id,
            client_order_id: init.client_order_id,
            venue_order_id: None,
            causation_id: None,
        };
        if !self.is_connected() {
            return events.denied(&id, NOT_CONNECTED);
        }
        let mapper = self.mapper()?;
        if tokio::runtime::Handle::try_current().is_err() {
            return events.denied(&id, "no async runtime to send the request on");
        }
        let mut init = init.clone();
        let tied_position = (|| -> Result<Option<(i64, bool)>, String> {
            let cache = self
                .cache
                .try_borrow()
                .map_err(|e| format!("the cache is busy: {e}"))?;
            let Some(order) = cache.order(&init.client_order_id) else {
                return Err("the order is not in the cache".into());
            };
            // Splitting a primary can reduce its quantity, and emulator release can change its type,
            // while OrderInitialized still carries the original values.
            init.quantity = order.quantity();
            init.order_type = order.order_type();
            if let Some(position_id) = position_id {
                if init.order_type != OrderType::Market {
                    return Err("an order tied to a given position must be a market order".into());
                }
                if self.config.oms_type != OmsType::Hedging {
                    return Err("orders tied to a position require a hedging OMS".into());
                }
                let venue_position_id = Mapper::ctrader_position_id(position_id)?;
                let Some(position) = cache.position(&position_id) else {
                    return Err("the position was not found in the cache".into());
                };
                if position.is_closed() {
                    return Err("the position is closed".into());
                }
                if position.account_id != self.config.account_id {
                    return Err("the position belongs to another account".into());
                }
                if position.instrument_id != init.instrument_id {
                    return Err("the position belongs to another instrument".into());
                }
                let opposite = match (position.side, init.order_side) {
                    (PositionSide::Long, OrderSide::Sell)
                    | (PositionSide::Short, OrderSide::Buy) => true,
                    (PositionSide::Long, OrderSide::Buy)
                    | (PositionSide::Short, OrderSide::Sell) => false,
                    _ => return Err("the position has no open side".into()),
                };
                if opposite && init.quantity > position.quantity {
                    return Err("the order exceeds the position's open quantity".into());
                }
                if !opposite && init.reduce_only {
                    return Err("a reduce-only order cannot add to the same side".into());
                }
                Ok(Some((venue_position_id, opposite)))
            } else {
                Ok(None)
            }
        })();
        // Validation must release the cache before a denial reaches the execution engine.
        let tied_position = match tied_position {
            Ok(position) => position,
            Err(reason) => return events.denied(&id, &reason),
        };
        if let (Some(position_id), Some((_, true))) = (position_id, tied_position) {
            return self.close_one(events, mapper, strategy_id, &init, id, position_id);
        }
        let mut req = match mapper.new_order_req(self.config.session.account(), &init) {
            Ok(r) => r,
            Err(reason) => return events.denied(&id, &reason),
        };
        req.position_id = tied_position.map(|(venue_position_id, _)| venue_position_id);
        mapper.track(init.client_order_id, strategy_id, init.instrument_id, None);
        if let Err(e) = events.submitted(&id) {
            mapper.untrack(&init.client_order_id);
            return Err(e);
        }
        self.spawn_request(
            events,
            mapper.clone(),
            Kind::Submit,
            id,
            ProtoOaPayloadType::ProtoOaNewOrderReq,
            req,
        )
    }

    /// An opposite-side market order tied to a validated open hedged position closes it
    /// (`ProtoOAClosePositionReq`), whether reduce-only or not, for at most its open quantity. Same-side additions
    /// are routed by `submit_one` through the new-order path; same-side reduce-only orders are denied there.
    /// The pending close is registered before the request is sent, because its events can
    /// arrive before the request's answer resolves. The request is sent with the close order's client order id as its
    /// `clientMsgId`, which cTrader echoes as `order.clientOrderId` of the closing order's events.
    fn close_one(
        &self,
        events: Events,
        mapper: &Arc<Mapper>,
        strategy_id: StrategyId,
        init: &OrderInitialized,
        id: Ident,
        position_id: PositionId,
    ) -> anyhow::Result<()> {
        let req = match mapper.close_position_req(self.config.session.account(), init, position_id)
        {
            Ok(r) => r,
            Err(reason) => return events.denied(&id, &reason),
        };
        if !mapper.track_close(
            init.client_order_id,
            strategy_id,
            init.instrument_id,
            req.position_id,
        ) {
            return events.denied(
                &id,
                &format!(
                    "a close of position {} is already in flight",
                    req.position_id
                ),
            );
        }
        if let Err(e) = events.submitted(&id) {
            mapper.untrack(&init.client_order_id);
            return Err(e);
        }
        self.spawn_close_request(
            events,
            mapper.clone(),
            id,
            req,
            init.client_order_id.to_string(),
        )
    }

    fn modify_one(&self, cmd: &ModifyOrder) -> anyhow::Result<()> {
        let events = self.events()?;
        let id = Ident {
            strategy_id: cmd.strategy_id,
            instrument_id: cmd.instrument_id,
            client_order_id: cmd.client_order_id,
            venue_order_id: cmd.venue_order_id,
            causation_id: Some(cmd.command_id),
        };
        let Ok(mapper) = self.mapper() else {
            return events.modify_rejected(&id, NOT_CONNECTED);
        };
        let req = match mapper.amend_order_req(self.config.session.account(), cmd) {
            Ok(r) => r,
            Err(reason) => return events.modify_rejected(&id, &reason),
        };
        mapper.track(
            cmd.client_order_id,
            cmd.strategy_id,
            cmd.instrument_id,
            cmd.venue_order_id,
        );
        self.spawn_request(
            events,
            mapper.clone(),
            Kind::Modify,
            id,
            ProtoOaPayloadType::ProtoOaAmendOrderReq,
            req,
        )
    }

    fn cancel_one(&self, id: Ident) -> anyhow::Result<()> {
        let events = self.events()?;
        let Ok(mapper) = self.mapper() else {
            return events.cancel_rejected(&id, NOT_CONNECTED);
        };
        let order_id = match id.venue_order_id.map(|v| v.to_string().parse::<i64>()) {
            Some(Ok(n)) => n,
            Some(Err(_)) => {
                return events.cancel_rejected(&id, "the venue order id is not a cTrader order id");
            }
            None => {
                return events.cancel_rejected(
                    &id,
                    "the order has no venue order id yet, so cTrader cannot be asked to cancel it",
                );
            }
        };
        mapper.track(
            id.client_order_id,
            id.strategy_id,
            id.instrument_id,
            id.venue_order_id,
        );
        let req = ProtoOaCancelOrderReq {
            ctid_trader_account_id: self.config.session.account(),
            order_id,
            ..Default::default()
        };
        self.spawn_request(
            events,
            mapper.clone(),
            Kind::Cancel,
            id,
            ProtoOaPayloadType::ProtoOaCancelOrderReq,
            req,
        )
    }

    fn cancel_ident(cmd: &CancelOrder) -> Ident {
        Ident {
            strategy_id: cmd.strategy_id,
            instrument_id: cmd.instrument_id,
            client_order_id: cmd.client_order_id,
            venue_order_id: cmd.venue_order_id,
            causation_id: Some(cmd.command_id),
        }
    }

    /// Pending orders and open positions as the venue reports them now.
    async fn snapshot(&self) -> anyhow::Result<ProtoOaReconcileRes> {
        let snapshot = self
            .config
            .session
            .reconcile()
            .await
            .map_err(|e| anyhow!("{e}"))?;
        self.mapper()?
            .record_owners(&snapshot.order, &snapshot.position);
        Ok(snapshot)
    }

    fn orders_from(
        &self,
        snapshot: &ProtoOaReconcileRes,
        ts_init: UnixNanos,
    ) -> Vec<OrderStatusReport> {
        let mapper = self.mapper.as_ref().expect("checked by the caller");
        snapshot
            .order
            .iter()
            .filter(|o| mapper.symbols.contains_key(&o.trade_data.symbol_id))
            .filter_map(|o| {
                mapper
                    .order_report(o, ts_init)
                    .map_err(|e| self.count_report_drop("order", o.order_id, &e))
                    .ok()
            })
            .collect()
    }

    fn positions_from(
        &self,
        snapshot: &ProtoOaReconcileRes,
        ts_init: UnixNanos,
    ) -> Vec<PositionStatusReport> {
        let mapper = self.mapper.as_ref().expect("checked by the caller");
        snapshot
            .position
            .iter()
            .filter(|p| mapper.symbols.contains_key(&p.trade_data.symbol_id))
            .filter_map(|p| {
                mapper
                    .position_report(p, ts_init)
                    .map_err(|e| self.count_report_drop("position", p.position_id, &e))
                    .ok()
                    .flatten()
            })
            .collect()
    }

    fn count_report_drop(&self, what: &str, id: i64, why: &str) {
        self.counters
            .reports_dropped
            .fetch_add(1, Ordering::Relaxed);
        log::error!("{what} {id} was left out of the reconciliation: {why}");
    }

    /// Fills from the venue's deal list in `[start, end]` (milliseconds on the wire; no start means
    /// one week back). The range goes out in windows of at most a week, each followed through
    /// `hasMore`, and a deal that two pages or windows both return is reported once.
    async fn fills_between(
        &self,
        start: Option<UnixNanos>,
        end: Option<UnixNanos>,
        ts_init: UnixNanos,
    ) -> anyhow::Result<Vec<FillReport>> {
        let mapper = self.mapper()?;
        let to = end.map_or_else(|| ns_to_ms(ts_init).saturating_add(60_000), ns_to_ms);
        let from = start.map_or(to - MAX_DEAL_WINDOW_MS, ns_to_ms).max(0);
        let deals = catch_up::deals_between(&self.config.session, from, to).await?;
        let mut fills = Vec::new();
        for d in &deals {
            if !mapper.symbols.contains_key(&d.symbol_id) {
                continue;
            }
            match mapper.fill_report(d, ts_init) {
                Ok(Some(r)) => fills.push(r),
                Ok(None) => {}
                Err(e) => self.count_report_drop("deal", d.deal_id, &e),
            }
        }
        Ok(fills)
    }
}

impl Drop for CtraderExecutionClient {
    fn drop(&mut self) {
        self.release();
    }
}

fn oms_of(trader: &ProtoOaTrader) -> anyhow::Result<OmsType> {
    match ProtoOaAccountType::try_from(
        trader
            .account_type
            .unwrap_or(ProtoOaAccountType::Hedged as i32),
    ) {
        Ok(ProtoOaAccountType::Hedged) => Ok(OmsType::Hedging),
        Ok(ProtoOaAccountType::Netted) => Ok(OmsType::Netting),
        Ok(ProtoOaAccountType::SpreadBetting) | Err(_) => bail!(
            "the cTrader account type {:?} is not supported",
            trader.account_type
        ),
    }
}

/// Asks the venue for the account's OMS: hedged is `Hedging`, netted is `Netting`, an account type
/// the venue omits is hedged (the protocol default) and spread betting is an error. Call it before
/// building the node and put the result in [`CtraderExecutionClientConfig::oms_type`].
///
/// # Errors
/// The session request fails, or the account type is not supported.
pub async fn resolve_oms_type(session: &Session) -> anyhow::Result<OmsType> {
    oms_of(&session.trader().await.map_err(|e| anyhow!("{e}"))?.trader)
}

/// What the engine announces about the account after connecting.
#[derive(Debug, Clone)]
pub struct ResolvedAccount {
    pub oms: OmsType,
    /// The deposit currency.
    pub currency: Currency,
    /// The trader's login as the trader record reports it, when it does.
    pub trader_login: Option<i64>,
}

/// Asks the venue for the account's OMS (see [`resolve_oms_type`]), deposit currency and login: the facts of an
/// account announcement, in one trader and one asset request.
///
/// # Errors
/// A session request fails, the account type is not supported or the deposit asset is not a known currency.
pub async fn resolve_account(session: &Session) -> anyhow::Result<ResolvedAccount> {
    let (trader, currency) = account_of(session).await?;
    Ok(ResolvedAccount {
        oms: oms_of(&trader)?,
        currency,
        trader_login: trader.trader_login,
    })
}

async fn account_of(session: &Session) -> anyhow::Result<(ProtoOaTrader, Currency)> {
    let trader = session.trader().await.map_err(|e| anyhow!("{e}"))?.trader;
    let assets: ProtoOaAssetListRes = call(
        session,
        ProtoOaPayloadType::ProtoOaAssetListReq,
        &ProtoOaAssetListReq {
            ctid_trader_account_id: session.account(),
            ..Default::default()
        },
        ProtoOaPayloadType::ProtoOaAssetListRes,
    )
    .await?;
    let asset = assets
        .asset
        .iter()
        .find(|a| a.asset_id == trader.deposit_asset_id)
        .ok_or_else(|| {
            anyhow!(
                "the venue lists no deposit asset {}",
                trader.deposit_asset_id
            )
        })?;
    let currency = Currency::from_str(&asset.name)
        .map_err(|e| anyhow!("deposit currency {:?}: {e}", asset.name))?;
    Ok((trader, currency))
}

#[async_trait(?Send)]
impl ExecutionClient for CtraderExecutionClient {
    fn requires_authoritative_fills(&self) -> bool {
        true
    }

    fn is_connected(&self) -> bool {
        self.mapper.is_some()
            && self.config.session.state() == tickbrew_ctrader::session::ConnState::Connected
    }

    fn client_id(&self) -> ClientId {
        self.config.client_id
    }

    fn account_id(&self) -> AccountId {
        self.config.account_id
    }

    fn venue(&self) -> Venue {
        self.config.venue
    }

    fn oms_type(&self) -> OmsType {
        self.config.oms_type
    }

    fn get_account(&self) -> Option<AccountAny> {
        self.cache
            .try_borrow()
            .ok()?
            .account_owned(&self.config.account_id)
    }

    fn generate_account_state(
        &self,
        balances: Vec<AccountBalance>,
        margins: Vec<MarginBalance>,
        reported: bool,
        ts_event: UnixNanos,
        info: Option<Params>,
    ) -> anyhow::Result<()> {
        let factory = self
            .factory
            .as_ref()
            .ok_or_else(|| anyhow!("the cTrader execution client is not connected"))?;
        self.emit(ExecutionEvent::Account(factory.generate_account_state(
            balances,
            margins,
            reported,
            ts_event,
            now(),
            info,
        )))
    }

    fn start(&mut self) -> anyhow::Result<()> {
        if let Some(sender) = try_get_exec_event_sender() {
            self.sender = Some(sender);
        }
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        self.release();
        Ok(())
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        self.release();
        Ok(())
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        if self.mapper.is_some() {
            return Ok(());
        }
        let sender = self
            .sender
            .clone()
            .ok_or_else(|| anyhow!("the execution event sender is not initialized"))?;
        let instruments: &[LoadedInstrument] = self.config.instruments.get().await?;
        let symbols: HashMap<i64, Sym> = instruments
            .iter()
            .map(|l| {
                (
                    l.symbol_id,
                    Sym {
                        symbol_id: l.symbol_id,
                        instrument_id: l.instrument.id(),
                        quote_currency: l.instrument.quote_currency(),
                        price_precision: l.instrument.price_precision(),
                        size_precision: l.instrument.size_precision(),
                    },
                )
            })
            .collect();
        // Listen before the first request, so no event between the snapshot and the pump is lost.
        let events = self.config.session.subscribe_events();
        let (trader, currency) = account_of(&self.config.session).await?;
        let oms = oms_of(&trader)?;
        if oms != self.config.oms_type {
            bail!(
                "the cTrader account type changed since the node was built: configured {:?}, the venue now reports {oms:?}",
                self.config.oms_type
            );
        }
        let money_digits = trader
            .money_digits
            .ok_or_else(|| anyhow!("the venue reports no moneyDigits for the account"))?;
        let mapper = Arc::new(Mapper {
            trader_id: self.trader_id,
            tracked: Mutex::default(),
            owners: self.config.owners.clone(),
            account_id: self.config.account_id,
            hedged: oms == OmsType::Hedging,
            currency,
            money_digits,
            symbols,
        });
        let total = mapper
            .money(trader.balance, None)
            .map_err(|e| anyhow!("account balance: {e}"))?;
        let zero = mapper.money(0, None).map_err(|e| anyhow!("{e}"))?;
        // The venue reports the balance only: nothing is locked as far as this client knows.
        let balance = AccountBalance::new(total, zero, total);
        self.factory = Some(OrderEventFactory::new(
            self.trader_id,
            self.config.account_id,
            AccountType::Margin,
            Some(currency),
        ));
        self.mapper = Some(mapper.clone());
        // The first account state goes out before the pump can emit a report that refers to the account.
        if let Err(e) = self.generate_account_state(vec![balance], Vec::new(), true, now(), None) {
            self.release();
            return Err(e);
        }
        let restart = self.config.catch_up.start_pump();
        self.task = Some(tokio::spawn(catch_up::pump(
            events,
            mapper,
            sender,
            self.counters.clone(),
            self.config.session.clone(),
            self.config.catch_up.clone(),
            restart,
        )));
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        if let Some(task) = self.task.take() {
            self.config.catch_up.lost();
            task.abort();
            let _ = task.await;
        }
        self.release();
        Ok(())
    }

    fn submit_order(&self, cmd: SubmitOrder) -> anyhow::Result<()> {
        self.submit_one(cmd.strategy_id, &cmd.order_init, cmd.position_id)
    }

    fn submit_order_list(&self, cmd: SubmitOrderList) -> anyhow::Result<()> {
        let mut first_error = None;
        for init in &cmd.order_inits {
            if let Err(e) = self.submit_one(cmd.strategy_id, init, cmd.position_id) {
                first_error.get_or_insert(e);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    fn modify_order(&self, cmd: ModifyOrder) -> anyhow::Result<()> {
        self.modify_one(&cmd)
    }

    fn cancel_order(&self, cmd: CancelOrder) -> anyhow::Result<()> {
        self.cancel_one(Self::cancel_ident(&cmd))
    }

    fn cancel_all_orders(&self, cmd: CancelAllOrders) -> anyhow::Result<()> {
        // The command names no order: the open ones of the strategy and instrument are in the cache.
        let open: Vec<(ClientOrderId, Option<VenueOrderId>)> = {
            let cache = self
                .cache
                .try_borrow()
                .map_err(|e| anyhow!("the cache is busy: {e}"))?;
            cache
                .orders_open_refs(
                    Some(&self.config.venue),
                    Some(&cmd.instrument_id),
                    Some(&cmd.strategy_id),
                    Some(&self.config.account_id),
                    cmd.order_side,
                )
                .iter()
                .map(|o| (o.client_order_id(), o.venue_order_id()))
                .collect()
        };
        let mut first_error = None;
        for (client_order_id, venue_order_id) in open {
            let id = Ident {
                strategy_id: cmd.strategy_id,
                instrument_id: cmd.instrument_id,
                client_order_id,
                venue_order_id,
                causation_id: Some(cmd.command_id),
            };
            if let Err(e) = self.cancel_one(id) {
                first_error.get_or_insert(e);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    fn batch_cancel_orders(&self, cmd: BatchCancelOrders) -> anyhow::Result<()> {
        let mut first_error = None;
        for cancel in &cmd.cancels {
            if let Err(e) = self.cancel_one(Self::cancel_ident(cancel)) {
                first_error.get_or_insert(e);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    async fn generate_order_status_report(
        &self,
        cmd: &GenerateOrderStatusReport,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        self.mapper()?;
        if cmd.venue_order_id.is_none() && cmd.client_order_id.is_none() {
            return Ok(None);
        }
        let mut reports = self.orders_from(&self.snapshot().await?, now());
        if let Some(id) = cmd
            .venue_order_id
            .and_then(|id| id.as_str().parse::<i64>().ok())
            && !reports
                .iter()
                .any(|r| r.venue_order_id == cmd.venue_order_id.expect("present"))
        {
            match self.config.session.order_details(id).await {
                Ok(details) => {
                    let mapper = self.mapper()?;
                    if mapper
                        .symbols
                        .contains_key(&details.order.trade_data.symbol_id)
                    {
                        mapper.record_owners(std::iter::once(&details.order), &[]);
                        reports.push(
                            mapper
                                .order_report(&details.order, now())
                                .map_err(|e| anyhow!("{e}"))?,
                        );
                    }
                }
                Err(SessionError::Remote { code, .. }) if code == "ORDER_NOT_FOUND" => {}
                Err(e) => return Err(anyhow!("{e}")),
            }
        }
        Ok(reports.into_iter().find(|r| {
            cmd.instrument_id.is_none_or(|i| i == r.instrument_id)
                && cmd.venue_order_id.is_none_or(|v| v == r.venue_order_id)
                && cmd
                    .client_order_id
                    .is_none_or(|c| r.client_order_id == Some(c))
        }))
    }

    async fn generate_order_status_reports(
        &self,
        cmd: &GenerateOrderStatusReports,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        self.mapper()?;
        let mut reports = self.orders_from(&self.snapshot().await?, now());
        reports.retain(|r| cmd.instrument_id.is_none_or(|i| i == r.instrument_id));
        Ok(reports)
    }

    async fn generate_fill_reports(
        &self,
        cmd: GenerateFillReports,
    ) -> anyhow::Result<Vec<FillReport>> {
        self.mapper()?;
        if cmd.start.is_none()
            && cmd.end.is_none()
            && let Some(id) = cmd
                .venue_order_id
                .and_then(|id| id.as_str().parse::<i64>().ok())
        {
            let details = match self.config.session.order_details(id).await {
                Ok(details) => details,
                Err(SessionError::Remote { code, .. }) if code == "ORDER_NOT_FOUND" => {
                    return Ok(Vec::new());
                }
                Err(e) => return Err(anyhow!("{e}")),
            };
            return details
                .deal
                .iter()
                .filter(|d| {
                    self.mapper()
                        .is_ok_and(|m| m.symbols.contains_key(&d.symbol_id))
                })
                .map(|d| {
                    self.mapper()?
                        .fill_report(d, now())
                        .map_err(|e| anyhow!("{e}"))
                })
                .collect::<anyhow::Result<Vec<_>>>()
                .map(|v| {
                    v.into_iter()
                        .flatten()
                        .filter(|f| cmd.instrument_id.is_none_or(|i| i == f.instrument_id))
                        .collect()
                });
        }
        let mut fills = self.fills_between(cmd.start, cmd.end, now()).await?;
        fills.retain(|f| {
            cmd.instrument_id.is_none_or(|i| i == f.instrument_id)
                && cmd.venue_order_id.is_none_or(|v| v == f.venue_order_id)
        });
        Ok(fills)
    }

    async fn generate_position_status_reports(
        &self,
        cmd: &GeneratePositionStatusReports,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        self.mapper()?;
        let mut reports = self.positions_from(&self.snapshot().await?, now());
        reports.retain(|r| cmd.instrument_id.is_none_or(|i| i == r.instrument_id));
        Ok(reports)
    }

    /// Read fills before the snapshot so newly opened positions have their venue labels recorded.
    async fn generate_mass_status(
        &self,
        lookback_mins: Option<u64>,
    ) -> anyhow::Result<Option<ExecutionMassStatus>> {
        self.mapper()?;
        let ts_init = now();
        let start = lookback_mins
            .map(DurationNanos::try_from_mins)
            .transpose()?
            .map(|d| ts_init.saturating_sub(d));
        let to = ns_to_ms(ts_init).saturating_add(60_000);
        let from = start.map_or(to - MAX_DEAL_WINDOW_MS, ns_to_ms).max(0);
        let mut deals = catch_up::deals_between(&self.config.session, from, to).await?;
        let snapshot = self.snapshot().await?;
        let mapper = self.mapper()?;
        let mut left_out = false;
        for o in &snapshot.order {
            if mapper.symbols.contains_key(&o.trade_data.symbol_id)
                && catch_up::missing_deals(o, &deals)
            {
                let details = match self.config.session.order_details(o.order_id).await {
                    Ok(details) => details,
                    Err(SessionError::Remote { code, .. }) if code == "ORDER_NOT_FOUND" => {
                        log::warn!(
                            "startup: venue has no answer for order {}; keeping snapshot",
                            o.order_id
                        );
                        continue;
                    }
                    Err(e) => return Err(anyhow!("{e}")),
                };
                let mut candidates: Vec<_> = deals
                    .iter()
                    .filter(|d| d.order_id == o.order_id)
                    .cloned()
                    .collect();
                candidates.extend(details.deal);
                candidates.sort_by_key(|d| {
                    (
                        d.execution_timestamp,
                        d.close_position_detail.is_some(),
                        d.deal_id,
                    )
                });
                let mut ids = std::collections::HashSet::new();
                let mut volume: i64 = 0;
                deals.retain(|d| d.order_id != o.order_id);
                for d in candidates {
                    if !catch_up::executed(&d) || !ids.insert(d.deal_id) {
                        continue;
                    }
                    volume = volume.saturating_add(d.filled_volume);
                    if volume > catch_up::expected_volume(o) {
                        continue;
                    }
                    if d.execution_timestamp < from
                        && (!mapper.hedged
                            || !snapshot.position.iter().any(|p| {
                                p.position_id == d.position_id
                                    && p.position_status
                                        == ProtoOaPositionStatus::PositionStatusOpen as i32
                            }))
                    {
                        left_out = true;
                        log::warn!(
                            "startup: leaving out pre-window deal {} whose closing history is unavailable",
                            d.deal_id
                        );
                        continue;
                    }
                    deals.push(d);
                }
            }
        }
        deals.sort_by_key(|d| {
            (
                d.execution_timestamp,
                d.close_position_detail.is_some(),
                d.deal_id,
            )
        });
        let settled = unexplained_deals(&deals, mapper, &snapshot);
        let mut seen = std::collections::HashSet::new();
        let mut fills = Vec::new();
        for d in &deals {
            if !mapper.symbols.contains_key(&d.symbol_id) || !seen.insert(d.deal_id) {
                continue;
            }
            if settled.contains(&d.deal_id) {
                log::warn!(
                    "startup: leaving out deal {} of a position opened before the window",
                    d.deal_id
                );
                // Its open order now shows less than the venue executed.
                left_out |= snapshot.order.iter().any(|o| o.order_id == d.order_id);
                continue;
            }
            match mapper.fill_report(d, ts_init) {
                Ok(Some(fill)) => fills.push(fill),
                Ok(None) => {}
                Err(e) => self.count_report_drop("deal", d.deal_id, &e),
            }
        }
        let complete_ms = deals
            .iter()
            .filter(|d| mapper.symbols.contains_key(&d.symbol_id) && catch_up::executed(d))
            .map(|d| d.execution_timestamp)
            .chain(
                snapshot
                    .order
                    .iter()
                    .filter(|o| mapper.symbols.contains_key(&o.trade_data.symbol_id))
                    .flat_map(|o| {
                        [o.utc_last_update_timestamp, o.trade_data.open_timestamp]
                            .into_iter()
                            .flatten()
                    }),
            )
            .chain(
                snapshot
                    .position
                    .iter()
                    .filter(|p| mapper.symbols.contains_key(&p.trade_data.symbol_id))
                    .flat_map(|p| {
                        [p.utc_last_update_timestamp, p.trade_data.open_timestamp]
                            .into_iter()
                            .flatten()
                    }),
            )
            .max()
            .unwrap_or(from.saturating_add(60_000))
            .max(from.saturating_add(60_000));
        let mut status = ExecutionMassStatus::new(
            self.config.client_id,
            self.config.account_id,
            self.config.venue,
            ts_init,
            None,
        );
        status.add_order_reports(self.orders_from(&snapshot, ts_init));
        // A deal left out as unexplained is settled: nothing hands it over later.
        let deal_ids = fills
            .iter()
            .filter_map(|f| f.trade_id.as_str().parse::<i64>().ok())
            .chain(settled)
            .collect();
        status.add_fill_reports(fills);
        status.add_position_reports(self.positions_from(&snapshot, ts_init));
        self.config
            .catch_up
            .startup_complete(snapshot, from, complete_ms, deal_ids, left_out);
        Ok(Some(status))
    }
}

/// The executed deals that do not explain their position, because it was opened before the window.
/// Handed over they would open a position that does not exist, so the snapshot alone decides.
fn unexplained_deals(
    deals: &[ProtoOaDeal],
    mapper: &Mapper,
    snapshot: &ProtoOaReconcileRes,
) -> std::collections::HashSet<i64> {
    // Per position on a hedging account, per instrument on a natively netted one.
    let group = |d: &ProtoOaDeal| {
        if mapper.hedged {
            d.position_id
        } else {
            d.symbol_id
        }
    };
    let mut seen = std::collections::HashSet::new();
    let executed: Vec<_> = deals
        .iter()
        // A deal whose side is unknown explains nothing; it is left to `fill_report` to report.
        .filter(|d| {
            mapper.symbols.contains_key(&d.symbol_id)
                && catch_up::executed(d)
                && side_of(d.trade_side).is_ok()
                && seen.insert(d.deal_id)
        })
        .collect();
    // `deals` is in hand-over order: oldest first, opening before closing.
    let mut volumes = std::collections::HashMap::<i64, i64>::new();
    let mut unexplained = std::collections::HashSet::new();
    for d in &executed {
        let adds = if mapper.hedged {
            d.close_position_detail.is_none()
        } else {
            d.trade_side == ProtoOaTradeSide::Buy as i32
        };
        let volume = volumes.entry(group(d)).or_default();
        *volume = volume.saturating_add(if adds {
            d.filled_volume
        } else {
            -d.filled_volume
        });
        if mapper.hedged && *volume < 0 {
            unexplained.insert(group(d));
        }
    }
    if !mapper.hedged {
        unexplained.extend(
            volumes
                .into_iter()
                .filter(|&(symbol_id, net)| {
                    net != 0
                        && !snapshot.position.iter().any(|p| {
                            p.trade_data.symbol_id == symbol_id
                                && p.position_status
                                    == ProtoOaPositionStatus::PositionStatusOpen as i32
                        })
                })
                .map(|(symbol_id, _)| symbol_id),
        );
    }
    executed
        .into_iter()
        .filter(|d| unexplained.contains(&group(d)))
        .map(|d| d.deal_id)
        .collect()
}

#[derive(Debug, Default)]
pub struct CtraderExecutionClientFactory;

impl ExecutionClientFactory for CtraderExecutionClientFactory {
    fn create(
        &self,
        trader_id: TraderId,
        _name: &str,
        config: &dyn ClientConfig,
        cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn ExecutionClient>> {
        let config = config
            .as_any()
            .downcast_ref::<CtraderExecutionClientConfig>()
            .ok_or_else(|| {
                anyhow!("CtraderExecutionClientFactory needs a CtraderExecutionClientConfig")
            })?
            .clone();
        Ok(Box::new(CtraderExecutionClient::new(
            config, trader_id, cache,
        )?))
    }

    fn name(&self) -> &str {
        "CTRADER"
    }

    fn config_type(&self) -> &str {
        "CtraderExecutionClientConfig"
    }
}
