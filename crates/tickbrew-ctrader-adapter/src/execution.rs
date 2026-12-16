//! The cTrader NautilusTrader execution client: read-only reconciliation, trading refused.
//!
//! Account state, orders, positions and fills come from the shared session's read-only requests.
//! Nothing here can write a trading request: the session's allow-list refuses those payload types
//! and this client never asks for them; `submit_order`, `modify_order` and `cancel_order` (and
//! their batch forms) answer locally with NautilusTrader's rejection events (S2, S5).

use std::any::Any;
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::str::FromStr;
use std::sync::Arc;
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
    OrderCancelRejected, OrderEventAny, OrderModifyRejected, OrderRejected,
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
use rust_decimal::Decimal;
use tickbrew_ctrader::convert::{money_from_scaled, ms_to_ns, price_from_f64, volume_from_cents};
use tickbrew_ctrader::pb::*;
use tickbrew_ctrader::session::{Session, SessionEvent};
use tokio::sync::broadcast;
use tokio::task::JoinHandle;

use crate::instruments::{LoadedInstrument, SharedInstruments, call};

/// The reason every refused trading command carries.
pub const TRADING_DISABLED: &str = "trading is disabled for cTrader accounts in this slice";

/// The venue serves deal history in windows of at most one week.
const MAX_DEAL_WINDOW_MS: i64 = 7 * 24 * 60 * 60 * 1000;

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
    instrument_id: InstrumentId,
    price_precision: u8,
    size_precision: u8,
}

/// Turns venue entities into NautilusTrader reports. Built at connect time from the trader and
/// the shared instruments; every conversion that cannot be exact is an error, never a guess.
struct Mapper {
    account_id: AccountId,
    hedged: bool,
    currency: Currency,
    money_digits: u32,
    symbols: HashMap<i64, Sym>,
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
        let order_type = match ProtoOaOrderType::try_from(o.order_type) {
            Ok(ProtoOaOrderType::Market | ProtoOaOrderType::MarketRange) => OrderType::Market,
            Ok(ProtoOaOrderType::Limit) => OrderType::Limit,
            Ok(ProtoOaOrderType::Stop) => OrderType::StopMarket,
            Ok(ProtoOaOrderType::StopLimit) => OrderType::StopLimit,
            Ok(ProtoOaOrderType::StopLossTakeProfit) => {
                return Err(
                    "stop loss / take profit orders have no NautilusTrader order report".into(),
                );
            }
            Err(_) => return Err(format!("unknown order type {}", o.order_type)),
        };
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
        if let Some(id) = o.position_id {
            if let Some(id) = self.venue_position_id(id)? {
                r = r.with_venue_position_id(id);
            }
        }
        if let Some(ms) = o.expiration_timestamp {
            r = r.with_expire_time(ms_to_unix(ms)?);
        }
        Ok(r)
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

async fn pump(
    mut events: broadcast::Receiver<SessionEvent>,
    mapper: Arc<Mapper>,
    sender: EventSender<ExecutionEvent>,
    counters: Arc<Counters>,
) {
    let clock = get_atomic_clock_realtime();
    loop {
        match events.recv().await {
            Ok(SessionEvent::Execution(ev)) => {
                let (reports, dropped) = mapper.event_reports(&ev, clock.get_time_ns());
                counters
                    .events_dropped
                    .fetch_add(dropped, Ordering::Relaxed);
                for r in reports {
                    if sender.send(ExecutionEvent::Report(r)).is_err() {
                        log::error!("execution event receiver closed; stopping the execution pump");
                        return;
                    }
                }
            }
            Ok(_) => {}
            Err(broadcast::error::RecvError::Lagged(n)) => {
                counters.events_lagged.fetch_add(n, Ordering::Relaxed);
                log::error!(
                    "the execution client fell behind the session and lost {n} events; reports may be missing"
                );
            }
            Err(broadcast::error::RecvError::Closed) => return,
        }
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
            task.abort();
        }
        self.mapper = None;
        self.factory = None;
    }

    fn rejected(
        &self,
        strategy_id: StrategyId,
        instrument_id: InstrumentId,
        client_order_id: ClientOrderId,
    ) -> anyhow::Result<()> {
        let ts = now();
        let event = OrderRejected::new(
            self.trader_id,
            strategy_id,
            instrument_id,
            client_order_id,
            self.config.account_id,
            TRADING_DISABLED.into(),
            UUID4::new(),
            ts,
            ts,
            false,
            false,
        );
        self.emit(ExecutionEvent::Order(OrderEventAny::Rejected(event)))
    }

    fn modify_rejected(&self, cmd: &ModifyOrder) -> anyhow::Result<()> {
        let ts = now();
        let mut event = OrderModifyRejected::new(
            self.trader_id,
            cmd.strategy_id,
            cmd.instrument_id,
            cmd.client_order_id,
            TRADING_DISABLED.into(),
            UUID4::new(),
            ts,
            ts,
            false,
            cmd.venue_order_id,
            Some(self.config.account_id),
        );
        event.causation_id = Some(cmd.command_id);
        self.emit(ExecutionEvent::Order(OrderEventAny::ModifyRejected(event)))
    }

    fn cancel_rejected(&self, cmd: &CancelOrder) -> anyhow::Result<()> {
        self.cancel_rejected_for(
            cmd.strategy_id,
            cmd.instrument_id,
            cmd.client_order_id,
            cmd.venue_order_id,
            Some(cmd.command_id),
        )
    }

    fn cancel_rejected_for(
        &self,
        strategy_id: StrategyId,
        instrument_id: InstrumentId,
        client_order_id: ClientOrderId,
        venue_order_id: Option<VenueOrderId>,
        causation_id: Option<UUID4>,
    ) -> anyhow::Result<()> {
        let ts = now();
        let mut event = OrderCancelRejected::new(
            self.trader_id,
            strategy_id,
            instrument_id,
            client_order_id,
            TRADING_DISABLED.into(),
            UUID4::new(),
            ts,
            ts,
            false,
            venue_order_id,
            Some(self.config.account_id),
        );
        event.causation_id = causation_id;
        self.emit(ExecutionEvent::Order(OrderEventAny::CancelRejected(event)))
    }

    /// Pending orders and open positions as the venue reports them now.
    async fn snapshot(&self) -> anyhow::Result<ProtoOaReconcileRes> {
        self.config
            .session
            .reconcile()
            .await
            .map_err(|e| anyhow!("{e}"))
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
        let to = end.map_or_else(|| ns_to_ms(ts_init), ns_to_ms);
        let from = start.map_or(to - MAX_DEAL_WINDOW_MS, ns_to_ms).max(0);
        let mut seen = std::collections::HashSet::new();
        let mut fills = Vec::new();
        let mut window_start = from;
        while window_start < to {
            let window_end = to.min(window_start.saturating_add(MAX_DEAL_WINDOW_MS));
            let mut cursor = window_start;
            loop {
                let page = self
                    .config
                    .session
                    .deal_list(cursor, window_end, None)
                    .await
                    .map_err(|e| anyhow!("{e}"))?;
                for d in &page.deal {
                    if !seen.insert(d.deal_id) {
                        continue;
                    }
                    match mapper.fill_report(d, ts_init) {
                        Ok(Some(r)) => fills.push(r),
                        Ok(None) => {}
                        Err(e) => self.count_report_drop("deal", d.deal_id, &e),
                    }
                }
                if !page.has_more {
                    break;
                }
                // The next page starts at the last deal's time; the deal itself comes back and is skipped.
                match page.deal.iter().map(|d| d.execution_timestamp).max() {
                    Some(last) if last > cursor => cursor = last,
                    _ => {
                        self.counters
                            .reports_dropped
                            .fetch_add(1, Ordering::Relaxed);
                        log::error!(
                            "the venue reports more deals after {cursor} ms but gave none to continue from; deals up to {window_end} ms may be missing"
                        );
                        break;
                    }
                }
            }
            window_start = window_end;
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
                        instrument_id: l.instrument.id(),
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
        self.task = Some(tokio::spawn(pump(
            events,
            mapper,
            sender,
            self.counters.clone(),
        )));
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.release();
        Ok(())
    }

    fn submit_order(&self, cmd: SubmitOrder) -> anyhow::Result<()> {
        self.rejected(cmd.strategy_id, cmd.instrument_id, cmd.client_order_id)
    }

    fn submit_order_list(&self, cmd: SubmitOrderList) -> anyhow::Result<()> {
        let mut first_error = None;
        for init in &cmd.order_inits {
            if let Err(e) = self.rejected(cmd.strategy_id, init.instrument_id, init.client_order_id)
            {
                first_error.get_or_insert(e);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    fn modify_order(&self, cmd: ModifyOrder) -> anyhow::Result<()> {
        self.modify_rejected(&cmd)
    }

    fn cancel_order(&self, cmd: CancelOrder) -> anyhow::Result<()> {
        self.cancel_rejected(&cmd)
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
            if let Err(e) = self.cancel_rejected_for(
                cmd.strategy_id,
                cmd.instrument_id,
                client_order_id,
                venue_order_id,
                Some(cmd.command_id),
            ) {
                first_error.get_or_insert(e);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    fn batch_cancel_orders(&self, cmd: BatchCancelOrders) -> anyhow::Result<()> {
        let mut first_error = None;
        for cancel in &cmd.cancels {
            if let Err(e) = self.cancel_rejected(cancel) {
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
        let reports = self.orders_from(&self.snapshot().await?, now());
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

    /// One snapshot of orders and positions and one deal list, so the three agree.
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
        let snapshot = self.snapshot().await?;
        let fills = self.fills_between(start, None, ts_init).await?;
        let mut status = ExecutionMassStatus::new(
            self.config.client_id,
            self.config.account_id,
            self.config.venue,
            ts_init,
            None,
        );
        status.add_order_reports(self.orders_from(&snapshot, ts_init));
        status.add_fill_reports(fills);
        status.add_position_reports(self.positions_from(&snapshot, ts_init));
        Ok(Some(status))
    }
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
