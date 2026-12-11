//! The NautilusTrader side: a `LiveNode` in `Environment::Sandbox` running on its own thread.
//!
//! `LiveNode` is `!Send` and the message bus is thread-local, so everything that touches NautilusTrader
//! (building the node, feeding quotes, submitting orders, subscribing to order events) lives on one thread
//! driven by a current-thread runtime and a `LocalSet`. The rest of the engine talks to it through channels.

use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    rc::Rc,
    str::FromStr,
    sync::{Arc, Mutex},
    time::Duration,
};

use ahash::AHashMap;
use nautilus_common::{
    enums::Environment,
    live::runner::get_data_event_sender,
    messages::{
        DataEvent,
        execution::{SubmitOrder, TradingCommand},
    },
    msgbus::{self, MessagingSwitchboard, TypedHandler},
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_execution::models::fee::{FeeModelAny, MakerTakerFeeModel};
use nautilus_live::node::{LiveNode, NodeRunMode, NodeState};
use nautilus_model::{
    data::{Data, QuoteTick},
    enums::{
        AccountType, AssetClass, BookType, OmsType, OrderSide, OrderStatus, TimeInForce,
        TriggerType,
    },
    events::OrderEventAny,
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, StrategyId, Symbol, TraderId, Venue,
    },
    instruments::{Cfd, InstrumentAny},
    orders::{LimitOrder, MarketOrder, Order, OrderAny, StopLimitOrder, StopMarketOrder},
    types::{Currency, Money, Price, Quantity},
};
use nautilus_sandbox::{SandboxExecutionClientConfig, SandboxExecutionClientFactory};
use rust_decimal::Decimal;
use tickbrew_proto::{
    EngineMessage, ErrorCode, OrderEventKind, OrderStatus as WireStatus, OrderType, Side,
    config::{AccountConfig, EngineConfig, InstrumentConfig, Oms},
};
use tokio::{
    sync::{mpsc, oneshot},
    task::LocalSet,
};

use crate::synth::QuoteSource;

/// NautilusTrader version this engine is pinned to.
pub const NAUTILUS_VERSION: &str = "0.69.0";

const STRATEGY_ID: &str = "TICKBREW-001";

/// A TickBrew account: its own sandbox venue and NautilusTrader account. NautilusTrader 0.69 allows one
/// simulated execution client per venue, so account number `n` (from 1, in configuration order) trades on
/// venue `SIM<n>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountDef {
    pub name: String,
    pub venue: String,
    pub oms: Oms,
}

/// The accounts of `config` with their venues.
pub fn account_defs(config: &EngineConfig) -> Vec<AccountDef> {
    config
        .accounts
        .iter()
        .enumerate()
        .map(|(i, a)| AccountDef {
            name: a.id.clone(),
            venue: format!("SIM{}", i + 1),
            oms: a.oms,
        })
        .collect()
}

/// Runs every NautilusTrader constructor the node will use, in checked form, over the configuration, so a
/// value NautilusTrader cannot represent is a startup error (exit 2) and never a panic on the node thread.
pub fn check_nautilus(config: &EngineConfig) -> Result<(), String> {
    for (i, a) in config.accounts.iter().enumerate() {
        let def = AccountDef {
            name: a.id.clone(),
            venue: format!("SIM{}", i + 1),
            oms: a.oms,
        };
        sandbox_config(&def, a).map_err(|e| format!("account {}: {e:#}", a.id))?;
    }
    for i in &config.instruments {
        Price::from_str(&i.start_price)
            .map_err(|e| format!("instrument {} start_price: {e}", i.symbol))?;
        Quantity::from_str(&i.top_size)
            .map_err(|e| format!("instrument {} top_size: {e}", i.symbol))?;
        build_instrument(i, "SIM1").map_err(|e| format!("instrument {}: {e:#}", i.symbol))?;
    }
    Ok(())
}

/// Checks what NautilusTrader must know before the node is built: every currency code is a known currency.
pub fn check_currencies(config: &EngineConfig) -> Result<(), String> {
    let known = |code: &str, what: String| {
        Currency::from_str(code)
            .map(|_| ())
            .map_err(|_| format!("{what} {code:?} is not a known currency"))
    };
    for a in &config.accounts {
        known(&a.currency, format!("account {} currency", a.id))?;
    }
    for i in &config.instruments {
        known(
            &i.quote_currency,
            format!("instrument {} quote_currency", i.symbol),
        )?;
    }
    Ok(())
}

/// A validated order submission handed to the node thread.
#[derive(Debug, Clone)]
pub struct SubmitSpec {
    pub command_id: String,
    pub client_order_id: String,
    pub account: AccountDef,
    pub symbol: String,
    pub side: Side,
    pub order_type: OrderType,
    pub quantity: Quantity,
    /// Present exactly for `limit` and `stop_limit`.
    pub price: Option<Price>,
    /// Present exactly for `stop` and `stop_limit`.
    pub trigger_price: Option<Price>,
    /// Idempotency table; the node thread releases the reservation if the order cannot be handed over.
    pub commands: Commands,
}

/// Idempotency table shared with the server: lower-case `command_id` -> `client_order_id`. An entry is a
/// reservation from the moment the server accepts the command until the node thread either hands the order
/// to NautilusTrader (the entry stays for the process lifetime) or fails (the entry is removed).
pub type Commands = Arc<Mutex<HashMap<String, String>>>;

/// Key under which a `command_id` is stored (UUIDs compare case-insensitively).
pub fn command_key(command_id: &str) -> String {
    command_id.to_ascii_lowercase()
}

/// Commands accepted by the node thread.
#[derive(Debug)]
pub enum NodeCommand {
    Submit(SubmitSpec),
}

/// Parses a decimal into a NautilusTrader price. Callers normalize it to the instrument's precision first.
pub fn parse_price(s: &str) -> Result<Price, String> {
    Price::from_str(s)
}

/// Parses a wire decimal into a NautilusTrader quantity.
pub fn parse_quantity(s: &str) -> Result<Quantity, String> {
    Quantity::from_str(s)
}

/// Configuration of the node thread.
pub struct NodeConfig {
    pub config: EngineConfig,
    /// One series per instrument, in the order of `config.instruments`.
    pub sources: Vec<QuoteSource>,
    pub interval: Duration,
}

struct OrderMeta {
    command_id: String,
    account: String,
    symbol: String,
    /// Only a `stop_limit` order has a `triggered` event of its own (see [`triggered_from_history`]).
    stop_limit: bool,
    /// `triggered` was already sent for this order.
    triggered_sent: Cell<bool>,
    /// The order reached a terminal event: nothing more will be sent for it.
    closed: Cell<bool>,
    /// How many events of the order's history were already handled (the highest handled position plus one).
    handled: Cell<usize>,
}

fn instrument_id(symbol: &str, venue: &str) -> InstrumentId {
    // Symbols were checked before the node was built (`check_nautilus`, which goes through `build_instrument`).
    InstrumentId::new(Symbol::new(symbol), Venue::new(venue))
}

fn currency(code: &str) -> anyhow::Result<Currency> {
    Currency::from_str(code).map_err(|e| anyhow::anyhow!("currency {code:?}: {e}"))
}

fn build_instrument(def: &InstrumentConfig, venue: &str) -> anyhow::Result<InstrumentAny> {
    // Validate the symbol before any panicking constructor (`Symbol::new`, `InstrumentId::new`) sees it.
    let symbol = Symbol::new_checked(&def.symbol)
        .map_err(|e| anyhow::anyhow!("symbol {:?}: {e}", def.symbol))?;
    let cfd = Cfd::builder()
        .instrument_id(InstrumentId::new(symbol, Venue::new(venue)))
        .raw_symbol(symbol)
        .asset_class(AssetClass::Equity)
        .quote_currency(currency(&def.quote_currency)?)
        .price_precision(def.price_precision())
        .size_precision(def.size_precision())
        .price_increment(Price::from_str(&def.tick_size).map_err(anyhow::Error::msg)?)
        .size_increment(Quantity::from_str(&def.size_increment).map_err(anyhow::Error::msg)?)
        .ts_event(UnixNanos::default())
        .ts_init(UnixNanos::default())
        .build()?;
    Ok(InstrumentAny::Cfd(cfd))
}

fn sandbox_config(
    account: &AccountDef,
    def: &AccountConfig,
) -> anyhow::Result<SandboxExecutionClientConfig> {
    let cur = currency(&def.currency)?;
    let balance: f64 = def
        .starting_balance
        .parse()
        .map_err(|e| anyhow::anyhow!("starting_balance {:?}: {e}", def.starting_balance))?;
    Ok(SandboxExecutionClientConfig {
        // NautilusTrader account ids need an `ISSUER-NUMBER` shape; a TickBrew account id is any non-empty text.
        account_id: AccountId::from(format!("{}-001", account.venue).as_str()),
        venue: Venue::new(&account.venue),
        starting_balances: vec![
            Money::new_checked(balance, cur)
                .map_err(|e| anyhow::anyhow!("starting_balance {:?}: {e}", def.starting_balance))?,
        ],
        base_currency: Some(cur),
        oms_type: match account.oms {
            Oms::Netting => OmsType::Netting,
            Oms::Hedging => OmsType::Hedging,
        },
        // Cash keeps NautilusTrader's free-balance risk check (an unaffordable buy is `denied`). Selling from
        // flat opens a short position all the same: instruments here are CFDs without a base currency, so
        // the cash check has no holdings to look for (`every_account_can_open_a_short_position_from_flat`).
        account_type: AccountType::Cash,
        default_leverage: Decimal::ONE,
        leverages: AHashMap::new(),
        book_type: BookType::L1_MBP,
        fill_model: None,
        // Sandbox clients require an explicit fee model; zero fees keep the skeleton simple.
        fee_model: Some(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero())),
        margin_model: None,
        latency_model: None,
        frozen_account: false,
        bar_execution: false,
        trade_execution: false,
        reject_stop_orders: true,
        support_gtd_orders: true,
        support_contingent_orders: true,
        use_position_ids: true,
        use_random_ids: false,
        use_reduce_only: true,
        queue_position: false,
        liquidity_consumption: false,
        bar_adaptive_high_low_ordering: false,
        use_market_order_acks: false,
        oto_full_trigger: false,
        price_protection_points: 0,
        order_priority_reset_policy:
            nautilus_execution::matching_engine::config::OrderPriorityResetPolicy::PriceChange,
    })
}

fn now_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

/// The order as it was right after `history[position]`, rebuilt by NautilusTrader from the order's own events.
/// The cached order may have moved on since (NautilusTrader applies `OrderTriggered` to it ahead of the events
/// still on their way), so what an event reports must never be read from the cached order's current state.
fn order_as_of(history: &[&OrderEventAny], position: usize) -> OrderAny {
    OrderAny::from_events(history[..=position].iter().map(|e| (*e).clone()).collect())
        .unwrap_or_else(|e| {
            // These events were all applied to the cached order by NautilusTrader, in this order.
            panic!("an order's own applied events do not replay: {e}")
        })
}

/// The wire message of the order event at `history[position]`, with the order's values as of that event, and
/// the bookkeeping that follows from sending it.
fn report(history: &[&OrderEventAny], position: usize, meta: &OrderMeta) -> Option<EngineMessage> {
    let event = history[position];
    let msg = translate(event, &order_as_of(history, position), meta)?;
    match &msg {
        EngineMessage::OrderEvent {
            event: OrderEventKind::Triggered,
            ..
        } => meta.triggered_sent.set(true),
        EngineMessage::OrderEvent {
            status:
                WireStatus::Filled
                | WireStatus::Denied
                | WireStatus::Rejected
                | WireStatus::Canceled
                | WireStatus::Expired,
            ..
        } => meta.closed.set(true),
        _ => {}
    }
    Some(msg)
}

/// Translates a NautilusTrader order event; `None` for events the protocol does not carry. `order` is the
/// order as of that event (see [`order_as_of`]): its cumulative quantity and average price are what the wire
/// carries, and it decides whether a fill leaves the order partially filled.
fn translate(event: &OrderEventAny, order: &OrderAny, meta: &OrderMeta) -> Option<EngineMessage> {
    let (mut kind, venue_order_id, reason, ts_event, ts_init) = match event {
        OrderEventAny::Submitted(e) => {
            (OrderEventKind::Submitted, None, None, e.ts_event, e.ts_init)
        }
        OrderEventAny::Accepted(e) => (
            OrderEventKind::Accepted,
            Some(e.venue_order_id.to_string()),
            None,
            e.ts_event,
            e.ts_init,
        ),
        OrderEventAny::Triggered(e) => (
            OrderEventKind::Triggered,
            e.venue_order_id.map(|v| v.to_string()),
            None,
            e.ts_event,
            e.ts_init,
        ),
        OrderEventAny::Filled(e) => (
            OrderEventKind::Filled,
            Some(e.venue_order_id.to_string()),
            None,
            e.ts_event,
            e.ts_init,
        ),
        OrderEventAny::Denied(e) => (
            OrderEventKind::Denied,
            None,
            Some(e.reason.to_string()),
            e.ts_event,
            e.ts_init,
        ),
        OrderEventAny::Rejected(e) => (
            OrderEventKind::Rejected,
            None,
            Some(e.reason.to_string()),
            e.ts_event,
            e.ts_init,
        ),
        OrderEventAny::Canceled(e) => (
            OrderEventKind::Canceled,
            e.venue_order_id.map(|v| v.to_string()),
            None,
            e.ts_event,
            e.ts_init,
        ),
        OrderEventAny::Expired(e) => (
            OrderEventKind::Expired,
            e.venue_order_id.map(|v| v.to_string()),
            None,
            e.ts_event,
            e.ts_init,
        ),
        _ => return None,
    };
    // Every status but a fill's follows from the event; NautilusTrader decides, from the order as of the event,
    // whether a fill leaves quantity open (partial, not terminal) or completes the order.
    let status = match kind {
        OrderEventKind::Submitted => WireStatus::Submitted,
        OrderEventKind::Accepted => WireStatus::Accepted,
        OrderEventKind::Triggered => WireStatus::Triggered,
        OrderEventKind::PartiallyFilled | OrderEventKind::Filled => {
            if order.status() == OrderStatus::Filled {
                kind = OrderEventKind::Filled;
                WireStatus::Filled
            } else {
                kind = OrderEventKind::PartiallyFilled;
                WireStatus::PartiallyFilled
            }
        }
        OrderEventKind::Denied => WireStatus::Denied,
        OrderEventKind::Rejected => WireStatus::Rejected,
        OrderEventKind::Canceled => WireStatus::Canceled,
        OrderEventKind::Expired => WireStatus::Expired,
    };
    let (last_px, last_qty, trade_id, position_id) = match event {
        OrderEventAny::Filled(e) => (
            Some(e.last_px.to_string()),
            Some(e.last_qty.to_string()),
            Some(e.trade_id.to_string()),
            e.position_id.map(|p| p.to_string()),
        ),
        _ => (None, None, None, None),
    };
    let (filled_qty, leaves_qty, avg_px) = (
        Some(order.filled_qty().to_string()),
        Some(order.leaves_qty().to_string()),
        order
            .avg_px()
            .map(|d| d.round_dp(9).normalize().to_string()),
    );
    Some(EngineMessage::OrderEvent {
        event: kind,
        status,
        command_id: meta.command_id.clone(),
        account: meta.account.clone(),
        symbol: meta.symbol.clone(),
        client_order_id: event.client_order_id().to_string(),
        venue_order_id,
        last_px,
        last_qty,
        trade_id,
        position_id,
        filled_qty,
        leaves_qty,
        avg_px,
        reason,
        ts_event: ts_event.as_u64(),
        ts_init: ts_init.as_u64(),
    })
}

/// Handle to the node thread.
pub struct NodeThread {
    pub commands: mpsc::UnboundedSender<NodeCommand>,
    /// Quotes and translated order events, in emission order.
    pub output: mpsc::UnboundedReceiver<EngineMessage>,
    /// Resolves when the node is running and the first quote is out, or with the startup error.
    pub ready: oneshot::Receiver<Result<(), String>>,
    /// Resolves if the node run loop ends (normally or with an error).
    pub finished: oneshot::Receiver<Result<(), String>>,
}

/// Spawns the node thread.
pub fn spawn(config: NodeConfig) -> NodeThread {
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    let (out_tx, out_rx) = mpsc::unbounded_channel();
    let (ready_tx, ready_rx) = oneshot::channel();
    let (fin_tx, fin_rx) = oneshot::channel();
    std::thread::Builder::new()
        .name("nautilus-node".into())
        .spawn(move || {
            let rt = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(e) => {
                    let _ = ready_tx.send(Err(e.to_string()));
                    return;
                }
            };
            let local = LocalSet::new();
            let result = rt.block_on(local.run_until(run_node(config, cmd_rx, out_tx, ready_tx)));
            let _ = fin_tx.send(result.map_err(|e| format!("{e:#}")));
        })
        .expect("spawn node thread");
    NodeThread {
        commands: cmd_tx,
        output: out_rx,
        ready: ready_rx,
        finished: fin_rx,
    }
}

async fn run_node(
    config: NodeConfig,
    cmd_rx: mpsc::UnboundedReceiver<NodeCommand>,
    out: mpsc::UnboundedSender<EngineMessage>,
    ready: oneshot::Sender<Result<(), String>>,
) -> anyhow::Result<()> {
    let mut ready = Some(ready);
    let trader_id = TraderId::from("TICKBREW-001");
    let accounts = account_defs(&config.config);
    let built = (|| -> anyhow::Result<LiveNode> {
        let mut builder = LiveNode::builder(trader_id, Environment::Sandbox)?
            .with_name("TICKBREW")
            .with_load_state(false)
            .with_save_state(false)
            .with_reconciliation(false)
            .with_delay_post_stop_secs(0);
        for (account, def) in accounts.iter().zip(&config.config.accounts) {
            builder = builder.add_simulated_exec_client(
                Some(account.venue.clone()),
                Box::new(SandboxExecutionClientFactory::new()),
                Box::new(sandbox_config(account, def)?),
            )?;
        }
        let node = builder.build()?;
        for account in &accounts {
            for def in &config.config.instruments {
                node.kernel()
                    .cache()
                    .borrow_mut()
                    .add_instrument(build_instrument(def, &account.venue)?)?;
            }
        }
        Ok(node)
    })();
    let mut node = match built {
        Ok(node) => node,
        Err(e) => {
            let _ = ready.take().unwrap().send(Err(format!("{e:#}")));
            return Err(e);
        }
    };

    let meta: Rc<RefCell<HashMap<ClientOrderId, OrderMeta>>> = Rc::default();
    {
        let meta = Rc::clone(&meta);
        let out = out.clone();
        let cache = node.kernel().cache();
        msgbus::subscribe_order_events(
            "events.order.*".into(),
            TypedHandler::from_with_id("tickbrew-order-events", move |event: &OrderEventAny| {
                let meta = meta.borrow();
                let Some(m) = meta.get(&event.client_order_id()) else {
                    return;
                };
                // NautilusTrader applies an event to the cached order before it publishes it, and the cache
                // is never borrowed while it publishes: neither can fail, so a failure stops the node loudly
                // instead of a status being guessed.
                let cache = cache
                    .try_borrow()
                    .expect("the order cache is never borrowed while an order event is published");
                let order = cache
                    .order(&event.client_order_id())
                    .expect("an order with an event is in the cache");
                let history = order.events();
                // An event NautilusTrader did not apply to the order (a declined fill) is not the order's.
                let Some(position) = history.iter().position(|e| *e == event) else {
                    return;
                };
                m.handled.set(m.handled.get().max(position + 1));
                // A `triggered` NautilusTrader applied but never published goes out before the event that
                // follows it in the order's history.
                if let Some(msg) = triggered_before(&history, position, m) {
                    let _ = out.send(msg);
                }
                if matches!(event, OrderEventAny::Triggered(_)) && m.triggered_sent.get() {
                    return;
                }
                if let Some(msg) = report(&history, position, m) {
                    let _ = out.send(msg);
                }
            }),
            None,
        );
    }

    let handle = node.handle();
    let cache = node.kernel().cache();
    tokio::task::spawn_local(driver(
        config,
        accounts,
        cmd_rx,
        out,
        ready.take().unwrap(),
        handle.clone(),
        cache,
        trader_id,
        meta,
    ));
    let result = node.run_with_mode(NodeRunMode::Hosted).await;
    handle.stop();
    result
}

#[allow(clippy::too_many_arguments)]
async fn driver(
    mut config: NodeConfig,
    accounts: Vec<AccountDef>,
    mut cmd_rx: mpsc::UnboundedReceiver<NodeCommand>,
    out: mpsc::UnboundedSender<EngineMessage>,
    ready: oneshot::Sender<Result<(), String>>,
    handle: nautilus_live::node::LiveNodeHandle,
    cache: Rc<RefCell<nautilus_common::cache::Cache>>,
    trader_id: TraderId,
    meta: Rc<RefCell<HashMap<ClientOrderId, OrderMeta>>>,
) {
    let started = tokio::time::Instant::now();
    while handle.state() != NodeState::Running {
        if started.elapsed() > Duration::from_secs(30) || handle.state() == NodeState::Stopped {
            handle.stop();
            let _ = ready.send(Err("node did not reach Running".into()));
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let mut last_ts = 0u64;
    // Sends one quote step; returns the quotes NautilusTrader is to process, as (instrument, `ts_event`).
    let mut emit_quotes = |config: &mut NodeConfig| {
        let mut sent = Vec::new();
        for (source, instrument) in config.sources.iter_mut().zip(&config.config.instruments) {
            let top = source.next_top();
            last_ts = now_ns().max(last_ts + 1);
            let ts = UnixNanos::from(last_ts);
            let sender = get_data_event_sender();
            let grid = source.grid();
            let (bid, ask, size) = (
                grid.fmt_price(top.bid),
                grid.fmt_price(top.ask),
                grid.fmt_size(top.size),
            );
            let symbol = &instrument.symbol;
            for account in &accounts {
                let quote = QuoteTick::new(
                    instrument_id(symbol, &account.venue),
                    Price::from(bid.as_str()),
                    Price::from(ask.as_str()),
                    Quantity::from(size.as_str()),
                    Quantity::from(size.as_str()),
                    ts,
                    ts,
                );
                let _ = sender.send(DataEvent::Data(Data::Quote(quote)));
                sent.push((instrument_id(symbol, &account.venue), last_ts));
            }
            let _ = out.send(EngineMessage::Quote {
                symbol: symbol.clone(),
                bid,
                ask,
                bid_size: size.clone(),
                ask_size: size,
                ts_event: last_ts,
            });
        }
        sent
    };

    // First quotes before any command so the sandbox matching engines exist before orders arrive.
    emit_quotes(&mut config);
    let quoted = |cache: &Rc<RefCell<nautilus_common::cache::Cache>>, config: &NodeConfig| {
        accounts.iter().all(|a| {
            config.config.instruments.iter().all(|i| {
                cache
                    .borrow()
                    .quote(&instrument_id(&i.symbol, &a.venue))
                    .is_some()
            })
        })
    };
    let waited = tokio::time::Instant::now();
    while !quoted(&cache, &config) {
        if waited.elapsed() > Duration::from_secs(10) {
            handle.stop();
            let _ = ready.send(Err("initial quotes never reached the cache".into()));
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let _ = ready.send(Ok(()));

    let mut ticker = tokio::time::interval(config.interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker.tick().await; // the first tick completes immediately
    loop {
        tokio::select! {
            _ = ticker.tick() => {
                let sent = emit_quotes(&mut config);
                // NautilusTrader decides what the step's quote triggers; look only after it processed it.
                quotes_processed(&cache, &sent, config.interval).await;
                flush_triggered(&cache, &meta, &out);
            }
            cmd = cmd_rx.recv() => match cmd {
                Some(NodeCommand::Submit(spec)) => submit(&spec, &cache, trader_id, &meta, &out),
                None => {
                    handle.stop();
                    return;
                }
            },
        }
        if handle.state() == NodeState::Stopped {
            return;
        }
    }
}

/// Waits, up to `limit`, until NautilusTrader's cache holds every quote of `sent`: the data engine has handed
/// them to the matching engines by then. A step that is not seen in time is simply looked at on the next one.
async fn quotes_processed(
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    sent: &[(InstrumentId, u64)],
    limit: Duration,
) {
    let started = tokio::time::Instant::now();
    while started.elapsed() < limit {
        let done = cache.try_borrow().is_ok_and(|c| {
            sent.iter()
                .all(|(id, ts)| c.quote(id).is_some_and(|q| q.ts_event.as_u64() >= *ts))
        });
        if done {
            return;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// NautilusTrader's sandbox applies `OrderTriggered` to the cached order itself and then hands the same event
/// to the execution engine, which refuses it as a repeated transition and never publishes it. The event is
/// still in the order's history: it is reported from there, once, so a `stop_limit` order's `triggered` is not
/// lost. It goes out ahead of the next event of the order (this function, for events before `position`) or,
/// when the order rests, at the next quote step ([`flush_triggered`]); either way after every earlier event of
/// the order and before every later one, which is NautilusTrader's order.
fn triggered_before(
    history: &[&OrderEventAny],
    position: usize,
    meta: &OrderMeta,
) -> Option<EngineMessage> {
    if !meta.stop_limit || meta.triggered_sent.get() {
        return None;
    }
    let at = history[..position]
        .iter()
        .position(|e| matches!(e, OrderEventAny::Triggered(_)))?;
    report(history, at, meta)
}

/// Reports every `triggered` found in the history of an open `stop_limit` order (see [`triggered_before`]); run
/// once per quote step, after NautilusTrader processed the step's quote, so an order that triggers and rests is
/// reported without waiting for another event. Orders that triggered or closed are not looked at.
fn flush_triggered(
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    meta: &Rc<RefCell<HashMap<ClientOrderId, OrderMeta>>>,
    out: &mpsc::UnboundedSender<EngineMessage>,
) {
    let (Ok(cache), Ok(meta)) = (cache.try_borrow(), meta.try_borrow()) else {
        return;
    };
    let open = meta
        .iter()
        .filter(|(_, m)| m.stop_limit && !m.triggered_sent.get() && !m.closed.get());
    for (id, m) in open {
        let Some(order) = cache.order(id) else {
            continue;
        };
        let history = order.events();
        // Only once every event before the trigger went out: the trigger never overtakes one.
        let Some(at) = history
            .iter()
            .position(|e| matches!(e, OrderEventAny::Triggered(_)))
        else {
            continue;
        };
        if m.handled.get() >= at
            && let Some(msg) = report(&history, at, m)
        {
            let _ = out.send(msg);
        }
    }
}

/// Answers a command that never reached NautilusTrader with `error` and releases its reservation.
pub fn reject(spec: &SubmitSpec, out: &mpsc::UnboundedSender<EngineMessage>, message: String) {
    spec.commands
        .lock()
        .unwrap()
        .remove(&command_key(&spec.command_id));
    let _ = out.send(EngineMessage::Error {
        command_id: Some(spec.command_id.clone()),
        code: ErrorCode::InvalidValue,
        message,
    });
}

fn submit(
    spec: &SubmitSpec,
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    trader_id: TraderId,
    meta: &Rc<RefCell<HashMap<ClientOrderId, OrderMeta>>>,
    out: &mpsc::UnboundedSender<EngineMessage>,
) {
    let client_order_id = ClientOrderId::from(spec.client_order_id.as_str());
    let client_id = ClientId::new(spec.account.venue.as_str());
    let side = match spec.side {
        Side::Buy => OrderSide::Buy,
        Side::Sell => OrderSide::Sell,
    };
    let (price, trigger_price) = (spec.price, spec.trigger_price);
    let instrument_id = instrument_id(&spec.symbol, &spec.account.venue);
    let strategy_id = StrategyId::from(STRATEGY_ID);
    let (quantity, init_id, ts_init) = (spec.quantity, UUID4::new(), UnixNanos::from(now_ns()));
    // All orders are GTC with the default trigger type.
    let order = match (spec.order_type, price, trigger_price) {
        (OrderType::Market, _, _) => MarketOrder::new_checked(
            trader_id,
            strategy_id,
            instrument_id,
            client_order_id,
            side,
            quantity,
            TimeInForce::Gtc,
            init_id,
            ts_init,
            false,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .map(OrderAny::Market),
        (OrderType::Limit, Some(price), _) => LimitOrder::new_checked(
            trader_id,
            strategy_id,
            instrument_id,
            client_order_id,
            side,
            quantity,
            price,
            TimeInForce::Gtc,
            None,
            false,
            false,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            init_id,
            ts_init,
        )
        .map(OrderAny::Limit),
        (OrderType::Stop, _, Some(trigger)) => StopMarketOrder::new_checked(
            trader_id,
            strategy_id,
            instrument_id,
            client_order_id,
            side,
            quantity,
            trigger,
            TriggerType::Default,
            TimeInForce::Gtc,
            None,
            false,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            init_id,
            ts_init,
        )
        .map(OrderAny::StopMarket),
        (OrderType::StopLimit, Some(price), Some(trigger)) => StopLimitOrder::new_checked(
            trader_id,
            strategy_id,
            instrument_id,
            client_order_id,
            side,
            quantity,
            price,
            trigger,
            TriggerType::Default,
            TimeInForce::Gtc,
            None,
            false,
            false,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            init_id,
            ts_init,
        )
        .map(OrderAny::StopLimit),
        (ty, _, _) => {
            reject(
                spec,
                out,
                format!("{} order lacks a required price", ty.as_str()),
            );
            return;
        }
    };
    let order = match order {
        Ok(o) => o,
        Err(e) => {
            reject(spec, out, e.to_string());
            return;
        }
    };
    meta.borrow_mut().insert(
        client_order_id,
        OrderMeta {
            command_id: spec.command_id.clone(),
            account: spec.account.name.clone(),
            symbol: spec.symbol.clone(),
            stop_limit: spec.order_type == OrderType::StopLimit,
            triggered_sent: Cell::new(false),
            closed: Cell::new(false),
            handled: Cell::new(0),
        },
    );
    if let Err(e) = cache
        .borrow_mut()
        .add_order(order.clone(), None, Some(client_id), false)
    {
        meta.borrow_mut().remove(&client_order_id);
        reject(spec, out, e.to_string());
        return;
    }
    // Everything that can fail has succeeded: `command_received` goes out immediately before the dispatch,
    // so it always precedes the first order event, and a command gets exactly one of it or `error`.
    let _ = out.send(EngineMessage::CommandReceived {
        command_id: spec.command_id.clone(),
        client_order_id: spec.client_order_id.clone(),
        duplicate: false,
    });
    let cmd = SubmitOrder::from_order(
        &order,
        trader_id,
        Some(client_id),
        None,
        UUID4::new(),
        UnixNanos::from(now_ns()),
    );
    msgbus::send_trading_command(
        MessagingSwitchboard::risk_engine_execute(),
        TradingCommand::SubmitOrder(cmd),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_instrument_refuses_an_invalid_symbol_instead_of_panicking() {
        let mut def = EngineConfig::dev().instruments[0].clone();
        for bad in ["", " "] {
            def.symbol = bad.into();
            let err = build_instrument(&def, "SIM1").unwrap_err().to_string();
            assert!(err.contains("symbol"), "{bad:?}: {err}");
        }
        def.symbol = "SYN".into();
        assert!(build_instrument(&def, "SIM1").is_ok());
    }
}
