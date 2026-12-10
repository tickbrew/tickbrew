//! The NautilusTrader side: a `LiveNode` in `Environment::Sandbox` running on its own thread.
//!
//! `LiveNode` is `!Send` and the message bus is thread-local, so everything that touches NautilusTrader
//! (building the node, feeding quotes, submitting orders, subscribing to order events) lives on one thread
//! driven by a current-thread runtime and a `LocalSet`. The rest of the engine talks to it through channels.

use std::{
    cell::RefCell,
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
    enums::{AccountType, BookType, OmsType, OrderSide, TimeInForce},
    events::OrderEventAny,
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, StrategyId, Symbol, TraderId, Venue,
    },
    instruments::{Equity, InstrumentAny},
    orders::{LimitOrder, OrderAny},
    types::{Currency, Money, Price, Quantity},
};
use nautilus_sandbox::{SandboxExecutionClientConfig, SandboxExecutionClientFactory};
use rust_decimal::Decimal;
use tickbrew_proto::{EngineMessage, ErrorCode, OrderEventKind, Side};
use tokio::{
    sync::{mpsc, oneshot},
    task::LocalSet,
};

use crate::synth::{QuoteSource, Top, fmt_price};

/// The only synthetic instrument of v0.
pub const SYMBOL: &str = "SYN";
pub const TICK_SIZE: &str = "0.25";
pub const PRICE_PRECISION: u8 = 2;
pub const QUOTE_CURRENCY: &str = "USD";
/// NautilusTrader version this engine is pinned to.
pub const NAUTILUS_VERSION: &str = "0.69.0";

const STARTING_BALANCE: f64 = 1_000_000.0;
const STRATEGY_ID: &str = "TICKBREW-001";
const BID_ASK_SIZE: &str = "10";

/// A TickBrew account: its own sandbox venue and NautilusTrader account.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AccountDef {
    pub name: &'static str,
    pub venue: &'static str,
}

/// Static account table of v0. NautilusTrader 0.69 allows one simulated execution client per venue.
pub const ACCOUNTS: [AccountDef; 2] = [
    AccountDef {
        name: "SIM-001",
        venue: "SIM1",
    },
    AccountDef {
        name: "SIM-002",
        venue: "SIM2",
    },
];

pub fn find_account(name: &str) -> Option<AccountDef> {
    ACCOUNTS.iter().copied().find(|a| a.name == name)
}

/// A validated order submission handed to the node thread.
#[derive(Debug, Clone)]
pub struct SubmitSpec {
    pub command_id: String,
    pub client_order_id: String,
    pub account: AccountDef,
    pub side: Side,
    pub quantity: Quantity,
    pub price: Price,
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

/// Parses a wire decimal into a NautilusTrader price (keeps the caller's precision, so risk can deny it).
pub fn parse_price(s: &str) -> Result<Price, String> {
    Price::from_str(s)
}

/// Parses a wire decimal into a NautilusTrader quantity.
pub fn parse_quantity(s: &str) -> Result<Quantity, String> {
    Quantity::from_str(s)
}

/// Configuration of the node thread.
pub struct NodeConfig {
    pub source: QuoteSource,
    pub interval: Duration,
}

struct OrderMeta {
    command_id: String,
    account: &'static str,
}

fn instrument_id(venue: &str) -> InstrumentId {
    InstrumentId::new(Symbol::new(SYMBOL), Venue::new(venue))
}

fn build_instrument(venue: &str) -> anyhow::Result<InstrumentAny> {
    let equity = Equity::builder()
        .instrument_id(instrument_id(venue))
        .raw_symbol(Symbol::new(SYMBOL))
        .currency(Currency::USD())
        .price_precision(PRICE_PRECISION)
        .price_increment(Price::from(TICK_SIZE))
        .lot_size(Quantity::from("1"))
        .ts_event(UnixNanos::default())
        .ts_init(UnixNanos::default())
        .build()?;
    Ok(InstrumentAny::Equity(equity))
}

fn sandbox_config(account: AccountDef) -> SandboxExecutionClientConfig {
    let usd = Currency::USD();
    SandboxExecutionClientConfig {
        account_id: AccountId::from(account.name),
        venue: Venue::new(account.venue),
        starting_balances: vec![Money::new(STARTING_BALANCE, usd)],
        base_currency: Some(usd),
        oms_type: OmsType::Netting,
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
    }
}

fn now_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

/// Translates a NautilusTrader order event; `None` for events the protocol does not carry.
fn translate(event: &OrderEventAny, meta: &OrderMeta) -> Option<EngineMessage> {
    let (kind, venue_order_id, last, reason, ts_event, ts_init) = match event {
        OrderEventAny::Submitted(e) => (
            OrderEventKind::Submitted,
            None,
            None,
            None,
            e.ts_event,
            e.ts_init,
        ),
        OrderEventAny::Accepted(e) => (
            OrderEventKind::Accepted,
            Some(e.venue_order_id.to_string()),
            None,
            None,
            e.ts_event,
            e.ts_init,
        ),
        OrderEventAny::Filled(e) => (
            OrderEventKind::Filled,
            Some(e.venue_order_id.to_string()),
            Some((e.last_px.to_string(), e.last_qty.to_string())),
            None,
            e.ts_event,
            e.ts_init,
        ),
        OrderEventAny::Denied(e) => (
            OrderEventKind::Denied,
            None,
            None,
            Some(e.reason.to_string()),
            e.ts_event,
            e.ts_init,
        ),
        OrderEventAny::Rejected(e) => (
            OrderEventKind::Rejected,
            None,
            None,
            Some(e.reason.to_string()),
            e.ts_event,
            e.ts_init,
        ),
        OrderEventAny::Canceled(e) => (
            OrderEventKind::Canceled,
            e.venue_order_id.map(|v| v.to_string()),
            None,
            None,
            e.ts_event,
            e.ts_init,
        ),
        OrderEventAny::Expired(e) => (
            OrderEventKind::Expired,
            e.venue_order_id.map(|v| v.to_string()),
            None,
            None,
            e.ts_event,
            e.ts_init,
        ),
        _ => return None,
    };
    let (last_px, last_qty) = last.unzip();
    Some(EngineMessage::OrderEvent {
        event: kind,
        command_id: meta.command_id.clone(),
        account: meta.account.to_owned(),
        symbol: SYMBOL.to_owned(),
        client_order_id: event.client_order_id().to_string(),
        venue_order_id,
        last_px,
        last_qty,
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
    let built = (|| -> anyhow::Result<LiveNode> {
        let mut builder = LiveNode::builder(trader_id, Environment::Sandbox)?
            .with_name("TICKBREW")
            .with_load_state(false)
            .with_save_state(false)
            .with_reconciliation(false)
            .with_delay_post_stop_secs(0);
        for account in ACCOUNTS {
            builder = builder.add_simulated_exec_client(
                Some(account.venue.to_owned()),
                Box::new(SandboxExecutionClientFactory::new()),
                Box::new(sandbox_config(account)),
            )?;
        }
        let node = builder.build()?;
        for account in ACCOUNTS {
            node.kernel()
                .cache()
                .borrow_mut()
                .add_instrument(build_instrument(account.venue)?)?;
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
        msgbus::subscribe_order_events(
            "events.order.*".into(),
            TypedHandler::from_with_id("tickbrew-order-events", move |event: &OrderEventAny| {
                let meta = meta.borrow();
                if let Some(m) = meta.get(&event.client_order_id())
                    && let Some(msg) = translate(event, m)
                {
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
    let mut emit_quote = |top: Top| {
        last_ts = now_ns().max(last_ts + 1);
        let ts = UnixNanos::from(last_ts);
        let sender = get_data_event_sender();
        for account in ACCOUNTS {
            let quote = QuoteTick::new(
                instrument_id(account.venue),
                Price::from(fmt_price(top.bid).as_str()),
                Price::from(fmt_price(top.ask).as_str()),
                Quantity::from(BID_ASK_SIZE),
                Quantity::from(BID_ASK_SIZE),
                ts,
                ts,
            );
            let _ = sender.send(DataEvent::Data(Data::Quote(quote)));
        }
        let _ = out.send(EngineMessage::Quote {
            symbol: SYMBOL.to_owned(),
            bid: fmt_price(top.bid),
            ask: fmt_price(top.ask),
            bid_size: BID_ASK_SIZE.to_owned(),
            ask_size: BID_ASK_SIZE.to_owned(),
            ts_event: last_ts,
        });
    };

    // First quote before any command so the sandbox matching engines exist before orders arrive.
    emit_quote(config.source.next_top());
    let quoted = |cache: &Rc<RefCell<nautilus_common::cache::Cache>>| {
        ACCOUNTS
            .iter()
            .all(|a| cache.borrow().quote(&instrument_id(a.venue)).is_some())
    };
    let waited = tokio::time::Instant::now();
    while !quoted(&cache) {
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
            _ = ticker.tick() => emit_quote(config.source.next_top()),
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
    let client_id = ClientId::new(spec.account.venue);
    let side = match spec.side {
        Side::Buy => OrderSide::Buy,
        Side::Sell => OrderSide::Sell,
    };
    let order = LimitOrder::new_checked(
        trader_id,
        StrategyId::from(STRATEGY_ID),
        instrument_id(spec.account.venue),
        client_order_id,
        side,
        spec.quantity,
        spec.price,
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
        UUID4::new(),
        UnixNanos::from(now_ns()),
    );
    let order = match order {
        Ok(o) => OrderAny::Limit(o),
        Err(e) => {
            reject(spec, out, e.to_string());
            return;
        }
    };
    meta.borrow_mut().insert(
        client_order_id,
        OrderMeta {
            command_id: spec.command_id.clone(),
            account: spec.account.name,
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
