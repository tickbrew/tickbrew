//! The NautilusTrader side: a `LiveNode` in `Environment::Sandbox` running on its own thread.
//!
//! `LiveNode` is `!Send` and the message bus is thread-local, so everything that touches NautilusTrader
//! (building the node, feeding quotes, submitting orders, subscribing to order events) lives on one thread
//! driven by a current-thread runtime and a `LocalSet`. The rest of the engine talks to it through channels.

use std::{
    cell::{Cell, RefCell},
    collections::{HashMap, HashSet},
    rc::Rc,
    str::FromStr,
    sync::{Arc, Mutex},
    time::Duration,
};

use ahash::AHashMap;
use anyhow::Context as _;
use nautilus_common::{
    enums::Environment,
    live::runner::get_data_event_sender,
    messages::{
        DataEvent,
        data::{DataCommand, SubscribeCommand, SubscribeQuotes},
        execution::{CancelOrder, ModifyOrder, SubmitOrder, TradingCommand},
    },
    msgbus::{self, MessagingSwitchboard, TypedHandler},
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_execution::models::fee::{FeeModelAny, MakerTakerFeeModel};
use nautilus_live::{
    config::LiveExecutionEngineConfig,
    node::{LiveNode, NodeRunMode, NodeState},
};
use nautilus_model::{
    data::{Data, QuoteTick},
    enums::{
        AccountType, AssetClass, BookType, OmsType, OrderSide, OrderStatus, PositionSide,
        TimeInForce, TriggerType,
    },
    events::{AccountState, OrderEventAny, OrderInitialized, PositionEvent},
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, PositionId, StrategyId, Symbol, TraderId,
        Venue,
    },
    instruments::{Cfd, Instrument, InstrumentAny},
    orders::{LimitOrder, MarketOrder, Order, OrderAny, StopLimitOrder, StopMarketOrder},
    types::{Currency, Money, Price, Quantity},
};
use nautilus_sandbox::{SandboxExecutionClientConfig, SandboxExecutionClientFactory};
use rust_decimal::Decimal;
use tickbrew_ctrader::{
    credentials::Credentials,
    session::{Session, SessionConfig},
};
use tickbrew_ctrader_adapter::{
    CtraderDataClientConfig, CtraderDataClientFactory, CtraderExecutionClientConfig,
    CtraderExecutionClientFactory, SharedInstruments, SharedOwners, resolve_account,
};
use tickbrew_proto::{
    AccountInfo, ClxAction, ClxOutcome, ClxResult, ClxTarget, ConversionRoute, ConversionStage,
    Custody, EngineMessage, ErrorCode, InstrumentInfo, MARKET_ORDER_SUFFIX, ORDER_DEADLINE,
    OrderEventKind, OrderStatus as WireStatus, OrderType, Owner, PositionEventKind,
    PositionSide as WireSide, Side, StopInMarket,
    config::{
        AccountConfig, CTRADER_ADAPTER, CTRADER_DEFAULT_URL, CtraderConfig, EngineConfig,
        InstrumentConfig, Oms,
    },
    settings::Authority,
};
use tokio::{
    sync::{mpsc, oneshot},
    task::LocalSet,
};

use crate::netting_algorithm::{NettingAlgorithm, Releases};
use crate::synth::QuoteSource;
use nautilus_trading::algorithm::ExecutionAlgorithm;

fn netting_algorithm() -> nautilus_common::actor::registry::ActorRef<NettingAlgorithm> {
    nautilus_common::actor::registry::get_actor_unchecked::<NettingAlgorithm>(
        &NETTING_ALGORITHM_ID.into(),
    )
}

thread_local! {
    // The driver and the algorithm run on the same node thread.
    static INTENT_FATAL: RefCell<Option<Fatal>> = const { RefCell::new(None) };
}

#[cfg(test)]
thread_local! { static FAIL_INTENT_SUBMIT: Cell<bool> = const { Cell::new(false) }; }

fn submit_intent_order(
    order: OrderAny,
    position: Option<PositionId>,
    client: ClientId,
) -> anyhow::Result<()> {
    #[cfg(test)]
    if FAIL_INTENT_SUBMIT.with(|flag| flag.replace(false)) {
        anyhow::bail!("injected algorithm submission failure");
    }
    netting_algorithm().submit_order(order, position, Some(client))
}

fn intent_invariant(message: String) {
    INTENT_FATAL.with(|slot| {
        if let Some(fatal) = slot.borrow().as_ref()
            && fatal.handle.state() == NodeState::Running
        {
            fatal.raise(message);
        }
    });
}

fn deny_primary(order: &OrderAny, reason: &str) {
    use nautilus_common::actor::DataActorNative;
    let mut algorithm = netting_algorithm();
    let closed = algorithm
        .cache_rc()
        .borrow()
        .order(&order.client_order_id())
        .is_some_and(|o| o.is_closed());
    if closed {
        return;
    }
    if let Err(error) = algorithm.deny_order(order, reason.into()) {
        intent_invariant(format!("cannot deny local primary: {error}"));
    }
}

/// NautilusTrader version this engine is pinned to.
pub const NAUTILUS_VERSION: &str = "0.69.0";

pub const NETTING_ALGORITHM_ID: &str = "TICKBREW-NETTING";

const STRATEGY_ID: &str = "TICKBREW-001";

/// A TickBrew account: its own sandbox venue and NautilusTrader account. NautilusTrader 0.69 allows one
/// simulated execution client per venue, so account number `n` (from 1, in configuration order) trades on
/// venue `SIM<n>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountDef {
    pub name: String,
    pub venue: String,
    /// The account's position handling. A cTrader account's is the venue's, known only after connecting: this
    /// holds a placeholder until connecting replaces it with the resolved OMS in the node account table.
    pub oms: Oms,
    /// Served by the cTrader clients instead of a simulated execution client.
    pub ctrader: bool,
}

/// The internal NautilusTrader venue (and client id) of a cTrader account. Never on the wire.
pub const CTRADER_VENUE: &str = "CTRADER";

impl AccountDef {
    /// The NautilusTrader account id of this account (`SIM<n>-001`); never on the wire.
    pub fn nautilus_account(&self) -> String {
        format!("{}-001", self.venue)
    }
}

/// The accounts of `config` with their venues: the simulated ones in configuration order, then the cTrader one.
pub fn account_defs(config: &EngineConfig) -> Vec<AccountDef> {
    config
        .accounts
        .iter()
        .enumerate()
        .map(|(i, a)| AccountDef {
            name: a.id.clone(),
            venue: format!("SIM{}", i + 1),
            oms: a.oms,
            ctrader: false,
        })
        .chain(config.ctrader.iter().map(|c| AccountDef {
            name: c.id.clone(),
            venue: CTRADER_VENUE.into(),
            oms: Oms::Netting,
            ctrader: true,
        }))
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
            ctrader: false,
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

/// What a `command_id` was used for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandKind {
    Submit,
    ClosePosition,
    /// A `panic_close`; its entry has no order (`client_order_id` is empty).
    PanicClose,
    Cancel,
    CancelExternal,
    Modify,
}

/// One entry of the idempotency table: the kind of the command and the order it applies to (for a submit or
/// close, the order it created).
#[derive(Debug, Clone)]
pub struct CommandEntry {
    pub kind: CommandKind,
    pub client_order_id: String,
}

/// How an order closing a position was started, recorded in memory when it is reserved so a panic close never
/// guesses from `command_id`. Orders restored after a restart, whose origin is unknown, count as a client's.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CloseOrigin {
    #[default]
    Client,
    /// Started by a panic close: its registry sequence when reserved, whether it was reserved outside a
    /// catch-up (with the link up), and the position side and quantity it was sent for.
    PanicClose {
        sequence: u64,
        outside_catch_up: bool,
        side: PositionSide,
        quantity: Quantity,
    },
}

/// What the server needs to know about an order to answer a cancel or modify without asking the node thread.
/// The node thread keeps it current from the order events it translates.
#[derive(Debug, Clone)]
pub struct OrderRecord {
    pub account: String,
    pub symbol: String,
    pub order_type: OrderType,
    /// A terminal event was sent for the order.
    pub closed: bool,
    /// The `command_id` of the cancel in flight (accepted, no authoritative answer yet), if any.
    pub cancel: Option<String>,
    /// The `command_id` of the modify in flight, if any.
    pub modify: Option<String>,
    /// A conversion of this stop started and the stop is not terminal yet: a client `cancel_order` or
    /// `modify_order` of it is `invalid_state`, and the engine's own cancel answers no client command.
    pub converting: bool,
    /// The `position_id` this order closes (`close_position`); `None` for every other order.
    pub closes_position: Option<String>,
    /// Origin of a close order (`Client` for client closes, non-closes, and restored orders).
    pub close_origin: CloseOrigin,
    /// The `command_id` of the command that created the order, as its events carry it.
    pub command_id: String,
}

/// Idempotency table and order records shared with the server. A command entry is a reservation from the
/// moment the server accepts the command until the node thread either hands it to NautilusTrader (the entry
/// stays for the process lifetime) or refuses it (the entry is removed).
#[derive(Debug, Default)]
pub struct Registry {
    /// Lower-case `command_id` -> what the command was.
    pub commands: HashMap<String, CommandEntry>,
    /// `client_order_id` -> the order.
    pub orders: HashMap<String, OrderRecord>,
    /// Lower-case `command_id` of a `panic_close` -> its accounts, sorted: what a repeated command is compared to.
    pub clx_accounts: HashMap<String, Vec<String>>,
    /// Planned intent identity; retained for repeat, cancel and modify checks.
    pub netting_commands: HashMap<String, String>,
    /// Close/keep identity, retained independently of the intent's leg orders.
    pub close_keys: HashMap<String, (String, String, Option<tickbrew_proto::PositionSide>)>,
    /// Number of active intents per account, maintained only by the node driver.
    pub active_intents: HashMap<String, usize>,
    /// Recovery state sampled on the node thread; simulated accounts have no entry.
    recovery: HashMap<String, (tickbrew_ctrader_adapter::AccountLinkState, bool)>,
    /// Who opened each position, maintained only by the node thread.
    ownership: Ownership,
    external_cancel: HashMap<ClientOrderId, (tickbrew_proto::ExternalCancel, usize)>,
    /// Orders numbered so far (submits and the market orders of conversions share one sequence).
    sequence: u64,
    start_tag: OrderIdTag,
}

/// A random namespace shared by all orders allocated during one engine start.
#[derive(Debug)]
struct OrderIdTag(String);

impl Default for OrderIdTag {
    fn default() -> Self {
        Self(UUID4::new().to_string()[..6].to_owned())
    }
}

const CATCHING_UP: &str = "the account is catching up after a lost link";

fn account_catching_up(commands: &Commands, account: &str) -> bool {
    account_catch_up_state(commands, account).0
}

fn account_catch_up_state(commands: &Commands, account: &str) -> (bool, u64) {
    let r = registry(commands);
    let catching_up = r.recovery.get(account).is_some_and(|(state, online)| {
        *online && *state == tickbrew_ctrader_adapter::AccountLinkState::CatchingUp
    });
    (catching_up, r.sequence)
}

/// Whether the account has a link and it was down when last sampled. Simulated accounts have none.
fn account_link_down(commands: &Commands, account: &str) -> bool {
    registry(commands)
        .recovery
        .get(account)
        .is_some_and(|(_, online)| !*online)
}

/// Why the account cannot be taken as checked; `None` when it is `current` with its link up, or has no link.
fn account_unchecked(commands: &Commands, account: &str) -> Option<&'static str> {
    use tickbrew_ctrader_adapter::AccountLinkState;
    match registry(commands).recovery.get(account)? {
        (AccountLinkState::Incomplete, _) => Some("reconciliation incomplete"),
        (AccountLinkState::Current, true) => None,
        _ => Some("catching up after a lost link"),
    }
}

/// Runs after every turn of the node thread, which the 10 ms catch-up tick wakes while there is a cTrader
/// account: a lost link is announced without waiting for any order or position.
fn sample_recovery(commands: &Commands, runtimes: &[CtraderRuntime], out: &Output) {
    let links = runtimes.iter().map(|runtime| {
        (
            runtime.account.name.as_str(),
            runtime.catch_up.state(),
            runtime.session.state() == tickbrew_ctrader::session::ConnState::Connected,
        )
    });
    announce_links(commands, links, out);
}

/// Records the sampled link of each account and sends `account_link` for those whose state or connection changed.
fn announce_links<'a>(
    commands: &Commands,
    links: impl Iterator<Item = (&'a str, tickbrew_ctrader_adapter::AccountLinkState, bool)>,
    out: &Output,
) {
    use tickbrew_ctrader_adapter::AccountLinkState;
    let mut registry = registry(commands);
    for (account, state, connected) in links {
        if registry.recovery.get(account) == Some(&(state, connected)) {
            continue;
        }
        registry
            .recovery
            .insert(account.to_owned(), (state, connected));
        let _ = out.send(EngineMessage::AccountLink {
            account: account.to_owned(),
            state: match state {
                AccountLinkState::Current => tickbrew_proto::LinkState::Current,
                AccountLinkState::CatchingUp => tickbrew_proto::LinkState::CatchingUp,
                AccountLinkState::Incomplete => tickbrew_proto::LinkState::Incomplete,
            },
            connected,
            ts_event: now_ns(),
        });
    }
}

/// Who opened each position cycle. Venue-backed answers are final once a label has been read.
#[derive(Debug, Default)]
struct Ownership {
    /// The venue labels each cTrader execution client has read, by account name.
    labels: HashMap<String, Arc<SharedOwners>>,
    /// Set when the positions that were open at startup are decided: what appears later was seen opening.
    started: bool,
    startup_orders: std::collections::HashSet<ClientOrderId>,
    /// Unlabelled startup cycles stay unknown until evidence arrives, even after startup finishes.
    startup_unlabelled: std::collections::HashSet<(String, String, u64)>,
    decided: HashMap<(String, String, u64), Owner>,
}

/// The only place that says who opened a position (`docs/account-authority.md` § Who opened a position).
fn position_owner(
    commands: &Commands,
    account: &str,
    position_id: &str,
    ts_opened: u64,
    strategy_id: StrategyId,
) -> Owner {
    let mut registry = registry(commands);
    let ownership = &mut registry.ownership;
    let key = (account.to_owned(), position_id.to_owned(), ts_opened);
    if let Some(owner) = ownership.decided.get(&key) {
        return *owner;
    }
    let labelled = (|| {
        let id = PositionId::new_checked(position_id).ok()?;
        ownership.labels.get(account)?.position(&id)
    })();
    let owner = if strategy_id == StrategyId::from(STRATEGY_ID) {
        Owner::Tickbrew
    } else {
        match labelled {
            Some(true) => Owner::Tickbrew,
            Some(false) => Owner::External,
            None if ownership.started && !ownership.startup_unlabelled.contains(&key) => {
                Owner::External
            }
            None => Owner::Unknown,
        }
    };
    if strategy_id == StrategyId::from(STRATEGY_ID)
        || labelled.is_some()
        || !ownership.labels.contains_key(account)
    {
        ownership.startup_unlabelled.remove(&key);
        ownership.decided.insert(key, owner);
    } else if !ownership.started {
        ownership.startup_unlabelled.insert(key);
    }
    owner
}

impl Registry {
    /// The next `client_order_id` (`O-YYYYMMDD-NNNNNN-TTTTTT`).
    pub fn next_client_order_id(&mut self) -> String {
        self.sequence += 1;
        format!("O-{}-{:06}-{}", utc_date(), self.sequence, self.start_tag.0)
    }

    /// Makes the next id follow `highest`, the highest sequence number of today's ids restored from the cache
    /// database, so a new order never takes the id of a restored one.
    pub fn seed_sequence(&mut self, highest: u64) {
        self.sequence = self.sequence.max(highest);
    }

    pub fn is_empty(&self) -> bool {
        self.commands.is_empty() && self.orders.is_empty() && self.clx_accounts.is_empty()
    }

    /// The `client_order_id` of the order `order_command_id` created, when `account` owns it.
    pub fn locate(&self, order_command_id: &str, account: &str) -> Option<String> {
        let entry = self.commands.get(&command_key(order_command_id))?;
        matches!(entry.kind, CommandKind::Submit | CommandKind::ClosePosition)
            .then(|| self.orders.get(&entry.client_order_id))
            .flatten()
            .filter(|rec| rec.account == account)
            .map(|_| entry.client_order_id.clone())
    }
}

/// The highest sequence among today's ids, with or without a start tag (0 when there is none).
fn highest_sequence<'a>(ids: impl Iterator<Item = &'a str>) -> u64 {
    let prefix = format!("O-{}-", utc_date());
    ids.filter_map(|id| {
        let suffix = id.strip_prefix(prefix.as_str())?;
        let sequence = match suffix.split_once('-') {
            Some((sequence, tag)) => {
                if tag.len() != 6
                    || !tag
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                {
                    return None;
                }
                sequence
            }
            None => suffix,
        };
        if sequence.is_empty() || !sequence.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        sequence.parse::<u64>().ok()
    })
    .max()
    .unwrap_or(0)
}

/// `YYYYMMDD` of the current UTC day.
fn utc_date() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let z = i64::try_from(secs / 86_400).unwrap_or(0) + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!("{year:04}{month:02}{day:02}")
}

pub type Commands = Arc<Mutex<Registry>>;

fn registry(commands: &Commands) -> std::sync::MutexGuard<'_, Registry> {
    commands.lock().unwrap_or_else(|e| e.into_inner())
}

/// Key under which a `command_id` is stored (UUIDs compare case-insensitively).
pub fn command_key(command_id: &str) -> String {
    command_id.to_ascii_lowercase()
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
    /// What to do if NautilusTrader refuses a stop because its trigger is in the market. Not applied to a
    /// `local` order.
    pub stop_in_market: StopInMarket,
    /// `local`: the order goes to NautilusTrader's `OrderEmulator` instead of the risk engine.
    pub custody: Custody,
    /// The command is not started once the host clock is past it; `None` never expires.
    pub expires_at: Option<u64>,
    /// Idempotency table; the node thread releases the reservation if the order cannot be handed over.
    pub commands: Commands,
}

/// A validated cancel handed to the node thread.
#[derive(Debug, Clone)]
pub struct CancelSpec {
    pub command_id: String,
    pub client_order_id: String,
    pub account: AccountDef,
    pub commands: Commands,
}

/// A `close_position` the server reserved and handed to the node thread. The node thread finds the position in
/// NautilusTrader's cache and either answers `error` or submits the closing order.
#[derive(Debug, Clone)]
pub struct CloseSpec {
    pub command_id: String,
    pub client_order_id: String,
    pub account: AccountDef,
    pub position_id: String,
    /// The command is not started once the host clock is past it; `None` never expires.
    pub expires_at: Option<u64>,
    pub commands: Commands,
}

/// A `panic_close` the server reserved and handed to the node thread, with the accounts it listed (all known).
#[derive(Debug, Clone)]
pub struct PanicSpec {
    pub command_id: String,
    pub accounts: Vec<AccountDef>,
    /// The command is not started once the host clock is past it; `None` never expires.
    pub expires_at: Option<u64>,
    pub commands: Commands,
}

/// A validated modify handed to the node thread. At least one of the values is present.
#[derive(Debug, Clone)]
pub struct ModifySpec {
    pub command_id: String,
    pub client_order_id: String,
    pub account: AccountDef,
    pub quantity: Option<Quantity>,
    pub price: Option<Price>,
    pub trigger_price: Option<Price>,
    /// What to do if NautilusTrader refuses this modify because the new trigger is in the market.
    pub stop_in_market: StopInMarket,
    /// The command is not started once the host clock is past it; `None` never expires.
    pub expires_at: Option<u64>,
    pub commands: Commands,
}

/// Validates the account's configured or resolved OMS, never a cTrader placeholder.
pub fn check_settings_oms(
    oms: Oms,
    settings: tickbrew_proto::AccountSettings,
) -> Result<(), (ErrorCode, String)> {
    if oms == Oms::Netting
        && settings.position_mode == tickbrew_proto::settings::PositionMode::Netting
    {
        return Err((
            ErrorCode::UnsupportedSetting,
            "position_mode: the account is netting natively".into(),
        ));
    }
    if oms == Oms::Netting && settings.authority == Authority::Own {
        return Err((
            ErrorCode::UnsupportedSetting,
            "authority: the venue merges every order into one position".into(),
        ));
    }
    Ok(())
}

/// All nonterminal algorithm orders, including locally emulated orders without an account id.
/// `orders_open` excludes emulated orders; the complete cache query includes them.
pub fn netting_open_orders(cache: &nautilus_common::cache::Cache, account: &AccountDef) -> usize {
    cache
        .orders(None, None, None, None, None)
        .iter()
        .filter(|order| {
            !order.is_closed()
                && order
                    .exec_algorithm_id()
                    .is_some_and(|id| id.as_str() == NETTING_ALGORITHM_ID)
                && order.instrument_id().venue == Venue::new(&account.venue)
        })
        .count()
}

fn check_raw_settings(
    cache: &nautilus_common::cache::Cache,
    account: &AccountDef,
    settings: tickbrew_proto::AccountSettings,
    intents: usize,
) -> Result<(), (ErrorCode, String)> {
    if settings.position_mode == tickbrew_proto::settings::PositionMode::Raw {
        let count = netting_open_orders(cache, account);
        if count + intents != 0 {
            return Err((
                ErrorCode::InvalidState,
                format!(
                    "position_mode: {count} open TICKBREW-NETTING orders, {intents} intents in progress"
                ),
            ));
        }
    }
    Ok(())
}

/// A change of `authority` is refused while a panic close acts on the account, and under `netting` while a
/// position that is not TickBrew's is open: it would enter or leave a virtual position without a trade.
fn check_authority_change(
    account: &str,
    current: tickbrew_proto::AccountSettings,
    candidate: tickbrew_proto::AccountSettings,
    members: &[(EngineMessage, bool)],
    panic_accounts: &[String],
) -> Result<(), (ErrorCode, String)> {
    use tickbrew_proto::settings::PositionMode;
    if current.authority == candidate.authority {
        return Ok(());
    }
    if panic_accounts.iter().any(|a| a == account) {
        return Err((
            ErrorCode::InvalidState,
            format!("authority: a panic close is in progress on {account}"),
        ));
    }
    let others = members.iter().filter(|(_, owned)| !owned).count();
    if current.position_mode == PositionMode::Netting
        && candidate.position_mode == PositionMode::Netting
        && others != 0
    {
        return Err((
            ErrorCode::InvalidState,
            format!("authority: {others} open positions not opened by TickBrew under netting"),
        ));
    }
    Ok(())
}

type PendingSettings = Option<(String, tickbrew_proto::AccountSettings)>;

#[allow(clippy::too_many_arguments)]
fn prepare_settings(
    pending: &mut PendingSettings,
    stopping: bool,
    accounts: &[AccountDef],
    current: &std::collections::BTreeMap<String, tickbrew_proto::AccountSettings>,
    cache: &nautilus_common::cache::Cache,
    virtuals: &crate::virtual_position::Tracker,
    commands: &Commands,
    panic_accounts: &[String],
    account: String,
    candidate: tickbrew_proto::AccountSettings,
    reply: oneshot::Sender<Result<(), (ErrorCode, String)>>,
) {
    *pending = None;
    if stopping {
        return;
    }
    let def = accounts
        .iter()
        .find(|a| a.name == account)
        .expect("validated account");
    let result = check_settings_oms(def.oms, candidate)
        .and_then(|()| {
            let members = virtual_members(cache, def, commands);
            check_authority_change(
                &account,
                current[&account],
                candidate,
                &members,
                panic_accounts,
            )?;
            virtuals.check_switch(&account, candidate, &members)
        })
        .and_then(|()| {
            if current[&account].position_mode == tickbrew_proto::settings::PositionMode::Netting {
                check_raw_settings(
                    cache,
                    def,
                    candidate,
                    registry(commands)
                        .active_intents
                        .get(&account)
                        .copied()
                        .unwrap_or(0),
                )
            } else {
                Ok(())
            }
        });
    if result.is_ok() {
        *pending = Some((account, candidate));
    }
    let _ = reply.send(result);
}

pub(crate) fn finish_settings(
    pending: &mut PendingSettings,
    committed: Option<EngineMessage>,
    reply: oneshot::Sender<()>,
    out: &Output,
    apply: impl FnOnce(String, tickbrew_proto::AccountSettings),
) {
    let candidate = pending.take();
    match committed {
        None => {
            let _ = reply.send(());
        }
        Some(message) => {
            if let Some((account, candidate)) = candidate {
                apply(account, candidate);
                let _ = out.deliver_acknowledged(message, reply);
            }
        }
    }
}

/// Commands accepted by the node thread.
#[derive(Debug)]
pub enum NodeCommand {
    PrepareSettings {
        account: String,
        candidate: tickbrew_proto::AccountSettings,
        reply: oneshot::Sender<Result<(), (ErrorCode, String)>>,
    },
    FinishSettings {
        committed: Option<EngineMessage>,
        reply: oneshot::Sender<()>,
    },
    Submit(SubmitSpec),
    Cancel(CancelSpec),
    CancelExternal(CancelSpec),
    Modify(ModifySpec),
    ClosePosition(CloseSpec),
    PanicClose(PanicSpec),
    /// Passes a barrier through the node's command and output queues for a connecting client before replay.
    ReplayBarrier {
        reply: oneshot::Sender<()>,
    },
    /// Answers what the engine knows of a submit, close or keep command, ordered with commands and output.
    QueryCommand {
        command_id: String,
        account: String,
    },
    /// Stop the node cleanly (state saved, cache database closed), then end the thread.
    Shutdown,
}

/// Parses a decimal into a NautilusTrader price. Callers normalize it to the instrument's precision first.
pub fn parse_price(s: &str) -> Result<Price, String> {
    Price::from_str(s)
}

/// Parses a wire decimal into a NautilusTrader quantity.
pub fn parse_quantity(s: &str) -> Result<Quantity, String> {
    Quantity::from_str(s)
}

/// A cTrader entry and its credentials, loaded by the engine before anything else.
pub struct CtraderStart {
    pub config: CtraderConfig,
    pub credentials: Credentials,
}

/// A connected cTrader account, kept for the life of the node.
struct CtraderRuntime {
    catch_up: Arc<tickbrew_ctrader_adapter::SharedCatchUp>,
    catch_up_symbols: HashMap<i64, InstrumentId>,
    account: AccountDef,
    session: Session,
    instruments: Arc<SharedInstruments>,
    currency: String,
    trader_login: Option<i64>,
}

/// Connects the account's session (demo guard included), resolves its OMS and currency and loads its
/// instruments, then builds the two client configurations. Every failure is an engine startup error naming the
/// account and never carrying a secret.
async fn connect_ctrader(
    start: CtraderStart,
    account: AccountDef,
) -> anyhow::Result<(
    CtraderRuntime,
    CtraderDataClientConfig,
    CtraderExecutionClientConfig,
)> {
    let CtraderStart {
        config,
        credentials,
    } = start;
    let url = config
        .url
        .clone()
        .unwrap_or_else(|| CTRADER_DEFAULT_URL.to_owned());
    let name = account.name.clone();
    let fail = |e: &dyn std::fmt::Display| anyhow::anyhow!("cTrader account {name}: {e}");
    let session = Session::connect(
        SessionConfig::new(url, config.ctid_trader_account_id),
        credentials,
    )
    .await
    .map_err(|e| fail(&e))?;
    let resolved = resolve_account(&session).await.map_err(|e| fail(&e))?;
    let venue = Venue::new(CTRADER_VENUE);
    let client_id = ClientId::new(CTRADER_VENUE);
    let data =
        CtraderDataClientConfig::new(client_id, venue, config.symbols.clone(), session.clone());
    // The symbols resolve now, so an unknown one stops the engine here with its name.
    data.instruments.get().await.map_err(|e| fail(&e))?;
    let exec = CtraderExecutionClientConfig::new(
        client_id,
        AccountId::from(account.nautilus_account().as_str()),
        venue,
        resolved.oms,
        session.clone(),
        data.instruments.clone(),
    );
    let mut account = account;
    account.oms = match resolved.oms {
        OmsType::Netting => Oms::Netting,
        _ => Oms::Hedging,
    };
    exec.catch_up.attach_node();
    let catch_up_symbols = data
        .instruments
        .get()
        .await?
        .iter()
        .map(|l| (l.symbol_id, l.instrument.id()))
        .collect();
    let runtime = CtraderRuntime {
        catch_up: Arc::clone(&exec.catch_up),
        catch_up_symbols,
        account,
        session,
        instruments: data.instruments.clone(),
        currency: resolved.currency.code.to_string(),
        trader_login: resolved.trader_login,
    };
    Ok((runtime, data, exec))
}

impl CtraderRuntime {
    /// The announcement of the account: its name parts and instruments as the venue delivered them
    /// (`docs/protocol-v1.md` section `account_update`).
    async fn announcement(&self) -> anyhow::Result<EngineMessage> {
        let entry = self
            .session
            .account_entry()
            .ok_or_else(|| anyhow::anyhow!("the venue listed no entry for the account"))?;
        let broker = entry
            .broker_title_short
            .filter(|b| !b.is_empty())
            .ok_or_else(|| anyhow::anyhow!("the venue reports no brokerTitleShort"))?;
        let number = entry
            .trader_login
            .or(self.trader_login)
            .ok_or_else(|| anyhow::anyhow!("the venue reports no traderLogin"))?;
        let environment = if entry.is_live == Some(true) {
            "live"
        } else {
            "demo"
        };
        let loaded = self.instruments.get().await?;
        let instruments = loaded
            .iter()
            .map(|l| {
                let i = &l.instrument;
                InstrumentInfo {
                    symbol: l.catalog.symbol.clone(),
                    kind: l.catalog.kind.to_owned(),
                    tick_size: i.price_increment().to_string(),
                    price_precision: i.price_precision(),
                    size_increment: i.size_increment().to_string(),
                    size_precision: i.size_precision(),
                    quote_currency: i.quote_currency().code.to_string(),
                    lot_size: i.lot_size().map(|q| q.to_string()),
                    description: l.catalog.description.clone(),
                    attributes: l.catalog.attributes.clone(),
                    accounts: vec![self.account.name.clone()],
                }
            })
            .collect();
        Ok(EngineMessage::AccountUpdate {
            account: AccountInfo {
                account: self.account.name.clone(),
                adapter: CTRADER_ADAPTER.into(),
                broker,
                environment: environment.into(),
                number: number.to_string(),
                oms: match self.account.oms {
                    Oms::Netting => "netting",
                    Oms::Hedging => "hedging",
                }
                .into(),
                currency: self.currency.clone(),
            },
            instruments,
        })
    }

    /// Asks NautilusTrader's data engine for every quote of the account's instruments: the data client turns it
    /// into the venue's spot subscription.
    async fn subscribe_quotes(&self) -> anyhow::Result<()> {
        let ids: Vec<InstrumentId> = self
            .instruments
            .get()
            .await?
            .iter()
            .map(|l| l.instrument.id())
            .collect();
        if ids.is_empty() {
            return Ok(());
        }
        let command = SubscribeQuotes::new(
            ids,
            Some(ClientId::new(&self.account.venue)),
            Some(Venue::new(&self.account.venue)),
            UUID4::new(),
            UnixNanos::from(now_ns()),
            None,
            None,
        );
        msgbus::send_data_command(
            MessagingSwitchboard::data_engine_execute(),
            DataCommand::Subscribe(SubscribeCommand::Quotes(command)),
        );
        Ok(())
    }
}

/// Configuration of the node thread.
pub struct NodeConfig {
    pub settings: std::collections::BTreeMap<String, tickbrew_proto::AccountSettings>,
    pub config: EngineConfig,
    /// The cTrader accounts of `config.ctrader` with their loaded credentials, in the same order.
    pub ctrader: Vec<CtraderStart>,
    /// One series per instrument, in the order of `config.instruments`.
    pub sources: Vec<QuoteSource>,
    pub interval: Duration,
}

struct OrderMeta {
    command_id: String,
    client_order_id: String,
    account: String,
    symbol: String,
    /// The table the server answers cancels and modifies from; updated as order events are sent.
    commands: Commands,
    order_type: OrderType,
    /// What to do if NautilusTrader refuses this order's submit because its trigger is in the market.
    stop_in_market: StopInMarket,
    /// The order was submitted with local custody: `stop_in_market` conversions never apply to it.
    local: bool,
    /// The `stop_in_market` of each modify handed to NautilusTrader, by the modify's `command_id`.
    modify_policy: RefCell<HashMap<String, StopInMarket>>,
    /// Where the order stands in its conversion to a market order (at most one per order).
    conversion: RefCell<Conversion>,
    /// Only a `stop_limit` order has a `triggered` event of its own (see [`triggered_from_history`]).
    stop_limit: bool,
    /// `triggered` was already sent for this order.
    triggered_sent: Cell<bool>,
    /// The order reached a terminal event: nothing more will be sent for it.
    closed: Cell<bool>,
    /// How many events of the order's history were already handled (the highest handled position plus one).
    handled: Cell<usize>,
    /// Cached target at restart; the common close classifier decides whether it is a close.
    restored_position: Option<(String, OrderSide)>,
}

/// Where an order stands in its conversion to a market order. An order is converted at most once.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
enum Conversion {
    /// Not converted.
    #[default]
    None,
    /// A conversion job is queued; the order's events are not looked at for another one. `cause` and `submit`
    /// are the job's, so a panic close can say what it aborted.
    Queued { cause: String, submit: bool },
    /// `cancel_first`: the engine's cancel is in flight and the stop's terminal event is awaited. `cause` is the
    /// converted modify.
    Waiting { cause: String },
    /// `cancel_first`: the stop was canceled and its market step is queued but has not run. A panic close
    /// must still see and abort it before it can submit a market order.
    MarketQueued { cause: String },
    /// The conversion has no further step to wait for.
    Done,
    /// A panic close (CLX) began on the account while the conversion was in progress and ended it (its
    /// `conversion` line said `aborted`, reason `panic_close`): whatever step is still queued for it submits no
    /// market order.
    PanicAborted,
}

/// A step of a conversion. It is queued from the order-event callback and run by the driver, because the
/// callback holds the order cache and must not submit or cancel orders itself.
#[derive(Debug)]
enum Job {
    /// NautilusTrader refused the stop because its trigger is in the market, and the order's choice is `market`.
    /// `submit` is the rejected `submit_order`; otherwise `cause` is the rejected `modify_order`.
    Start {
        order: ClientOrderId,
        cause: String,
        submit: bool,
    },
    /// The `cancel_first` stop was canceled: the market order for what was left follows.
    Canceled {
        order: ClientOrderId,
        cause: String,
        leaves: Option<String>,
    },
    /// The `cancel_first` stop ended some other way, or its cancel was rejected: no market order.
    Abort {
        order: ClientOrderId,
        cause: String,
        reason: String,
    },
}

/// Whether `reason` is NautilusTrader 0.69's rejection of a `stop` or `stop_limit` **submit** whose trigger is in
/// the market (`matching_engine/mod.rs`, `in_market_rejection`):
/// `"STOP_MARKET BUY order stop px of 100.25 was in the market: bid=100.00, ask=100.25, but rejected because of
/// configuration"`.
pub fn is_in_market_submit_rejection(reason: &str) -> bool {
    is_stop_text(reason)
        && reason.contains(" order stop px of ")
        && reason.contains(" was in the market: bid=")
        && reason.ends_with(", but rejected because of configuration")
}

/// Whether `reason` is NautilusTrader 0.69's `modify_rejected` of a `stop` or `stop_limit` whose new trigger is
/// in the market (`update_stop_market_order`, `update_stop_limit_order`):
/// `"STOP_MARKET SELL order new stop px of 100.00 was in the market: bid=100.00, ask=100.25"`.
pub fn is_in_market_modify_rejection(reason: &str) -> bool {
    is_stop_text(reason)
        && reason.contains(" order new stop px of ")
        && reason.contains(" was in the market: bid=")
}

/// The text names the order type of a stop or stop-limit (`STOP_MARKET`, `STOP_LIMIT`).
fn is_stop_text(reason: &str) -> bool {
    reason.starts_with("STOP_MARKET ") || reason.starts_with("STOP_LIMIT ")
}

/// The conversion step an order event brings about, if any, and the bookkeeping that follows from it. `msg` is
/// the event as it was sent. Only NautilusTrader's own answer starts a conversion, and only for an order whose
/// choice (the submit's, or the modify's) is `market`.
fn conversion_job(msg: &EngineMessage, meta: &OrderMeta) -> Option<Job> {
    let EngineMessage::OrderEvent {
        event,
        status,
        reason,
        cause_command_id,
        leaves_qty,
        ..
    } = msg
    else {
        return None;
    };
    if meta.local {
        return None;
    }
    let order = ClientOrderId::from(meta.client_order_id.as_str());
    let state = meta.conversion.borrow().clone();
    match state {
        Conversion::Done
        | Conversion::Queued { .. }
        | Conversion::MarketQueued { .. }
        | Conversion::PanicAborted => None,
        Conversion::Waiting { cause } => {
            let job = match event {
                OrderEventKind::Canceled => Job::Canceled {
                    order,
                    cause,
                    leaves: leaves_qty.clone(),
                },
                OrderEventKind::CancelRejected => Job::Abort {
                    order,
                    cause,
                    reason: format!("cancel_rejected: {}", reason.as_deref().unwrap_or_default()),
                },
                OrderEventKind::Filled => Job::Abort {
                    order,
                    cause,
                    reason: "stop_filled".into(),
                },
                _ if matches!(
                    status,
                    WireStatus::Denied | WireStatus::Rejected | WireStatus::Expired
                ) =>
                {
                    Job::Abort {
                        order,
                        cause,
                        reason: format!("stop_{}", status_name(*status)),
                    }
                }
                _ => return None,
            };
            *meta.conversion.borrow_mut() = match &job {
                Job::Canceled { cause, .. } => Conversion::MarketQueued {
                    cause: cause.clone(),
                },
                _ => Conversion::Done,
            };
            Some(job)
        }
        Conversion::None => {
            if !matches!(meta.order_type, OrderType::Stop | OrderType::StopLimit) {
                return None;
            }
            let reason = reason.as_deref()?;
            let (cause, submit) = match event {
                OrderEventKind::Rejected
                    if meta.stop_in_market == StopInMarket::Market
                        && is_in_market_submit_rejection(reason) =>
                {
                    (meta.command_id.clone(), true)
                }
                OrderEventKind::ModifyRejected if is_in_market_modify_rejection(reason) => {
                    let cause = cause_command_id.clone()?;
                    let choice = meta.modify_policy.borrow().get(&cause).copied();
                    if choice != Some(StopInMarket::Market) {
                        return None;
                    }
                    (cause, false)
                }
                _ => return None,
            };
            // Atomic with the server's reservation of a client cancel or modify (both under the registry
            // lock): a client cancel already in flight stops the conversion (the modify stays rejected and
            // no `conversion` line follows); otherwise the stop is `converting` and refuses further ones.
            if let Some(record) = registry(&meta.commands)
                .orders
                .get_mut(&meta.client_order_id)
            {
                if record.cancel.is_some() {
                    return None;
                }
                record.converting = true;
            }
            *meta.conversion.borrow_mut() = Conversion::Queued {
                cause: cause.clone(),
                submit,
            };
            Some(Job::Start {
                order,
                cause,
                submit,
            })
        }
    }
}

/// The wire name of an order status, for a reason text.
fn status_name(status: WireStatus) -> String {
    serde_json::to_value(status)
        .ok()
        .and_then(|v| v.as_str().map(str::to_owned))
        .unwrap_or_default()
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
        account_id: AccountId::from(account.nautilus_account().as_str()),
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
fn order_as_of(history: &[&OrderEventAny], position: usize) -> Result<OrderAny, String> {
    // The emulator replaces a released order with a transformed one whose history is the old events followed by
    // the transformed order's own `OrderInitialized`: only the first one starts the order.
    let replay = history[..=position]
        .iter()
        .enumerate()
        .filter(|(i, e)| *i == 0 || !matches!(e, OrderEventAny::Initialized(_)))
        .map(|(_, e)| (*e).clone())
        .collect();
    OrderAny::from_events(replay)
        // These events were all applied to the cached order by NautilusTrader, in this order.
        .map_err(|e| format!("an order's own applied events do not replay: {e}"))
}

/// NautilusTrader's order status as the protocol's `status`; the statuses of an order that is not yet (or no
/// longer) NautilusTrader's to report have no wire name.
fn wire_status(status: OrderStatus) -> Result<WireStatus, String> {
    Ok(match status {
        OrderStatus::Submitted => WireStatus::Submitted,
        OrderStatus::Accepted => WireStatus::Accepted,
        OrderStatus::Triggered => WireStatus::Triggered,
        OrderStatus::PendingUpdate => WireStatus::PendingUpdate,
        OrderStatus::PendingCancel => WireStatus::PendingCancel,
        OrderStatus::PartiallyFilled => WireStatus::PartiallyFilled,
        OrderStatus::Filled => WireStatus::Filled,
        OrderStatus::Canceled => WireStatus::Canceled,
        OrderStatus::Expired => WireStatus::Expired,
        OrderStatus::Denied => WireStatus::Denied,
        OrderStatus::Rejected => WireStatus::Rejected,
        OrderStatus::Emulated => WireStatus::Emulated,
        OrderStatus::Released => WireStatus::Released,
        other => return Err(format!("order status {other:?} has no protocol name")),
    })
}

/// The wire message of the order event at `history[position]`, with the order's values as of that event, and
/// the bookkeeping that follows from sending it: `triggered` and terminal markers, and the cancel or modify
/// command the event answers (see [`OrderMeta::settle`]).
fn report(
    history: &[&OrderEventAny],
    position: usize,
    meta: &OrderMeta,
) -> Result<Option<EngineMessage>, String> {
    let event = history[position];
    let order = order_as_of(history, position)?;
    let Some(mut msg) = translate(event, &order, meta)? else {
        return Ok(None);
    };
    if let EngineMessage::OrderEvent {
        event: kind,
        status,
        cause_command_id,
        ..
    } = &mut msg
    {
        if *kind == OrderEventKind::Triggered {
            meta.triggered_sent.set(true);
        }
        let terminal = matches!(
            status,
            WireStatus::Filled
                | WireStatus::Denied
                | WireStatus::Rejected
                | WireStatus::Canceled
                | WireStatus::Expired
        );
        if terminal {
            meta.closed.set(true);
        }
        *cause_command_id = meta.settle(*kind, terminal);
    }
    Ok(Some(msg))
}

impl OrderMeta {
    fn new(
        command_id: &str,
        client_order_id: &str,
        commands: &Commands,
        account: &str,
        symbol: &str,
        order_type: OrderType,
        stop_in_market: StopInMarket,
    ) -> Self {
        Self {
            command_id: command_id.to_owned(),
            client_order_id: client_order_id.to_owned(),
            account: account.to_owned(),
            symbol: symbol.to_owned(),
            commands: Arc::clone(commands),
            order_type,
            stop_in_market,
            local: false,
            modify_policy: RefCell::default(),
            conversion: RefCell::default(),
            stop_limit: order_type == OrderType::StopLimit,
            triggered_sent: Cell::new(false),
            closed: Cell::new(false),
            handled: Cell::new(0),
            restored_position: None,
        }
    }

    /// The order was submitted with local custody: NautilusTrader's `OrderEmulator` holds it, and its stop-limit
    /// trigger is the emulator's (released as a limit order), never the sandbox's, so it is not watched for
    /// `triggered`.
    fn held_locally(mut self) -> Self {
        self.local = true;
        self.stop_limit = false;
        self
    }

    /// Updates the shared order record for an event about to be sent and returns the cancel or modify command
    /// the event answers: `pending_cancel`, `cancel_rejected` and a `canceled` carry the order's cancel in
    /// flight, `pending_update`, `updated` and `modify_rejected` its modify. A terminal event closes the order
    /// and ends whatever was in flight for it.
    fn settle(&self, kind: OrderEventKind, terminal: bool) -> Option<String> {
        let mut registry = registry(&self.commands);
        let record = registry.orders.get_mut(&self.client_order_id)?;
        let cause = match kind {
            // The cancel of a conversion is the engine's own: it answers no client command.
            OrderEventKind::CancelRejected if record.converting => {
                // The stop stays open: a rejected engine cancel (non-terminal) ends the conversion
                // attempt, so clients may cancel or modify the live stop again.
                if !terminal {
                    record.converting = false;
                }
                None
            }
            OrderEventKind::PendingCancel | OrderEventKind::Canceled if record.converting => None,
            OrderEventKind::PendingCancel => record.cancel.clone(),
            OrderEventKind::CancelRejected | OrderEventKind::Canceled => record.cancel.take(),
            OrderEventKind::PendingUpdate => record.modify.clone(),
            OrderEventKind::Updated | OrderEventKind::ModifyRejected => record.modify.take(),
            _ => None,
        };
        if terminal {
            record.closed = true;
            record.cancel = None;
            record.modify = None;
            record.converting = false;
        }
        cause
    }
}

/// Translates a NautilusTrader order event; `None` for events the protocol does not carry. `order` is the
/// order as of that event (see [`order_as_of`]): its cumulative quantity and average price are what the wire
/// carries, and it decides whether a fill leaves the order partially filled.
fn translate(
    event: &OrderEventAny,
    order: &OrderAny,
    meta: &OrderMeta,
) -> Result<Option<EngineMessage>, String> {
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
        OrderEventAny::PendingUpdate(e) => (
            OrderEventKind::PendingUpdate,
            e.venue_order_id.map(|v| v.to_string()),
            None,
            e.ts_event,
            e.ts_init,
        ),
        OrderEventAny::PendingCancel(e) => (
            OrderEventKind::PendingCancel,
            e.venue_order_id.map(|v| v.to_string()),
            None,
            e.ts_event,
            e.ts_init,
        ),
        OrderEventAny::Updated(e) => (
            OrderEventKind::Updated,
            e.venue_order_id.map(|v| v.to_string()),
            None,
            e.ts_event,
            e.ts_init,
        ),
        // A modify the risk engine denied is, for the caller, a modify NautilusTrader refused.
        OrderEventAny::ModifyRejected(e) => (
            OrderEventKind::ModifyRejected,
            e.venue_order_id.map(|v| v.to_string()),
            Some(e.reason.to_string()),
            e.ts_event,
            e.ts_init,
        ),
        OrderEventAny::ModifyDenied(e) => (
            OrderEventKind::ModifyRejected,
            e.venue_order_id.map(|v| v.to_string()),
            Some(e.reason.to_string()),
            e.ts_event,
            e.ts_init,
        ),
        OrderEventAny::CancelRejected(e) => (
            OrderEventKind::CancelRejected,
            e.venue_order_id.map(|v| v.to_string()),
            Some(e.reason.to_string()),
            e.ts_event,
            e.ts_init,
        ),
        OrderEventAny::CancelDenied(e) => (
            OrderEventKind::CancelRejected,
            e.venue_order_id.map(|v| v.to_string()),
            Some(e.reason.to_string()),
            e.ts_event,
            e.ts_init,
        ),
        OrderEventAny::Emulated(e) => (OrderEventKind::Emulated, None, None, e.ts_event, e.ts_init),
        OrderEventAny::Released(e) => (OrderEventKind::Released, None, None, e.ts_event, e.ts_init),
        _ => return Ok(None),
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
        OrderEventKind::Emulated => WireStatus::Emulated,
        OrderEventKind::Released => WireStatus::Released,
        // The order's own status as of the event: a rejection restores the status from before the pending one.
        OrderEventKind::PendingUpdate
        | OrderEventKind::PendingCancel
        | OrderEventKind::Updated
        | OrderEventKind::ModifyRejected
        | OrderEventKind::CancelRejected => wire_status(order.status())?,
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
        order.avg_px().map(average),
    );
    let (quantity, price, trigger_price) = match event {
        OrderEventAny::Updated(e) => (
            Some(e.quantity.to_string()),
            e.price.map(|p| p.to_string()),
            e.trigger_price.map(|p| p.to_string()),
        ),
        _ => (None, None, None),
    };
    Ok(Some(EngineMessage::OrderEvent {
        event: kind,
        status,
        command_id: meta.command_id.clone(),
        // Filled in by `report`, which knows the order's commands in flight.
        cause_command_id: None,
        quantity,
        price,
        trigger_price,
        account: meta.account.clone(),
        symbol: meta.symbol.clone(),
        client_order_id: event.client_order_id().to_string(),
        venue_order_id,
        last_px,
        last_qty,
        trade_id,
        position_id,
        closes_position: closing_position(order, meta),
        filled_qty,
        leaves_qty,
        avg_px,
        reason,
        custody: custody_as_of(order),
        ts_event: ts_event.as_u64(),
        ts_init: ts_init.as_u64(),
    }))
}

fn closing_position(order: &OrderAny, meta: &OrderMeta) -> Option<String> {
    registry(&meta.commands)
        .orders
        .get(&order.client_order_id().to_string())
        .and_then(|record| record.closes_position.clone())
        .or_else(|| parse_order_tags(order).and_then(|tags| tags.closes_position))
        .or_else(|| {
            let (id, side) = meta.restored_position.as_ref()?;
            let tags = parse_order_tags(order)?;
            (restored_intent_identity(order, &tags).is_some() && *side != order.order_side())
                .then(|| id.clone())
        })
}

/// Who holds the order as of the last event of `order`'s history: the emulator from its `emulated` event until
/// its `released` one, the venue otherwise. The `released` event itself is already the venue's.
fn custody_as_of(order: &OrderAny) -> Custody {
    let held = order
        .events()
        .iter()
        .rev()
        .find_map(|e| match e {
            OrderEventAny::Emulated(_) => Some(true),
            OrderEventAny::Released(_) => Some(false),
            _ => None,
        })
        .unwrap_or(false);
    if held { Custody::Local } else { Custody::Venue }
}

/// An average price as the wire carries it: not a price on the tick grid, so rounded to at most 9 decimal
/// places with trailing zeros removed. Used by `order_event.avg_px` and `position_event.avg_px_open/close`.
fn average(value: Decimal) -> String {
    value.round_dp(9).normalize().to_string()
}

/// A decimal with `precision` places, as the wire carries prices and money.
fn fixed(value: Decimal, precision: u8) -> String {
    format!("{value:.*}", usize::from(precision))
}

/// The wire message of a NautilusTrader position event, with the values the event itself carries (the cached
/// position may have moved on since); `None` for events the protocol does not carry. The account and the symbol
/// are the TickBrew ones, found through the same account table the order events use.
fn position_message(
    event: &PositionEvent,
    accounts: &[AccountDef],
) -> Result<Option<EngineMessage>, String> {
    let (kind, e_account, instrument, position_id, side, quantity, avg_px_open, avg_px_close) =
        match event {
            PositionEvent::PositionOpened(e) => (
                PositionEventKind::Opened,
                e.account_id,
                e.instrument_id,
                e.position_id,
                e.side,
                e.quantity,
                e.avg_px_open,
                None,
            ),
            PositionEvent::PositionChanged(e) => (
                PositionEventKind::Changed,
                e.account_id,
                e.instrument_id,
                e.position_id,
                e.side,
                e.quantity,
                e.avg_px_open,
                e.avg_px_close,
            ),
            PositionEvent::PositionClosed(e) => (
                PositionEventKind::Closed,
                e.account_id,
                e.instrument_id,
                e.position_id,
                e.side,
                e.quantity,
                e.avg_px_open,
                e.avg_px_close,
            ),
            // A commission adjustment is not a position event of the protocol.
            PositionEvent::PositionAdjusted(_) => return Ok(None),
        };
    let account = accounts
        .iter()
        .find(|a| a.nautilus_account() == e_account.to_string())
        .ok_or_else(|| format!("a position event of unknown account {e_account}"))?;
    let (currency, realized, ts_opened, ts_closed, ts_event, ts_init) = match event {
        PositionEvent::PositionOpened(e) => (
            e.currency,
            e.realized_pnl,
            e.ts_event,
            None,
            e.ts_event,
            e.ts_init,
        ),
        PositionEvent::PositionChanged(e) => (
            e.currency,
            e.realized_pnl,
            e.ts_opened,
            None,
            e.ts_event,
            e.ts_init,
        ),
        PositionEvent::PositionClosed(e) => (
            e.currency,
            e.realized_pnl,
            e.ts_opened,
            e.ts_closed,
            e.ts_event,
            e.ts_init,
        ),
        PositionEvent::PositionAdjusted(_) => unreachable!("returned above"),
    };
    let side = match side {
        PositionSide::Long => WireSide::Long,
        PositionSide::Short => WireSide::Short,
        PositionSide::Flat => WireSide::Flat,
    };
    // The PnL is in the position's cost currency; a missing one is zero in it.
    let (realized_pnl, pnl_currency) = match realized {
        Some(m) => (fixed(m.as_decimal(), m.currency.precision), m.currency),
        None => (fixed(Decimal::ZERO, currency.precision), currency),
    };
    Ok(Some(EngineMessage::PositionEvent {
        // The caller decides it: see `position_owner`.
        owner: Owner::Unknown,
        virtual_id: None,
        event: kind,
        account: account.name.clone(),
        symbol: instrument.symbol.to_string(),
        position_id: position_id.to_string(),
        side,
        quantity: quantity.to_string(),
        avg_px_open: average(avg_px_open),
        venue_avg_px_open: None,
        avg_px_close: avg_px_close.map(average),
        realized_pnl,
        currency: pnl_currency.code.to_string(),
        ts_opened: ts_opened.as_u64(),
        ts_closed: ts_closed.map(|t| t.as_u64()),
        ts_event: ts_event.as_u64(),
        ts_init: ts_init.as_u64(),
    }))
}

type VirtualTracker = Rc<RefCell<crate::virtual_position::Tracker>>;
type StartupPositions = Rc<RefCell<Option<Vec<EngineMessage>>>>;

fn virtual_pnl(
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    id: &str,
    price: Decimal,
) -> Option<Decimal> {
    let result = (|| {
        let cache = cache.try_borrow().map_err(|e| e.to_string())?;
        let position = cache
            .position(&PositionId::from(id))
            .ok_or_else(|| format!("missing position {id}"))?;
        let price = Price::from_str(&price.to_string()).map_err(|e| e.to_string())?;
        position
            .try_unrealized_pnl(price)
            .map(|m| m.as_decimal())
            .map_err(|e| e.to_string())
    })();
    match result {
        Ok(pnl) => Some(pnl),
        Err(e) => {
            eprintln!("tickbrew-engine: unrealized PnL for {id}: {e}");
            None
        }
    }
}

/// Open cache positions used as virtual-tracker inputs and, at startup, to retain restored open positions
/// that produced no startup `position_event`.
fn virtual_members(
    cache: &nautilus_common::cache::Cache,
    account: &AccountDef,
    commands: &Commands,
) -> Vec<(EngineMessage, bool)> {
    let id = AccountId::from(account.nautilus_account().as_str());
    cache
        .positions_open(None, None, None, Some(&id), None)
        .into_iter()
        .map(|p| {
            let currency = p.realized_pnl.map_or(p.settlement_currency, |m| m.currency);
            let owner = position_owner(
                commands,
                &account.name,
                p.id.as_str(),
                p.ts_opened.as_u64(),
                p.strategy_id,
            );
            (
                EngineMessage::PositionEvent {
                    owner,
                    event: PositionEventKind::Opened,
                    account: account.name.clone(),
                    symbol: p.instrument_id.symbol.to_string(),
                    position_id: p.id.to_string(),
                    virtual_id: None,
                    side: match p.side {
                        PositionSide::Long => WireSide::Long,
                        PositionSide::Short => WireSide::Short,
                        PositionSide::Flat => WireSide::Flat,
                    },
                    quantity: p.quantity.to_string(),
                    avg_px_open: average(p.avg_px_open),
                    venue_avg_px_open: registry(commands)
                        .ownership
                        .labels
                        .get(&account.name)
                        .and_then(|venue| venue.venue_avg_px_open(&p.id)),
                    avg_px_close: p.avg_px_close.map(average),
                    realized_pnl: fixed(
                        p.realized_pnl.map_or(Decimal::ZERO, |m| m.as_decimal()),
                        currency.precision,
                    ),
                    currency: currency.code.to_string(),
                    ts_opened: p.ts_opened.as_u64(),
                    ts_closed: None,
                    ts_event: p.ts_last.as_u64(),
                    ts_init: p.ts_init.as_u64(),
                },
                owner == Owner::Tickbrew,
            )
        })
        .collect()
}

fn virtual_quote(
    tracker: &VirtualTracker,
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    account: &str,
    quote: &QuoteTick,
    out: &Output,
    node_start: tokio::time::Instant,
    changed: &tokio::sync::Notify,
) -> Result<(), String> {
    let mut tracker = tracker
        .try_borrow_mut()
        .map_err(|_| "virtual positions are borrowed during a quote".to_string())?;
    let previous = tracker.next_deadline();
    let lines = tracker.quote(
        account,
        quote.instrument_id.symbol.as_str(),
        quote.bid_price.as_decimal(),
        quote.ask_price.as_decimal(),
        quote.ts_event.as_u64(),
        node_start.elapsed().as_nanos() as u64,
        &mut |id, px| virtual_pnl(cache, id, px),
    );
    let next = tracker.next_deadline();
    drop(tracker);
    if next.is_some_and(|end| previous.is_none_or(|old| end < old)) {
        changed.notify_one();
    }
    for line in lines {
        let _ = out.send(line);
    }
    Ok(())
}

/// The wire message of a NautilusTrader account state: the account's total in its base currency (the first
/// balance when the account has none). `None` when the state carries no balance. Nothing is computed.
fn balance_message(
    state: &AccountState,
    accounts: &[AccountDef],
) -> Result<Option<EngineMessage>, String> {
    let account = accounts
        .iter()
        .find(|a| a.nautilus_account() == state.account_id.to_string())
        .ok_or_else(|| format!("an account state of unknown account {}", state.account_id))?;
    let balance = state
        .base_currency
        .and_then(|base| state.balances.iter().find(|b| b.currency == base))
        .or_else(|| state.balances.first());
    Ok(balance.map(|b| EngineMessage::AccountBalance {
        account: account.name.clone(),
        currency: b.currency.code.to_string(),
        balance: fixed(b.total.as_decimal(), b.currency.precision),
        ts_event: state.ts_event.as_u64(),
    }))
}

/// Metadata attached to a node-emitted `Error` so `Shared::forward_report` remembers which account
/// and command kind were refused.
#[derive(Debug, Clone)]
pub struct RefusalMeta {
    /// Every account the refused command named: a `panic_close` names several.
    pub accounts: Vec<String>,
    pub kind: CommandKind,
}

/// Node-side facts gathered for a `query_command`, evaluated in order with commands and forwarded
/// through `node.output` so `Shared::forward_report` combines them with remembered state and sends
/// the answer whole without interleaving live lines.
#[derive(Debug)]
pub struct QueryAnswer {
    pub command_id: String,
    pub account: String,
    pub is_market_query: bool,
    /// Known in `registry.commands` for `account` as a kind other than submit, close or keep.
    pub wrong_kind: bool,
    /// Known in `registry.commands` as belonging to another account.
    pub other_account: bool,
    /// Reserved in `registry.commands` as a submit, close or keep for `account`.
    pub reserved_for_account: bool,
    /// An active intent leg, an active conversion (`Queued`/`Waiting`/`MarketQueued`), or an order
    /// of the command that has not ended.
    pub in_progress: bool,
    /// Authoritative snapshots from NautilusTrader's cache (closed ones and `<id>.m` included).
    pub snapshots: Vec<EngineMessage>,
    /// `client_order_id`s of closed orders in `snapshots`.
    pub closed_orders: Vec<String>,
    /// True when a cached leg records `tickbrew.legs=N` and fewer than `N` legs exist in the cache.
    pub missing_plan_legs: bool,
    /// Latest `ts_event` among cached orders of the command, used if a restart `netting_status` is emitted.
    pub last_ts_event: u64,
}

/// Items flowing from the node thread to `Shared::forward_report` in strict FIFO order.
#[derive(Debug)]
pub enum NodeEvent {
    Report(Box<NodeReport>),
    Refusal {
        message: Box<EngineMessage>,
        meta: RefusalMeta,
    },
    Query(Box<QueryAnswer>),
}

impl From<NodeReport> for NodeEvent {
    fn from(report: NodeReport) -> Self {
        Self::Report(Box::new(report))
    }
}

/// An event and its authoritative snapshot travel as one item, so reconnect cannot split them.
#[derive(Debug)]
pub struct NodeReport {
    pub message: EngineMessage,
    pub snapshot: Option<EngineMessage>,
    pub acknowledgement: Option<oneshot::Sender<()>>,
}

pub trait ReportView {
    fn parts(&self) -> (&EngineMessage, Option<&EngineMessage>);
}
impl ReportView for EngineMessage {
    fn parts(&self) -> (&EngineMessage, Option<&EngineMessage>) {
        (self, None)
    }
}
impl ReportView for NodeReport {
    fn parts(&self) -> (&EngineMessage, Option<&EngineMessage>) {
        (&self.message, self.snapshot.as_ref())
    }
}

#[derive(Clone)]
pub enum Output {
    Node(mpsc::UnboundedSender<NodeEvent>),
    #[cfg(test)]
    Test(mpsc::UnboundedSender<EngineMessage>),
}
impl Output {
    fn send(&self, message: EngineMessage) -> Result<(), ()> {
        self.deliver(message, None)
    }
    fn deliver(&self, message: EngineMessage, snapshot: Option<EngineMessage>) -> Result<(), ()> {
        match self {
            Self::Node(tx) => tx
                .send(NodeEvent::Report(Box::new(NodeReport {
                    message,
                    snapshot,
                    acknowledgement: None,
                })))
                .map_err(|_| ()),
            #[cfg(test)]
            Self::Test(tx) => tx.send(message).map_err(|_| ()),
        }
    }
    fn deliver_acknowledged(
        &self,
        message: EngineMessage,
        reply: oneshot::Sender<()>,
    ) -> Result<(), ()> {
        match self {
            Self::Node(tx) => tx
                .send(NodeEvent::Report(Box::new(NodeReport {
                    message,
                    snapshot: None,
                    acknowledgement: Some(reply),
                })))
                .map_err(|_| ()),
            #[cfg(test)]
            Self::Test(_) => panic!("settings acknowledgements require the node report queue"),
        }
    }
    fn refuse(
        &self,
        message: EngineMessage,
        accounts: &[&str],
        kind: CommandKind,
    ) -> Result<(), ()> {
        match self {
            Self::Node(tx) => tx
                .send(NodeEvent::Refusal {
                    message: Box::new(message),
                    meta: RefusalMeta {
                        accounts: accounts.iter().map(|a| (*a).to_owned()).collect(),
                        kind,
                    },
                })
                .map_err(|_| ()),
            #[cfg(test)]
            Self::Test(tx) => tx.send(message).map_err(|_| ()),
        }
    }
    fn query(&self, answer: QueryAnswer) -> Result<(), ()> {
        match self {
            Self::Node(tx) => tx.send(NodeEvent::Query(Box::new(answer))).map_err(|_| ()),
            #[cfg(test)]
            Self::Test(_) => Ok(()),
        }
    }
    fn report(
        &self,
        message: EngineMessage,
        order: &OrderAny,
        meta: &OrderMeta,
    ) -> Result<(), String> {
        let snapshot = order_snapshot(order, meta)?;
        let _ = self.deliver(message, Some(snapshot));
        Ok(())
    }
}

/// Handle to the node thread.
pub struct NodeThread {
    pub commands: mpsc::UnboundedSender<NodeCommand>,
    /// Quotes and translated order events, in emission order.
    pub output: mpsc::UnboundedReceiver<NodeEvent>,
    /// Resolves when the node is running and the first quote is out, or with the startup error.
    pub ready: oneshot::Receiver<Result<(), ReadyError>>,
    /// Resolves if the node run loop ends (normally or with an error).
    pub finished: oneshot::Receiver<Result<(), String>>,
}

/// Spawns the node thread.
pub fn spawn(config: NodeConfig, commands: Commands) -> NodeThread {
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
                    let _ = ready_tx.send(Err(ReadyError::Startup(e.to_string())));
                    return;
                }
            };
            let local = LocalSet::new();
            let result = rt.block_on(local.run_until(run_node(
                config,
                cmd_rx,
                Output::Node(out_tx),
                ready_tx,
                commands,
            )));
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

/// The first invariant failure of the node thread. NautilusTrader's callbacks and the driver task must never
/// carry on after one: it is recorded here and the node is stopped, so [`run_node`] returns it as an error and
/// the engine process exits with a nonzero status. The socket then closes and the Gateway marks the open orders
/// `unknown`, instead of an engine that still answers `ping` while its orders are frozen.
#[derive(Clone)]
struct Fatal {
    message: Rc<RefCell<Option<String>>>,
    handle: nautilus_live::node::LiveNodeHandle,
}

impl Fatal {
    fn raise(&self, message: String) {
        if let Ok(mut slot) = self.message.try_borrow_mut()
            && slot.is_none()
        {
            *slot = Some(message);
        }
        self.handle.stop();
    }

    fn raised(&self) -> bool {
        self.message.try_borrow().map_or(true, |m| m.is_some())
    }

    fn take(&self) -> Option<String> {
        self.message
            .try_borrow_mut()
            .ok()
            .and_then(|mut m| m.take())
    }
}

/// A fault a debug build can be told to inject through `TICKBREW_ENGINE_FAULT`, so tests prove that a failed
/// driver or order-event invariant ends the engine. Release builds compile the lookup out: the variable is
/// never read there, so the faults are unreachable in normal use.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Injected {
    None,
    DriverPanic,
    OrderInvariant,
    IntentBeforeEntry,
}

fn injected_fault() -> Injected {
    #[cfg(debug_assertions)]
    {
        match std::env::var("TICKBREW_ENGINE_FAULT").as_deref() {
            Ok("driver-panic") => return Injected::DriverPanic,
            Ok("order-invariant") => return Injected::OrderInvariant,
            Ok("intent-before-entry") => return Injected::IntentBeforeEntry,
            _ => {}
        }
    }
    Injected::None
}

type Meta = Rc<RefCell<HashMap<ClientOrderId, OrderMeta>>>;
/// Answers the engine's wait for the node: once, by whoever knows first (the driver or the run loop).
#[derive(Debug)]
pub enum ReadyError {
    Configuration(String),
    Startup(String),
}

type Ready = Rc<RefCell<Option<oneshot::Sender<Result<(), ReadyError>>>>>;

fn answer(ready: &Ready, result: Result<(), String>) {
    if let Some(tx) = ready.borrow_mut().take() {
        let _ = tx.send(result.map_err(ReadyError::Startup));
    }
}

fn configuration_error(ready: &Ready, message: String) {
    if let Some(tx) = ready.borrow_mut().take() {
        let _ = tx.send(Err(ReadyError::Configuration(message)));
    }
}
/// The `stop_limit` orders whose `triggered` may still have to be reported (see [`flush_triggered`]).
type Watch = Rc<RefCell<HashSet<ClientOrderId>>>;

/// The upstream Redis cache adapter's configuration for `cache_database`: no username, password or TLS. The
/// adapter retries a refused connection 100 times by default; a short bound makes an unreachable database fail
/// startup within a few seconds instead.
fn redis_cache_config(
    database: &tickbrew_proto::config::CacheDatabaseConfig,
) -> nautilus_infrastructure::redis::cache::RedisCacheConfig {
    nautilus_infrastructure::redis::cache::RedisCacheConfig {
        host: Some(database.host.clone()),
        port: Some(database.port),
        connection_timeout: 2,
        response_timeout: 5,
        number_of_retries: 2,
        max_delay: 1,
        ..Default::default()
    }
}

/// Builds the Redis adapter on NautilusTrader's own multi-threaded runtime. The adapter's startup load blocks
/// the calling thread until its Redis tasks answer; its connections must therefore not be driven by the node's
/// single-threaded runtime, which that very block would stall (every load would time out).
#[derive(Debug)]
struct OnNautilusRuntime(nautilus_infrastructure::redis::cache::RedisCacheConfig);

impl OnNautilusRuntime {
    fn address(&self) -> String {
        format!(
            "{}:{}",
            self.0.host.as_deref().unwrap_or("127.0.0.1"),
            self.0.port.unwrap_or(6379)
        )
    }
}

#[async_trait::async_trait]
impl nautilus_common::cache::database::CacheDatabaseFactory for OnNautilusRuntime {
    async fn create(
        &self,
        trader_id: TraderId,
        instance_id: UUID4,
        config: nautilus_common::cache::CacheConfig,
    ) -> anyhow::Result<Box<dyn nautilus_common::cache::database::CacheDatabaseAdapter>> {
        use nautilus_infrastructure::redis::cache::{
            RedisCacheDatabase, RedisCacheDatabaseAdapter,
        };
        let settings = self.0.clone();
        let at = self.address();
        let context = move || format!("cache database {at} (no fallback to memory)");
        let database = nautilus_common::live::get_runtime()
            .spawn(async move {
                RedisCacheDatabase::new(trader_id, instance_id, config, settings).await
            })
            .await
            .with_context(context.clone())?
            .with_context(context)?;
        Ok(Box::new(RedisCacheDatabaseAdapter { database }))
    }
}

fn subscribe_order_reports(
    meta: Meta,
    cache: Rc<RefCell<nautilus_common::cache::Cache>>,
    out: Output,
    fatal: Fatal,
    injected: Injected,
    jobs_tx: mpsc::UnboundedSender<Job>,
    intent_wake: Option<(Rc<Cell<bool>>, Rc<tokio::sync::Notify>)>,
) {
    msgbus::subscribe_order_events(
        "events.order.*".into(),
        TypedHandler::from_with_id("tickbrew-order-events", move |event: &OrderEventAny| {
            if fatal.raised() {
                return;
            }
            let Ok(meta) = meta.try_borrow() else {
                fatal.raise("the order table is borrowed while an order event is published".into());
                return;
            };
            let Some(m) = meta.get(&event.client_order_id()) else {
                return;
            };
            if injected == Injected::OrderInvariant {
                fatal.raise("injected fault: order-event invariant".into());
                return;
            }
            // NautilusTrader applies an event to the cached order before it publishes it, and the cache
            // is never borrowed while it publishes: if either does not hold, the node stops instead of a
            // status being guessed.
            let Ok(cache) = cache.try_borrow() else {
                fatal.raise("the order cache is borrowed while an order event is published".into());
                return;
            };
            let Some(order) = cache.order(&event.client_order_id()) else {
                fatal.raise(format!(
                    "order {} has an event but is not in the cache",
                    event.client_order_id()
                ));
                return;
            };
            let history = order.events();
            // An event NautilusTrader did not apply to the order (a declined fill) is not the order's.
            let Some(position) = history.iter().position(|e| *e == event) else {
                return;
            };
            if position < m.handled.get() {
                return;
            }
            m.handled.set(position + 1);
            // A `triggered` NautilusTrader applied but never published goes out before the event that
            // follows it in the order's history.
            match triggered_before(&history, position, m) {
                Ok(Some(msg)) => {
                    let at = history[..position]
                        .iter()
                        .position(|e| matches!(e, OrderEventAny::Triggered(_)))
                        .expect("triggered_before found a trigger");
                    match order_as_of(&history, at).and_then(|order| out.report(msg, &order, m)) {
                        Ok(()) => {}
                        Err(e) => return fatal.raise(e),
                    }
                }
                Ok(None) => {}
                Err(e) => return fatal.raise(e),
            }
            if matches!(event, OrderEventAny::Triggered(_)) && m.triggered_sent.get() {
                return;
            }
            match report(&history, position, m) {
                Ok(Some(msg)) => {
                    // The event goes out unchanged; the conversion it may bring about follows it.
                    let job = conversion_job(&msg, m);
                    if matches!(
                        &msg,
                        EngineMessage::OrderEvent {
                            status: WireStatus::Filled
                                | WireStatus::Denied
                                | WireStatus::Rejected
                                | WireStatus::Canceled
                                | WireStatus::Expired,
                            ..
                        }
                    ) && let Some((unresolved, wake)) = &intent_wake
                        && unresolved.get()
                    {
                        wake.notify_one();
                    }
                    if let Err(e) =
                        order_as_of(&history, position).and_then(|order| out.report(msg, &order, m))
                    {
                        return fatal.raise(e);
                    }
                    if let Some(job) = job {
                        let _ = jobs_tx.send(job);
                    }
                }
                Ok(None) => {}
                Err(e) => fatal.raise(e),
            }
        }),
        None,
    );
}

/// The emulator can request quotes during its own startup. Delay those venue subscriptions until
/// the driver has rebuilt metadata and classified positions, as well as waiting for Running.
#[derive(Clone, Default)]
struct StartupQuotes(Rc<RefCell<Vec<Rc<RefCell<StartupDataClient>>>>>);
impl std::fmt::Debug for StartupQuotes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StartupQuotes").finish_non_exhaustive()
    }
}
struct StartupDataClient {
    client_id: ClientId,
    venue: Option<nautilus_model::identifiers::Venue>,
    inner: Option<Box<dyn nautilus_common::clients::DataClient>>,
    pending: Vec<nautilus_common::messages::data::SubscribeQuotes>,
    ready: bool,
}
struct StartupClient(Rc<RefCell<StartupDataClient>>);
/// Own the client across an await and restore it even when the future is cancelled.
struct StartupInner {
    state: Rc<RefCell<StartupDataClient>>,
    inner: Option<Box<dyn nautilus_common::clients::DataClient>>,
}
impl StartupInner {
    fn take(state: &Rc<RefCell<StartupDataClient>>) -> anyhow::Result<Self> {
        let inner = state
            .borrow_mut()
            .inner
            .take()
            .ok_or_else(|| anyhow::anyhow!("missing startup data client"))?;
        Ok(Self {
            state: Rc::clone(state),
            inner: Some(inner),
        })
    }
}
impl Drop for StartupInner {
    fn drop(&mut self) {
        // Move the owned value back without requiring a placeholder client.
        self.state.borrow_mut().inner = self.inner.take();
    }
}
impl StartupClient {
    fn cleanup(
        &mut self,
        operation: &str,
        call: impl FnOnce(&mut dyn nautilus_common::clients::DataClient) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let mut state = self.0.borrow_mut();
        state.pending.clear();
        match state.inner.as_mut() {
            Some(inner) => call(inner.as_mut()),
            None => {
                eprintln!("tickbrew-engine: startup data client missing during {operation}");
                Ok(())
            }
        }
    }
}
impl StartupQuotes {
    fn open(&self) -> anyhow::Result<()> {
        for client in self.0.borrow().iter() {
            let mut client = client.borrow_mut();
            client.ready = true;
            let pending = std::mem::take(&mut client.pending);
            for command in pending {
                let inner = client
                    .inner
                    .as_mut()
                    .ok_or_else(|| anyhow::anyhow!("missing startup data client"))?;
                let instrument_ids = command.instrument_ids.clone();
                if let Err(error) = inner.subscribe_quotes(command) {
                    eprintln!(
                        "tickbrew-engine: restored quote subscription {instrument_ids:?}: {error:#}"
                    );
                }
            }
        }
        Ok(())
    }
}
impl nautilus_common::factories::DataClientFactory for StartupQuotes {
    fn create(
        &self,
        name: &str,
        config: &dyn nautilus_common::factories::ClientConfig,
        cache: nautilus_common::cache::CacheView,
        clock: Rc<RefCell<dyn nautilus_common::clock::Clock>>,
    ) -> anyhow::Result<Box<dyn nautilus_common::clients::DataClient>> {
        let inner = nautilus_common::factories::DataClientFactory::create(
            &CtraderDataClientFactory,
            name,
            config,
            cache,
            clock,
        )?;
        let client = Rc::new(RefCell::new(StartupDataClient {
            client_id: inner.client_id(),
            venue: inner.venue(),
            inner: Some(inner),
            pending: Vec::new(),
            ready: false,
        }));
        self.0.borrow_mut().push(Rc::clone(&client));
        Ok(Box::new(StartupClient(client)))
    }
    fn name(&self) -> &str {
        "CTRADER"
    }
    fn config_type(&self) -> &str {
        "CtraderDataClientConfig"
    }
}
#[async_trait::async_trait(?Send)]
impl nautilus_common::clients::DataClient for StartupClient {
    fn client_id(&self) -> ClientId {
        self.0.borrow().client_id
    }
    fn venue(&self) -> Option<nautilus_model::identifiers::Venue> {
        self.0.borrow().venue
    }
    fn start(&mut self) -> anyhow::Result<()> {
        self.0
            .borrow_mut()
            .inner
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("missing startup data client"))?
            .start()
    }
    fn stop(&mut self) -> anyhow::Result<()> {
        self.cleanup("stop", |inner| inner.stop())
    }
    fn reset(&mut self) -> anyhow::Result<()> {
        self.cleanup("reset", |inner| inner.reset())
    }
    fn dispose(&mut self) -> anyhow::Result<()> {
        self.cleanup("dispose", |inner| inner.dispose())
    }
    fn is_connected(&self) -> bool {
        self.0
            .borrow()
            .inner
            .as_ref()
            .is_some_and(|inner| inner.is_connected())
    }
    fn is_disconnected(&self) -> bool {
        self.0
            .borrow()
            .inner
            .as_ref()
            .is_none_or(|inner| inner.is_disconnected())
    }
    async fn connect(&mut self) -> anyhow::Result<()> {
        let mut guard = StartupInner::take(&self.0)?;
        guard
            .inner
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("missing startup data client"))?
            .connect()
            .await
    }
    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.0.borrow_mut().pending.clear();
        let mut guard = StartupInner::take(&self.0)?;
        guard
            .inner
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("missing startup data client"))?
            .disconnect()
            .await
    }
    fn subscribe_quotes(
        &mut self,
        command: nautilus_common::messages::data::SubscribeQuotes,
    ) -> anyhow::Result<()> {
        let mut client = self.0.borrow_mut();
        anyhow::ensure!(client.inner.is_some(), "missing startup data client");
        if client.ready {
            client
                .inner
                .as_mut()
                .ok_or_else(|| anyhow::anyhow!("missing startup data client"))?
                .subscribe_quotes(command)
        } else {
            client.pending.push(command);
            Ok(())
        }
    }
    fn unsubscribe_quotes(
        &mut self,
        command: &nautilus_common::messages::data::UnsubscribeQuotes,
    ) -> anyhow::Result<()> {
        let mut client = self.0.borrow_mut();
        anyhow::ensure!(client.inner.is_some(), "missing startup data client");
        if client.ready {
            client
                .inner
                .as_mut()
                .ok_or_else(|| anyhow::anyhow!("missing startup data client"))?
                .unsubscribe_quotes(command)
        } else {
            client.pending.retain_mut(|pending| {
                pending
                    .instrument_ids
                    .retain(|id| !command.instrument_ids.contains(id));
                !pending.instrument_ids.is_empty()
            });
            Ok(())
        }
    }
}

async fn run_node(
    mut config: NodeConfig,
    cmd_rx: mpsc::UnboundedReceiver<NodeCommand>,
    out: Output,
    ready: oneshot::Sender<Result<(), ReadyError>>,
    commands: Commands,
) -> anyhow::Result<()> {
    let releases = Releases::default();
    let release_wake = Rc::new(tokio::sync::Notify::new());
    let ready: Ready = Rc::new(RefCell::new(Some(ready)));
    let trader_id = TraderId::from("TICKBREW-001");
    let mut accounts = account_defs(&config.config);
    // The cTrader accounts connect first: the node needs each account's OMS before it is built, and a refusal
    // (live account, bad credentials, unknown symbol) must stop the engine before anything else starts.
    let mut ctrader = Vec::new();
    let mut clients = Vec::new();
    let mut ctrader_instruments = Vec::new();
    let defs: Vec<_> = accounts.iter().filter(|a| a.ctrader).cloned().collect();
    for (start, account) in std::mem::take(&mut config.ctrader).into_iter().zip(defs) {
        let connected = connect_ctrader(start, account).await;
        let (runtime, data, exec) = match connected {
            Ok(connected) => connected,
            Err(e) => {
                answer(&ready, Err(format!("{e:#}")));
                return Err(e);
            }
        };
        let oms = runtime.account.oms;
        *accounts
            .iter_mut()
            .find(|a| a.name == runtime.account.name)
            .expect("configured cTrader account") = runtime.account.clone();
        if let Err((_, reason)) = check_settings_oms(oms, config.settings[&runtime.account.name]) {
            let message = format!("account {}: {reason}", runtime.account.name);
            configuration_error(&ready, message.clone());
            return Err(anyhow::anyhow!(message));
        }
        match runtime.instruments.get().await {
            Ok(loaded) => {
                ctrader_instruments.extend(loaded.iter().map(|l| l.instrument.id().to_string()));
            }
            Err(e) => {
                answer(&ready, Err(format!("{e:#}")));
                return Err(e);
            }
        }
        if runtime.account.oms == Oms::Hedging {
            registry(&commands)
                .ownership
                .labels
                .insert(runtime.account.name.clone(), Arc::clone(&exec.owners));
        }
        ctrader.push(runtime);
        clients.push((data, exec));
    }
    let startup_quotes = StartupQuotes::default();
    let cache_database = config.config.cache_database.clone();
    let built = (|| -> anyhow::Result<LiveNode> {
        if let Some(database) = &cache_database {
            database.validate().map_err(anyhow::Error::msg)?;
        }
        let mut builder = LiveNode::builder(trader_id, Environment::Sandbox)?
            .with_name("TICKBREW")
            .with_load_state(cache_database.is_some())
            .with_save_state(cache_database.is_some())
            .with_reconciliation(false)
            .with_delay_post_stop_secs(0);
        if let Some(database) = &cache_database {
            // Keys are namespaced by the trader id only (`use_instance_id = false`) and the database is never
            // flushed at start, so a restarted engine finds what the previous one saved.
            let cache = nautilus_common::cache::CacheConfig::builder()
                .use_instance_id(false)
                .flush_on_start(false)
                .build()?;
            builder = builder
                .with_cache_config(cache)
                .with_cache_database_factory(Box::new(OnNautilusRuntime(redis_cache_config(
                    database,
                ))));
        }
        for (account, def) in accounts.iter().zip(&config.config.accounts) {
            builder = builder.add_simulated_exec_client(
                Some(account.venue.clone()),
                Box::new(SandboxExecutionClientFactory::new()),
                Box::new(sandbox_config(account, def)?),
            )?;
        }
        if !clients.is_empty() {
            // NautilusTrader scopes startup reconciliation by client only through the instruments it covers, and
            // the node has one switch: it is turned on only when a cTrader account exists, limited to that
            // account's instruments (the simulated venues hold nothing to reconcile and see no change), and
            // with no extra delay before the periodic checks the node already runs.
            let engine = LiveExecutionEngineConfig {
                reconciliation: true,
                inflight_check_interval_ms: 0,
                reconciliation_startup_delay_secs: 0.0,
                reconciliation_instrument_ids: Some(ctrader_instruments),
                ..Default::default()
            };
            builder = builder.with_exec_engine_config(engine);
        }
        for (data, exec) in clients {
            builder = builder
                .add_data_client(
                    Some(CTRADER_VENUE.into()),
                    Box::new(startup_quotes.clone()),
                    Box::new(data),
                )?
                .add_exec_client(
                    Some(CTRADER_VENUE.into()),
                    Box::new(CtraderExecutionClientFactory),
                    Box::new(exec),
                )?;
        }
        let mut node = builder.build()?;
        node.add_exec_algorithm(NettingAlgorithm::new(
            Rc::clone(&releases),
            Rc::clone(&release_wake),
        ))?;
        for account in accounts.iter().filter(|a| !a.ctrader) {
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
            answer(&ready, Err(format!("{e:#}")));
            return Err(e);
        }
    };

    let handle = node.handle();
    let fatal = Fatal {
        message: Rc::default(),
        handle: handle.clone(),
    };
    let injected = injected_fault();
    let virtuals: VirtualTracker = Rc::default();
    let startup_positions: StartupPositions = Rc::new(RefCell::new(Some(Vec::new())));
    let virtual_changed = Rc::new(tokio::sync::Notify::new());
    let unresolved_intents = Rc::new(Cell::new(false));
    let node_start = tokio::time::Instant::now();
    let meta: Meta = Rc::default();
    let watch: Watch = Rc::default();
    // Conversion steps queued by the order-event callback, run by the driver.
    let (jobs_tx, jobs_rx) = mpsc::unbounded_channel::<Job>();
    subscribe_order_reports(
        Rc::clone(&meta),
        node.kernel().cache(),
        out.clone(),
        fatal.clone(),
        injected,
        jobs_tx,
        Some((Rc::clone(&unresolved_intents), Rc::clone(&virtual_changed))),
    );

    {
        let out = out.clone();
        let fatal = fatal.clone();
        let accounts = accounts.clone();
        let virtuals = Rc::clone(&virtuals);
        let startup_positions = Rc::clone(&startup_positions);
        let virtual_changed = Rc::clone(&virtual_changed);
        let commands = Arc::clone(&commands);
        let cache = node.kernel().cache();
        msgbus::subscribe_position_events(
            "events.position.*".into(),
            TypedHandler::from_with_id("tickbrew-position-events", move |event: &PositionEvent| {
                if fatal.raised() {
                    return;
                }
                match position_message(event, &accounts) {
                    Ok(Some(mut msg)) => {
                        let strategy_id = match event {
                            PositionEvent::PositionOpened(e) => e.strategy_id,
                            PositionEvent::PositionChanged(e) => e.strategy_id,
                            PositionEvent::PositionClosed(e) => e.strategy_id,
                            PositionEvent::PositionAdjusted(_) => unreachable!(),
                        };
                        let mut owned = false;
                        if let EngineMessage::PositionEvent {
                            owner,
                            account,
                            position_id,
                            ts_opened,
                            venue_avg_px_open,
                            event,
                            ..
                        } = &mut msg
                        {
                            *owner = position_owner(
                                &commands,
                                account,
                                position_id,
                                *ts_opened,
                                strategy_id,
                            );
                            if *event != PositionEventKind::Closed {
                                *venue_avg_px_open =
                                    registry(&commands).ownership.labels.get(account).and_then(
                                        |venue| {
                                            venue.venue_avg_px_open(&PositionId::from(
                                                position_id.as_str(),
                                            ))
                                        },
                                    );
                            }
                            owned = *owner == Owner::Tickbrew;
                        }
                        let Ok(mut startup) = startup_positions.try_borrow_mut() else {
                            fatal.raise(
                                "startup positions are borrowed during a position event".into(),
                            );
                            return;
                        };
                        if let Some(events) = startup.as_mut() {
                            events.push(msg);
                            return;
                        }
                        drop(startup);
                        let Ok(mut tracker) = virtuals.try_borrow_mut() else {
                            fatal.raise(
                                "virtual positions are borrowed during a position event".into(),
                            );
                            return;
                        };
                        let previous = tracker.next_deadline();
                        let lines = tracker.position(
                            msg,
                            owned,
                            node_start.elapsed().as_nanos() as u64,
                            &mut |id, px| virtual_pnl(&cache, id, px),
                        );
                        let next = tracker.next_deadline();
                        drop(tracker);
                        for line in lines {
                            let _ = out.send(line);
                        }
                        if next.is_some_and(|end| previous.is_none_or(|old| end < old)) {
                            virtual_changed.notify_one();
                        }
                    }
                    Ok(None) => {}
                    Err(e) => fatal.raise(e),
                }
            }),
            None,
        );
    }

    {
        let out = out.clone();
        let fatal = fatal.clone();
        let accounts = accounts.clone();
        msgbus::subscribe_account_state(
            "events.account.*".into(),
            TypedHandler::from_with_id("tickbrew-account-state", move |state: &AccountState| {
                if fatal.raised() {
                    return;
                }
                match balance_message(state, &accounts) {
                    Ok(Some(msg)) => {
                        let _ = out.send(msg);
                    }
                    Ok(None) => {}
                    Err(e) => fatal.raise(e),
                }
            }),
            None,
        );
    }

    for runtime in &ctrader {
        let out = out.clone();
        let name = runtime.account.name.clone();
        let virtuals = Rc::clone(&virtuals);
        let virtual_changed = Rc::clone(&virtual_changed);
        let cache = node.kernel().cache();
        let fatal = fatal.clone();
        msgbus::subscribe_quotes(
            format!("data.quotes.{}.*", runtime.account.venue)
                .as_str()
                .into(),
            TypedHandler::from_with_id(
                format!("tickbrew-ctrader-quotes-{name}"),
                move |quote: &QuoteTick| {
                    // Every tick the venue sent, in order, scoped to the account that received it.
                    let _ = out.send(quote_message(Some(name.clone()), quote));
                    if let Err(e) = virtual_quote(
                        &virtuals,
                        &cache,
                        &name,
                        quote,
                        &out,
                        node_start,
                        &virtual_changed,
                    ) {
                        fatal.raise(e);
                    }
                },
            ),
            None,
        );
    }

    let cache = node.kernel().cache();
    let driver_task = tokio::task::spawn_local(driver(
        config,
        startup_quotes,
        releases,
        release_wake,
        accounts,
        ctrader,
        virtuals,
        virtual_changed,
        unresolved_intents,
        node_start,
        startup_positions,
        cmd_rx,
        jobs_rx,
        out,
        Rc::clone(&ready),
        handle.clone(),
        node.kernel().clock(),
        cache,
        node.kernel().exec_engine().clone(),
        trader_id,
        meta,
        watch,
        fatal.clone(),
        injected,
        commands,
    ));
    // A panic in the driver would otherwise vanish with its dropped `JoinHandle`.
    let watcher = fatal.clone();
    tokio::task::spawn_local(async move {
        if let Err(e) = driver_task.await {
            watcher.raise(format!("the node driver failed: {e}"));
        }
    });
    let result = node.run_with_mode(NodeRunMode::Hosted).await;
    handle.stop();
    // A node that failed before the driver answered (a client that cannot connect) explains itself here.
    if let Err(e) = &result {
        answer(&ready, Err(format!("{e:#}")));
    }
    match fatal.take() {
        Some(message) => Err(anyhow::anyhow!(message)),
        None => result,
    }
}

#[allow(clippy::too_many_arguments)]
async fn driver(
    mut config: NodeConfig,
    startup_quotes: StartupQuotes,
    releases: Releases,
    release_wake: Rc<tokio::sync::Notify>,
    accounts: Vec<AccountDef>,
    ctrader: Vec<CtraderRuntime>,
    virtuals: VirtualTracker,
    virtual_changed: Rc<tokio::sync::Notify>,
    unresolved_intents: Rc<Cell<bool>>,
    node_start: tokio::time::Instant,
    startup_positions: StartupPositions,
    mut cmd_rx: mpsc::UnboundedReceiver<NodeCommand>,
    mut jobs_rx: mpsc::UnboundedReceiver<Job>,
    out: Output,
    ready: Ready,
    handle: nautilus_live::node::LiveNodeHandle,
    clock: Rc<RefCell<dyn nautilus_common::clock::Clock>>,
    cache: Rc<RefCell<nautilus_common::cache::Cache>>,
    exec: Rc<RefCell<nautilus_execution::engine::ExecutionEngine>>,
    trader_id: TraderId,
    meta: Meta,
    watch: Watch,
    fatal: Fatal,
    injected: Injected,
    commands: Commands,
) {
    INTENT_FATAL.with(|slot| *slot.borrow_mut() = Some(fatal.clone()));
    let started = tokio::time::Instant::now();
    while handle.state() != NodeState::Running {
        if handle.state() == NodeState::Stopped {
            // The node ended during startup: `run_node` reports why (a cache database that cannot be reached,
            // for one); an answer here would hide that reason.
            return;
        }
        if started.elapsed() > Duration::from_secs(30) {
            handle.stop();
            answer(&ready, Err("node did not reach Running".into()));
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    for account in &accounts {
        if let Err((_, reason)) =
            check_raw_settings(&cache.borrow(), account, config.settings[&account.name], 0)
        {
            handle.stop();
            configuration_error(&ready, format!("account {}: {reason}", account.name));
            return;
        }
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
            let _ = out.send(EngineMessage::Quote {
                // The simulated series is shared by every account that trades the symbol.
                account: None,
                symbol: symbol.clone(),
                bid: bid.clone(),
                ask: ask.clone(),
                // The simulated series has sizes, and its own timestamp is both the event and the init time.
                bid_size: Some(size.clone()),
                ask_size: Some(size.clone()),
                ts_event: last_ts,
                ts_init: Some(last_ts),
            });
            for account in accounts.iter().filter(|a| !a.ctrader) {
                let quote = QuoteTick::new(
                    instrument_id(symbol, &account.venue),
                    Price::from(bid.as_str()),
                    Price::from(ask.as_str()),
                    Quantity::from(size.as_str()),
                    Quantity::from(size.as_str()),
                    ts,
                    ts,
                );
                if let Err(e) = virtual_quote(
                    &virtuals,
                    &cache,
                    &account.name,
                    &quote,
                    &out,
                    node_start,
                    &virtual_changed,
                ) {
                    fatal.raise(e);
                }
                let _ = sender.send(DataEvent::Data(Data::Quote(quote)));
                sent.push((instrument_id(symbol, &account.venue), last_ts));
            }
        }
        sent
    };

    // Loading the cache database replaces what the cache held, the instruments added before the node started
    // among it: a simulated instrument that is missing is added again (and saved with the database).
    for account in accounts.iter().filter(|a| !a.ctrader) {
        for def in &config.config.instruments {
            let id = instrument_id(&def.symbol, &account.venue);
            if cache.borrow().instrument(&id).is_some() {
                continue;
            }
            let added = build_instrument(def, &account.venue)
                .and_then(|i| cache.borrow_mut().add_instrument(i));
            if let Err(e) = added {
                handle.stop();
                answer(&ready, Err(format!("instrument {id}: {e:#}")));
                return;
            }
        }
    }
    // Orders restored from the cache database keep their ids: new ids continue after the highest of today's.
    if let Ok(cache) = cache.try_borrow() {
        let ids: Vec<String> = cache
            .orders(None, None, None, None, None)
            .iter()
            .map(|o| o.client_order_id().to_string())
            .collect();
        registry(&commands).seed_sequence(highest_sequence(ids.iter().map(String::as_str)));
    }
    match rebuild_orders(&cache.borrow(), &accounts, &commands, &meta, &watch) {
        Ok(snapshots) => {
            for snapshot in snapshots {
                let _ = out.send(snapshot);
            }
        }
        Err(e) => {
            handle.stop();
            answer(&ready, Err(e));
            return;
        }
    }
    let mut initial_virtuals = Vec::new();
    let mut cache_open_positions = Vec::new();
    for account in &accounts {
        let members = virtual_members(&cache.borrow(), account, &commands);
        cache_open_positions.extend(members.iter().map(|(msg, _)| msg.clone()));
        let lines = virtuals.borrow_mut().apply(
            &account.name,
            config.settings[&account.name],
            members,
            clock.borrow().timestamp_ns().as_u64(),
            &mut |id, px| virtual_pnl(&cache, id, px),
        );
        initial_virtuals.extend(lines);
    }
    // Reconciliation may publish positions before the driver runs. Classify the complete cache first,
    // then annotate those original events and retain open cache positions that produced no event.
    let startup_events = startup_positions.borrow_mut().take().unwrap_or_default();
    // Every position open now has its owner: what appears from here on was seen opening.
    {
        let mut registry = registry(&commands);
        registry.ownership.startup_orders = cache
            .borrow()
            .orders(None, None, None, None, None)
            .iter()
            .map(|o| o.client_order_id())
            .collect();
        registry.ownership.started = true;
    }
    for message in
        startup_position_messages(startup_events, cache_open_positions, &virtuals.borrow())
    {
        let _ = out.send(message);
    }
    for line in initial_virtuals {
        let _ = out.send(line);
    }
    subscribe_external_reports(
        meta.clone(),
        cache.clone(),
        accounts.clone(),
        commands.clone(),
        out.clone(),
        fatal.clone(),
    );
    for order in cache.borrow().orders(None, None, None, None, None) {
        if order.is_closed() || meta.borrow().contains_key(&order.client_order_id()) {
            continue;
        }
        if let Some(account) = external_account(&order, &accounts) {
            let _ = out.send(external_order_message(&order, account, &commands));
        }
    }
    let mut intents = restore_startup_intents(
        &cache.borrow(),
        &accounts,
        &commands,
        &virtuals,
        &unresolved_intents,
        &out,
        clock.borrow().timestamp_ns().as_u64(),
    );
    deny_restarted_primaries(&cache);
    // The cTrader accounts are announced, and their quotes asked for, before the engine reports ready: the
    // announcement then precedes everything a client can learn from the engine.
    for runtime in &ctrader {
        let announced = async {
            let update = runtime.announcement().await?;
            runtime.subscribe_quotes().await?;
            anyhow::Ok(update)
        }
        .await;
        match announced {
            Ok(update) => {
                let _ = out.send(update);
            }
            Err(e) => {
                handle.stop();
                answer(
                    &ready,
                    Err(format!("cTrader account {}: {e:#}", runtime.account.name)),
                );
                return;
            }
        }
    }

    if let Err(error) = startup_quotes.open() {
        handle.stop();
        answer(
            &ready,
            Err(format!("startup quote subscriptions: {error:#}")),
        );
        return;
    }

    // First quotes before any command so the sandbox matching engines exist before orders arrive.
    emit_quotes(&mut config);
    let quoted = |cache: &Rc<RefCell<nautilus_common::cache::Cache>>, config: &NodeConfig| {
        accounts.iter().filter(|a| !a.ctrader).all(|a| {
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
            answer(&ready, Err("initial quotes never reached the cache".into()));
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // The first link state goes out before the engine reports ready: it is then part of the first replay.
    sample_recovery(&commands, &ctrader, &out);
    answer(&ready, Ok(()));
    let mut pending = None;

    let stopping = || fatal.raised() || handle.state() == NodeState::Stopped;
    let mut ticker = tokio::time::interval(config.interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker.tick().await; // the first tick completes immediately
    let mut freeze = FreezeWatch::new(tickbrew_proto::host_clock_ns);
    // Panic closes in progress, looked at every few milliseconds while there is one.
    let mut clx_runs: Vec<ClxRun> = Vec::new();
    let mut clx_ticker = tokio::time::interval(Duration::from_millis(10));
    clx_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let clx_deadline = config.config.clx_deadline();
    let external_cancels = RefCell::new(HashMap::new());
    let mut catch_up_responders: Vec<_> = ctrader
        .iter()
        .map(|_| crate::catch_up::Responder::default())
        .collect();
    let mut catch_up_tick = tokio::time::interval(Duration::from_millis(10));
    catch_up_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let deadline = virtuals.borrow().next_deadline();
        let virtual_timer = async {
            match deadline {
                Some(end) => tokio::time::sleep_until(node_start + Duration::from_nanos(end)).await,
                None => std::future::pending::<()>().await,
            }
        };
        tokio::select! {
            _ = catch_up_tick.tick(), if !ctrader.is_empty() => {
                for (runtime, responder) in ctrader.iter().zip(&mut catch_up_responders) {
                    responder.poll(&cache.borrow(), &runtime.account, &runtime.catch_up, &runtime.catch_up_symbols);
                }
            },
            _ = virtual_changed.notified() => {},
            _ = release_wake.notified() => {},
            _ = tokio::time::sleep(Duration::from_millis(10)), if intents.iter().any(MarketIntent::active) => {},
            _ = virtual_timer => {
                let lines = virtuals.borrow_mut().flush(node_start.elapsed().as_nanos() as u64);
                for line in lines { let _ = out.send(line); }
            },
            _ = clx_ticker.tick(), if !clx_runs.is_empty() => {
                sample_recovery(&commands, &ctrader, &out);
                let env = ClxEnv {
                    settings: Some(&config.settings),
                    cache: &cache,
                    exec: Some(&exec),
                    trader_id,
                    meta: &meta,
                    out: &out,
                    deadline: clx_deadline,
                    external_cancels: &external_cancels,
                };
                // Steps queued while the accounts were under a panic close run before it can end.
                let under_clx = clx_active_accounts(&clx_runs);
                clx_runs.retain_mut(|run| !clx_step(run, &env));
                if let Err(e) = run_queued_jobs(&mut jobs_rx, &cache, trader_id, &meta, &accounts, &out, &under_clx) {
                    fatal.raise(e);
                }
            }
            _ = ticker.tick() => {
                let sent = emit_quotes(&mut config);
                // Only a `stop_limit` order that may still trigger needs a look at what the step did.
                if open_stop_limits(&meta, &watch) {
                    // NautilusTrader decides what the step's quote triggers; look only after it processed it.
                    quotes_processed(&cache, &sent, config.interval, &stopping).await;
                    if let Err(e) = flush_triggered(&cache, &meta, &watch, &out) {
                        fatal.raise(e);
                    }
                }
            }
            cmd = cmd_rx.recv() => match cmd {
                // Nothing of an expired command is done; the turn goes on as after any other command.
                Some(command) if refuse_expired(&command, tickbrew_proto::host_clock_ns(), &out) => {}
                Some(command) => {
                    sample_recovery(&commands, &ctrader, &out);
                    if injected == Injected::DriverPanic
                        && !matches!(command, NodeCommand::ReplayBarrier { .. })
                    {
                        panic!("injected fault: driver panic");
                    }
                    if let NodeCommand::PanicClose(spec) = &command {
                        deny_pending(&spec.accounts, &cache);
                    }
                    if !prepare_command_intents(&command, stopping(), &mut intents, &virtuals, &cache, trader_id, &meta, &out,
                        clx_deadline, &|| clock.borrow().timestamp_ns().as_u64(),
                        &|| node_start.elapsed().as_nanos() as u64, &commands, &unresolved_intents, &mut freeze) {
                        handle.stop();
                        return;
                    }
                    prepare_command_releases(&command, &releases, &accounts, &config.settings, &mut intents, &virtuals, &cache, trader_id, &meta, &out, &commands, &clx_active_accounts(&clx_runs), &|| clock.borrow().timestamp_ns().as_u64(), &|| node_start.elapsed().as_nanos() as u64);
                    match command {
                        NodeCommand::PrepareSettings { account, candidate, reply } => {
                            prepare_settings(&mut pending, stopping(), &accounts, &config.settings, &cache.borrow(), &virtuals.borrow(), &commands, &clx_active_accounts(&clx_runs), account, candidate, reply);
                        }
                        NodeCommand::FinishSettings { committed, reply } => {
                            if stopping() { pending = None; }
                            finish_settings(&mut pending, committed, reply, &out, |account, candidate| {
                                let def = accounts.iter().find(|a| a.name == account).expect("validated account");
                                let members = virtual_members(&cache.borrow(), def, &commands);
                                let lines = virtuals.borrow_mut().apply(&account, candidate, members, clock.borrow().timestamp_ns().as_u64(),
                                    &mut |id, px| virtual_pnl(&cache, id, px));
                                config.settings.insert(account, candidate);
                                for line in lines { let _ = out.send(line); }
                            });
                        }
                        NodeCommand::Submit(spec) => handle_submit(&spec, config.settings[&spec.account.name], &mut intents, &virtuals, &cache, trader_id, &meta, &watch, &out, &|| clock.borrow().timestamp_ns().as_u64(), clx_active_accounts(&clx_runs).contains(&spec.account.name), &|| node_start.elapsed().as_nanos() as u64),
                        NodeCommand::CancelExternal(spec) => {
                            let env = ClxEnv {settings:Some(&config.settings), cache:&cache, exec:Some(&exec), trader_id, meta:&meta, out:&out, deadline:clx_deadline, external_cancels:&external_cancels};
                            cancel_external(&spec, config.settings[&spec.account.name].authority, &env);
                        }
                        NodeCommand::Cancel(spec) => cancel(&spec, &cache, trader_id, &out),
                        NodeCommand::Modify(spec) => modify(&spec, &cache, trader_id, &meta, &out),
                        NodeCommand::ClosePosition(spec) => handle_close(&spec, config.settings[&spec.account.name], &mut intents, &virtuals, &cache, trader_id, &meta, &out, &|| clock.borrow().timestamp_ns().as_u64(), &|| node_start.elapsed().as_nanos() as u64),
                        NodeCommand::PanicClose(spec) => {
                            let env = ClxEnv {
                                settings: Some(&config.settings),
                                cache: &cache,
                                exec: Some(&exec),
                                trader_id,
                                meta: &meta,
                                out: &out,
                                deadline: clx_deadline,
                                external_cancels: &external_cancels,
                            };
                            clx_runs.push(clx_start(&spec, &env));
                            // A step queued before the command was handled must not act on its accounts.
                            let mut under_clx = clx_active_accounts(&clx_runs);
                            // Offline accounts can already be Done: the drain still covers the whole command.
                            under_clx.extend(spec.accounts.iter().map(|account| account.name.clone()));
                            if let Err(e) = run_queued_jobs(&mut jobs_rx, &cache, trader_id, &meta, &accounts, &out, &under_clx) {
                                fatal.raise(e);
                            }
                        }
                        NodeCommand::ReplayBarrier { reply } => {
                            let _ = out.deliver_acknowledged(EngineMessage::ReplayDone, reply);
                        }
                        NodeCommand::QueryCommand {
                            command_id,
                            account,
                        } => {
                            let answer = build_query_answer(
                                command_id,
                                account,
                                &commands,
                                &cache.borrow(),
                                &meta,
                                &intents,
                            );
                            let _ = out.query(answer);
                        }
                        NodeCommand::Shutdown => {
                            handle.stop();
                            return;
                        }
                    }
                }
                None => {
                    handle.stop();
                    return;
                }
            },
            Some(job) = jobs_rx.recv() => {
                let panic_accounts = clx_active_accounts(&clx_runs);
                let env = Env { cache: &cache, trader_id, meta: &meta, accounts: &accounts, out: &out, panic_accounts: &panic_accounts };
                if let Err(e) = convert(job, &env) {
                    fatal.raise(e);
                }
            }
        }
        if stopping() {
            return;
        }
        sample_recovery(&commands, &ctrader, &out);
        refresh_intents(
            &mut intents,
            &virtuals,
            &cache,
            trader_id,
            &meta,
            &out,
            clx_deadline,
            &|| clock.borrow().timestamp_ns().as_u64(),
            &|| node_start.elapsed().as_nanos() as u64,
            &commands,
            &unresolved_intents,
            &mut freeze,
        );
        if stopping() {
            return;
        }
        drive_releases(
            &releases,
            &accounts,
            &config.settings,
            &mut intents,
            &virtuals,
            &cache,
            trader_id,
            &meta,
            &out,
            &commands,
            &clx_active_accounts(&clx_runs),
            &|| clock.borrow().timestamp_ns().as_u64(),
            &|| node_start.elapsed().as_nanos() as u64,
        );
        // A plan started in this turn is watched from here: a freeze before the next turn counts too.
        freeze.look(&mut intents, &out, &|| {
            clock.borrow().timestamp_ns().as_u64()
        });
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_submit(
    spec: &SubmitSpec,
    settings: tickbrew_proto::AccountSettings,
    intents: &mut Vec<MarketIntent>,
    virtuals: &VirtualTracker,
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    trader_id: TraderId,
    meta: &Meta,
    watch: &Watch,
    out: &Output,
    clock: &dyn Fn() -> u64,
    panic_active: bool,
    monotonic: &dyn Fn() -> u64,
) {
    if panic_active {
        refuse_intent(
            spec,
            out,
            ErrorCode::InvalidState,
            format!("a panic close is in progress on {}", spec.account.name),
        );
        return;
    }
    if settings.position_mode == tickbrew_proto::settings::PositionMode::Netting
        && account_catching_up(&spec.commands, &spec.account.name)
    {
        refuse_intent(spec, out, ErrorCode::InvalidState, CATCHING_UP.into());
        return;
    }
    if spec.order_type == OrderType::Market
        && settings.position_mode == tickbrew_proto::settings::PositionMode::Netting
    {
        start_intent(
            spec, settings, intents, virtuals, cache, trader_id, meta, out, clock, monotonic,
        );
    } else if settings.position_mode == tickbrew_proto::settings::PositionMode::Netting {
        if spec.order_type == OrderType::StopLimit {
            refuse_intent(
                spec,
                out,
                ErrorCode::UnsupportedOrder,
                "stop_limit is not supported with position_mode = netting".into(),
            );
        } else {
            let mut local = spec.clone();
            local.custody = Custody::Local;
            submit_order(&local, cache, trader_id, meta, watch, out, true);
        }
    } else {
        submit(spec, cache, trader_id, meta, watch, out);
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_close(
    spec: &CloseSpec,
    settings: tickbrew_proto::AccountSettings,
    intents: &mut Vec<MarketIntent>,
    virtuals: &VirtualTracker,
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    trader_id: TraderId,
    meta: &Meta,
    out: &Output,
    clock: &dyn Fn() -> u64,
    monotonic: &dyn Fn() -> u64,
) {
    if account_catching_up(&spec.commands, &spec.account.name) {
        refuse_close(spec, out, ErrorCode::InvalidState, CATCHING_UP.into());
        return;
    }
    let keep = registry(&spec.commands)
        .close_keys
        .get(&command_key(&spec.command_id))
        .and_then(|k| k.2);
    if keep.is_some()
        && (!spec.position_id.starts_with("virtual-")
            || settings.position_mode != tickbrew_proto::settings::PositionMode::Netting)
    {
        refuse_close(
            spec,
            out,
            ErrorCode::UnknownPosition,
            format!("unknown virtual position {}", spec.position_id),
        );
    } else if settings.position_mode == tickbrew_proto::settings::PositionMode::Netting {
        if let Some(symbol) = spec.position_id.strip_prefix("virtual-") {
            let submit = SubmitSpec {
                expires_at: None,
                command_id: spec.command_id.clone(),
                client_order_id: spec.client_order_id.clone(),
                account: spec.account.clone(),
                symbol: symbol.into(),
                side: Side::Buy,
                order_type: OrderType::Market,
                quantity: Quantity::from(1),
                price: None,
                trigger_price: None,
                stop_in_market: StopInMarket::Reject,
                custody: Custody::Venue,
                commands: Arc::clone(&spec.commands),
            };
            start_intent_action(
                &submit,
                settings,
                intents,
                virtuals,
                cache,
                trader_id,
                meta,
                out,
                clock,
                monotonic,
                Some(keep),
            );
        } else if let Some(virtual_id) = virtuals
            .borrow()
            .member_virtual_id(&spec.account.name, &spec.position_id)
        {
            refuse_close(
                spec,
                out,
                ErrorCode::InvalidState,
                format!(
                    "position {} belongs to {virtual_id}; close or reduce the virtual position",
                    spec.position_id
                ),
            );
        } else {
            close_position(spec, settings.authority, cache, trader_id, meta, out);
        }
    } else {
        close_position(spec, settings.authority, cache, trader_id, meta, out);
    }
}

fn deny_restarted_primaries(cache: &Rc<RefCell<nautilus_common::cache::Cache>>) {
    // Abandoned primaries have no recoverable plan. Metadata must exist before denying them.
    let abandoned: Vec<_> = cache
        .borrow()
        .orders(None, None, None, None, None)
        .into_iter()
        .filter(|o| abandoned_primary(o))
        .map(|o| o.clone())
        .collect();
    for order in abandoned {
        deny_primary(&order, "stopped: restart");
    }
}

/// The `message` of an `expired` refusal.
pub(crate) const EXPIRED: &str = "the command expired before the engine started it";

/// Answers a command that waited past its `expires_at` with `expired` and releases its reservation; nothing of
/// it has started. `true` when it did. A panic close must come here before it touches an order or an intent.
/// Cancels carry no `expires_at`, and settings are checked by the server just before it saves them.
fn refuse_expired(command: &NodeCommand, now: u64, out: &Output) -> bool {
    let expired = |expires_at: Option<u64>| expires_at.is_some_and(|at| now > at);
    let message = || EXPIRED.to_owned();
    match command {
        NodeCommand::Submit(spec) if expired(spec.expires_at) => {
            refuse_intent(spec, out, ErrorCode::Expired, message());
        }
        NodeCommand::Modify(spec) if expired(spec.expires_at) => refuse(
            &spec.commands,
            &spec.command_id,
            &spec.client_order_id,
            &spec.account.name,
            CommandKind::Modify,
            out,
            ErrorCode::Expired,
            message(),
        ),
        NodeCommand::ClosePosition(spec) if expired(spec.expires_at) => {
            refuse_close(spec, out, ErrorCode::Expired, message());
        }
        NodeCommand::PanicClose(spec) if expired(spec.expires_at) => {
            refuse_panic(spec, out, ErrorCode::Expired, message());
        }
        _ => return false,
    }
    true
}

/// Finds that the engine was itself stopped while a netting plan was running: more than [`ORDER_DEADLINE`]
/// passed on the host clock between two looks with an intent active at the earlier one. A long rest with no
/// active intent is not a freeze.
struct FreezeWatch {
    clock: Box<dyn Fn() -> u64>,
    /// The time of the last look, kept only when an intent was active then.
    seen: Option<u64>,
}

impl FreezeWatch {
    fn new(clock: impl Fn() -> u64 + 'static) -> Self {
        Self {
            clock: Box::new(clock),
            seen: None,
        }
    }

    /// Looks before a turn sends a leg, and again once it ended. After a freeze, the plans stop before the
    /// legs that open exposure; what was sent goes on.
    fn look(&mut self, intents: &mut [MarketIntent], out: &Output, ts: &dyn Fn() -> u64) {
        // Without an active intent no leg waits, and an idle driver reads no clock.
        if !intents.iter().any(MarketIntent::active) {
            self.seen = None;
            return;
        }
        let now = (self.clock)();
        let deadline = ORDER_DEADLINE.as_nanos() as u64;
        if self
            .seen
            .is_some_and(|seen| now.saturating_sub(seen) > deadline)
        {
            for intent in intents.iter_mut() {
                let opens = intent.legs.iter().any(|leg| {
                    leg.wire.kind == tickbrew_proto::NettingLegKind::Entry
                        && matches!(leg.state, IntentLegState::Waiting)
                });
                // Only an entry can still wait: the reducing legs of a plan are sent when it starts.
                if opens {
                    intent.stop("expired", out, ts());
                }
            }
        }
        self.seen = intents.iter().any(MarketIntent::active).then_some(now);
    }
}

/// Deny algorithm-owned local primaries before CLX enumerates emulated orders.
fn deny_pending(accounts: &[AccountDef], cache: &Rc<RefCell<nautilus_common::cache::Cache>>) {
    let orders: Vec<_> = cache
        .borrow()
        .orders(None, None, None, None, None)
        .into_iter()
        .filter(|o| {
            o.is_primary()
                && o.status() == OrderStatus::Released
                && accounts
                    .iter()
                    .any(|a| o.instrument_id().venue.as_str() == a.venue)
        })
        .map(|o| o.clone())
        .collect();
    for order in orders {
        deny_primary(&order, "stopped: panic close");
    }
}

#[allow(clippy::too_many_arguments)]
fn prepare_command_releases(
    command: &NodeCommand,
    releases: &Releases,
    accounts: &[AccountDef],
    settings: &std::collections::BTreeMap<String, tickbrew_proto::AccountSettings>,
    intents: &mut Vec<MarketIntent>,
    virtuals: &VirtualTracker,
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    trader_id: TraderId,
    meta: &Meta,
    out: &Output,
    commands: &Commands,
    panic_accounts: &[String],
    clock: &dyn Fn() -> u64,
    monotonic: &dyn Fn() -> u64,
) {
    if !matches!(command, NodeCommand::PanicClose(_) | NodeCommand::Shutdown) {
        drive_releases(
            releases,
            accounts,
            settings,
            intents,
            virtuals,
            cache,
            trader_id,
            meta,
            out,
            commands,
            panic_accounts,
            clock,
            monotonic,
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn drive_releases(
    releases: &Releases,
    accounts: &[AccountDef],
    settings: &std::collections::BTreeMap<String, tickbrew_proto::AccountSettings>,
    intents: &mut Vec<MarketIntent>,
    virtuals: &VirtualTracker,
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    trader_id: TraderId,
    meta: &Meta,
    out: &Output,
    commands: &Commands,
    panic_accounts: &[String],
    clock: &dyn Fn() -> u64,
    monotonic: &dyn Fn() -> u64,
) {
    let count = releases.borrow().len();
    for _ in 0..count {
        let id = releases.borrow_mut().pop_front().expect("queued release");
        let Some(order) = cache.borrow().order_owned(&id) else {
            continue;
        };
        if order.is_closed() {
            continue;
        }
        let (account, symbol, command_id, kind) = {
            let table = meta.borrow();
            let Some(m) = table.get(&id) else {
                intent_invariant("released order metadata missing".into());
                return;
            };
            let Some(account) = accounts.iter().find(|a| a.name == m.account) else {
                intent_invariant("released order account missing".into());
                return;
            };
            let Ok(kind) = restored_order_type(&order) else {
                intent_invariant("unknown held order type".into());
                return;
            };
            (
                account.clone(),
                m.symbol.clone(),
                m.command_id.clone(),
                kind,
            )
        };
        if panic_accounts.contains(&account.name) {
            deny_primary(&order, "stopped: panic close");
            continue;
        }
        if account_catching_up(commands, &account.name) {
            releases.borrow_mut().push_back(id);
            continue;
        }
        // Mark a released primary immediately, including while it waits behind another intent.
        registry(commands)
            .netting_commands
            .insert(command_key(&command_id), account.name.clone());
        if let Some(unknown) = intents.iter().find(|i| {
            i.account.name == account.name
                && i.symbol == symbol
                && !i.cycle_closed
                && i.legs
                    .iter()
                    .any(|l| matches!(l.state, IntentLegState::Unknown))
        }) {
            deny_primary(&order, &format!("intent_unknown: {}", unknown.command_id));
            continue;
        }
        if intents
            .iter()
            .any(|i| i.account.name == account.name && i.symbol == symbol && i.active())
        {
            releases.borrow_mut().push_back(id);
            continue;
        }
        let spec = SubmitSpec {
            expires_at: None,
            command_id,
            client_order_id: id.to_string(),
            account: account.clone(),
            symbol,
            side: if order.order_side() == OrderSide::Buy {
                Side::Buy
            } else {
                Side::Sell
            },
            order_type: kind,
            quantity: order.quantity(),
            price: None,
            trigger_price: None,
            custody: Custody::Local,
            stop_in_market: StopInMarket::Reject,
            commands: Arc::clone(commands),
        };
        start_intent(
            &spec,
            settings[&account.name],
            intents,
            virtuals,
            cache,
            trader_id,
            meta,
            out,
            clock,
            monotonic,
        );
    }
}

/// Combines startup `position_event` lines emitted during reconciliation with open positions restored
/// from NautilusTrader's cache that produced no startup event (for example from `cache_database`).
/// Cycles are ordered by `(ts_opened, account, position_id)`, with the events of one cycle kept
/// together in their own order, annotated with `virtual_id`, and never duplicated from `cache_open`.
fn startup_position_messages(
    startup_events: Vec<EngineMessage>,
    cache_open: Vec<EngineMessage>,
    virtuals: &crate::virtual_position::Tracker,
) -> Vec<EngineMessage> {
    let mut cycles: std::collections::BTreeMap<(u64, String, String), Vec<EngineMessage>> =
        std::collections::BTreeMap::new();
    let mut other = Vec::new();
    for mut message in startup_events {
        virtuals.annotate(&mut message);
        if let EngineMessage::PositionEvent {
            account,
            position_id,
            ts_opened,
            ..
        } = &message
        {
            let key = (*ts_opened, account.clone(), position_id.clone());
            cycles.entry(key).or_default().push(message);
        } else {
            other.push(message);
        }
    }
    for mut message in cache_open {
        let EngineMessage::PositionEvent {
            account,
            position_id,
            ts_opened,
            ..
        } = &message
        else {
            continue;
        };
        let key = (*ts_opened, account.clone(), position_id.clone());
        if cycles.contains_key(&key) {
            continue;
        }
        virtuals.annotate(&mut message);
        cycles.insert(key, vec![message]);
    }
    let mut out = Vec::with_capacity(cycles.values().map(Vec::len).sum::<usize>() + other.len());
    for (_, events) in cycles {
        out.extend(events);
    }
    out.extend(other);
    out
}

/// Advances intents before dispatching a queued command; false ends the driver.
#[allow(clippy::too_many_arguments)]
fn prepare_command_intents(
    command: &NodeCommand,
    stopping: bool,
    intents: &mut Vec<MarketIntent>,
    virtuals: &VirtualTracker,
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    trader_id: TraderId,
    meta: &Meta,
    out: &Output,
    clx_deadline: Duration,
    clock: &dyn Fn() -> u64,
    monotonic: &dyn Fn() -> u64,
    commands: &Commands,
    unresolved: &Cell<bool>,
    freeze: &mut FreezeWatch,
) -> bool {
    if stopping || matches!(command, NodeCommand::Shutdown) {
        for intent in intents {
            intent.stop("engine stopping", out, clock());
        }
        return false;
    }
    if let NodeCommand::PanicClose(spec) = command {
        for intent in intents.iter_mut() {
            if spec.accounts.iter().any(|a| a.name == intent.account.name) {
                intent.stop("panic close", out, clock());
            }
        }
    }
    refresh_intents(
        intents,
        virtuals,
        cache,
        trader_id,
        meta,
        out,
        clx_deadline,
        clock,
        monotonic,
        commands,
        unresolved,
        freeze,
    );
    true
}

#[allow(clippy::too_many_arguments)]
fn refresh_intents(
    intents: &mut Vec<MarketIntent>,
    virtuals: &VirtualTracker,
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    trader_id: TraderId,
    meta: &Meta,
    out: &Output,
    clx_deadline: Duration,
    clock: &dyn Fn() -> u64,
    monotonic: &dyn Fn() -> u64,
    commands: &Commands,
    unresolved: &Cell<bool>,
    freeze: &mut FreezeWatch,
) {
    // Before any leg can be sent, and before an event of this turn is read into a plan.
    freeze.look(intents, out, clock);
    if intents.is_empty() {
        return;
    }
    for intent in intents.iter_mut() {
        step_intent(
            intent,
            virtuals,
            cache,
            trader_id,
            meta,
            out,
            clx_deadline,
            clock,
            monotonic,
        );
    }
    project_intent_unknowns(intents, virtuals, out, clock());
    intents.retain(|i| {
        i.active()
            || (!i.cycle_closed
                && i.legs
                    .iter()
                    .any(|l| matches!(l.state, IntentLegState::Unknown)))
    });
    let mut r = registry(commands);
    r.active_intents.clear();
    for intent in intents.iter().filter(|i| i.active()) {
        *r.active_intents
            .entry(intent.account.name.clone())
            .or_default() += 1;
    }
    unresolved.set(!intents.is_empty());
}

/// Runs the conversion steps already queued, with `panic_accounts` as the accounts under a panic close: a step
/// of one of them submits no market order.
fn run_queued_jobs(
    jobs_rx: &mut mpsc::UnboundedReceiver<Job>,
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    trader_id: TraderId,
    meta: &Meta,
    accounts: &[AccountDef],
    out: &Output,
    panic_accounts: &[String],
) -> Result<(), String> {
    let env = Env {
        cache,
        trader_id,
        meta,
        accounts,
        out,
        panic_accounts,
    };
    while let Ok(job) = jobs_rx.try_recv() {
        convert(job, &env)?;
    }
    Ok(())
}

/// Waits, up to `limit`, until NautilusTrader's cache holds every quote of `sent`: the data engine has handed
/// them to the matching engines by then. A step that is not seen in time is simply looked at on the next one,
/// and a node that is stopping is not waited for.
async fn quotes_processed(
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    sent: &[(InstrumentId, u64)],
    limit: Duration,
    stopping: &dyn Fn() -> bool,
) {
    let started = tokio::time::Instant::now();
    while started.elapsed() < limit && !stopping() {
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
) -> Result<Option<EngineMessage>, String> {
    if !meta.stop_limit || meta.triggered_sent.get() {
        return Ok(None);
    }
    let Some(at) = history[..position]
        .iter()
        .position(|e| matches!(e, OrderEventAny::Triggered(_)))
    else {
        return Ok(None);
    };
    report(history, at, meta)
}

/// Whether any `stop_limit` order may still trigger without an event of its own to say so. The set only ever
/// holds such orders: one that triggered or closed is dropped here.
fn open_stop_limits(meta: &Meta, watch: &Watch) -> bool {
    let (Ok(meta), Ok(mut watch)) = (meta.try_borrow(), watch.try_borrow_mut()) else {
        return false;
    };
    watch.retain(|id| {
        meta.get(id)
            .is_some_and(|m| !m.triggered_sent.get() && !m.closed.get())
    });
    !watch.is_empty()
}

/// Reports every `triggered` found in the history of an open `stop_limit` order (see [`triggered_before`]); run
/// once per quote step, after NautilusTrader processed the step's quote, so an order that triggers and rests is
/// reported without waiting for another event. Only the orders of `watch` are looked at.
fn flush_triggered(
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    meta: &Meta,
    watch: &Watch,
    out: &Output,
) -> Result<(), String> {
    let (Ok(cache), Ok(meta), Ok(watch)) =
        (cache.try_borrow(), meta.try_borrow(), watch.try_borrow())
    else {
        return Ok(());
    };
    for id in watch.iter() {
        let Some(m) = meta.get(id) else {
            continue;
        };
        if m.triggered_sent.get() || m.closed.get() {
            continue;
        }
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
            && let Some(msg) = report(&history, at, m)?
        {
            out.report(msg, &order_as_of(&history, at)?, m)?;
        }
    }
    Ok(())
}

/// What a conversion step needs from the node thread.
struct Env<'a> {
    cache: &'a Rc<RefCell<nautilus_common::cache::Cache>>,
    trader_id: TraderId,
    meta: &'a Meta,
    accounts: &'a [AccountDef],
    out: &'a Output,
    /// The accounts a panic close (CLX) is acting on now: a conversion of one of them submits no market order.
    panic_accounts: &'a [String],
}

/// What a conversion step knows about the stop it converts.
struct Stop {
    command_id: String,
    account: AccountDef,
    symbol: String,
    commands: Commands,
}

impl Env<'_> {
    fn stop(&self, order: &ClientOrderId) -> Result<Stop, String> {
        let meta = self
            .meta
            .try_borrow()
            .map_err(|_| "the order table is borrowed during a conversion".to_owned())?;
        let m = meta
            .get(order)
            .ok_or_else(|| format!("converted order {order} has no record"))?;
        let account = self
            .accounts
            .iter()
            .find(|a| a.name == m.account)
            .cloned()
            .ok_or_else(|| {
                format!(
                    "converted order {order} is on unknown account {}",
                    m.account
                )
            })?;
        Ok(Stop {
            command_id: m.command_id.clone(),
            account,
            symbol: m.symbol.clone(),
            commands: Arc::clone(&m.commands),
        })
    }

    fn cached(&self, order: &ClientOrderId) -> Result<OrderAny, String> {
        self.cache
            .try_borrow()
            .map_err(|_| "the order cache is borrowed during a conversion".to_owned())?
            .order(order)
            .map(|o| o.clone())
            .ok_or_else(|| format!("converted order {order} is not in the cache"))
    }

    /// A `conversion` line of `stop`.
    #[allow(clippy::too_many_arguments)]
    fn line(
        &self,
        stop: &Stop,
        stage: ConversionStage,
        cause: &str,
        route: ConversionRoute,
        quantity: Option<String>,
        reduce_only: Option<bool>,
        reason: Option<String>,
    ) -> EngineMessage {
        EngineMessage::Conversion {
            stage,
            account: stop.account.name.clone(),
            order_command_id: stop.command_id.clone(),
            cause_command_id: cause.to_owned(),
            market_command_id: format!("{}{MARKET_ORDER_SUFFIX}", stop.command_id),
            route,
            quantity,
            reduce_only,
            reason,
        }
    }

    /// Whether a modify of `order` into the market is a pure exit that the venue's reduce-only protects: the
    /// account is `netting`, the account's open position on the instrument is opposite to the stop's side, and
    /// the stop's open quantity is at most the position's. The position is read from NautilusTrader's cache as
    /// of now.
    fn is_pure_exit(&self, account: &AccountDef, order: &OrderAny) -> bool {
        if account.ctrader || account.oms != Oms::Netting {
            return false;
        }
        let Ok(cache) = self.cache.try_borrow() else {
            return false;
        };
        let nautilus_account = AccountId::from(account.nautilus_account().as_str());
        let open = cache.positions_open(
            None,
            Some(&order.instrument_id()),
            None,
            Some(&nautilus_account),
            None,
        );
        let [position] = open.as_slice() else {
            return false;
        };
        let opposite = matches!(
            (position.side, order.order_side()),
            (PositionSide::Long, OrderSide::Sell) | (PositionSide::Short, OrderSide::Buy)
        );
        opposite && order.leaves_qty() <= position.quantity
    }

    /// Submits the market order of a conversion for `stop`: the order is registered under
    /// `<order_command_id>.m` like any submit, `announce` (the `conversion` line) goes out, and then the order
    /// is handed to NautilusTrader through the same dispatch a client's submit uses.
    fn place_market(
        &self,
        stop: &Stop,
        side: OrderSide,
        quantity: Quantity,
        reduce_only: bool,
        announce: EngineMessage,
    ) -> Result<(), String> {
        let market_command_id = format!("{}{MARKET_ORDER_SUFFIX}", stop.command_id);
        let client_order_id = {
            let mut registry = registry(&stop.commands);
            let id = registry.next_client_order_id();
            registry.commands.insert(
                command_key(&market_command_id),
                CommandEntry {
                    kind: CommandKind::Submit,
                    client_order_id: id.clone(),
                },
            );
            registry.orders.insert(
                id.clone(),
                OrderRecord {
                    account: stop.account.name.clone(),
                    symbol: stop.symbol.clone(),
                    order_type: OrderType::Market,
                    closed: false,
                    cancel: None,
                    modify: None,
                    converting: false,
                    closes_position: None,
                    close_origin: CloseOrigin::Client,
                    command_id: market_command_id.clone(),
                },
            );
            id
        };
        let id = ClientOrderId::from(client_order_id.as_str());
        let client_id = ClientId::new(stop.account.venue.as_str());
        let order = new_order(&OrderParams {
            account: &stop.account.name,
            command_id: &market_command_id,
            closes_position: None,
            stop_in_market: StopInMarket::Reject,
            trader_id: self.trader_id,
            strategy_id: StrategyId::from(STRATEGY_ID),
            instrument_id: instrument_id(&stop.symbol, &stop.account.venue),
            client_order_id: id,
            side,
            quantity,
            order_type: OrderType::Market,
            price: None,
            trigger_price: None,
            emulation_trigger: None,
            reduce_only,
            init_id: UUID4::new(),
            ts_init: UnixNanos::from(now_ns()),
        })
        .map_err(|e| match e {
            NewOrderError::MissingPrice(ty) => format!("{} order lacks a price", ty.as_str()),
            NewOrderError::Invalid(e) => format!("market order of a conversion: {e}"),
        })?;
        self.meta
            .try_borrow_mut()
            .map_err(|_| "the order table is borrowed during a conversion".to_owned())?
            .insert(
                id,
                OrderMeta::new(
                    &market_command_id,
                    &client_order_id,
                    &stop.commands,
                    &stop.account.name,
                    &stop.symbol,
                    OrderType::Market,
                    StopInMarket::Reject,
                ),
            );
        self.cache
            .try_borrow_mut()
            .map_err(|_| "the order cache is borrowed during a conversion".to_owned())?
            .add_order(order.clone(), None, Some(client_id), false)
            .map_err(|e| format!("market order of a conversion: {e}"))?;
        let _ = self.out.send(announce);
        dispatch_submit(&order, self.trader_id, client_id);
        Ok(())
    }
}

/// Runs one conversion step (`docs/protocol-v1.md` § Stop moved or placed into the market). An `Err` is an
/// invariant failure of the node thread, which stops the engine.
fn convert(job: Job, env: &Env) -> Result<(), String> {
    match job {
        Job::Start {
            order,
            cause,
            submit,
        } => {
            if is_panic_aborted(env, &order) {
                return Ok(());
            }
            let stop = env.stop(&order)?;
            let stopped = env.cached(&order)?;
            if env.panic_accounts.contains(&stop.account.name) {
                return abort_for_panic_close(env, &stop, &order, &cause, submit);
            }
            if submit {
                // No stop exists: the market order is for the submit's quantity.
                let announce = env.line(
                    &stop,
                    ConversionStage::Started,
                    &cause,
                    ConversionRoute::Direct,
                    Some(stopped.quantity().to_string()),
                    Some(false),
                    None,
                );
                mark_done(env, &order);
                return env.place_market(
                    &stop,
                    stopped.order_side(),
                    stopped.quantity(),
                    false,
                    announce,
                );
            }
            if stopped.is_closed() {
                // It ended between the rejection and this step: there is nothing to cancel or wait for.
                let _ = env.out.send(env.line(
                    &stop,
                    ConversionStage::Started,
                    &cause,
                    ConversionRoute::CancelFirst,
                    None,
                    None,
                    None,
                ));
                let _ = env.out.send(env.line(
                    &stop,
                    ConversionStage::Aborted,
                    &cause,
                    ConversionRoute::CancelFirst,
                    None,
                    None,
                    Some(closed_reason(&stopped)),
                ));
                mark_done(env, &order);
                return Ok(());
            }
            if env.is_pure_exit(&stop.account, &stopped) {
                // Reduce-only market and cancel, no wait between them: if the stop fills first, the venue
                // caps the reduce-only order at what is left of the position.
                let leaves = stopped.leaves_qty();
                let announce = env.line(
                    &stop,
                    ConversionStage::Started,
                    &cause,
                    ConversionRoute::Together,
                    Some(leaves.to_string()),
                    Some(true),
                    None,
                );
                mark_done(env, &order);
                env.place_market(&stop, stopped.order_side(), leaves, true, announce)?;
                dispatch_cancel(env.trader_id, &stop.account, &stopped);
                return Ok(());
            }
            let _ = env.out.send(env.line(
                &stop,
                ConversionStage::Started,
                &cause,
                ConversionRoute::CancelFirst,
                None,
                None,
                None,
            ));
            // Armed before the dispatch: NautilusTrader may answer the cancel synchronously.
            set_conversion(env, &order, Conversion::Waiting { cause });
            dispatch_cancel(env.trader_id, &stop.account, &stopped);
            Ok(())
        }
        Job::Canceled {
            order,
            cause,
            leaves,
        } => {
            if is_panic_aborted(env, &order) {
                return Ok(());
            }
            let stop = env.stop(&order)?;
            let stopped = env.cached(&order)?;
            if env.panic_accounts.contains(&stop.account.name) {
                return abort_for_panic_close(env, &stop, &order, &cause, false);
            }
            let Some(quantity) = leaves.as_deref().and_then(|q| Quantity::from_str(q).ok()) else {
                return Err(format!(
                    "the canceled stop {order} carries no leaves quantity"
                ));
            };
            let announce = env.line(
                &stop,
                ConversionStage::MarketSubmitted,
                &cause,
                ConversionRoute::CancelFirst,
                Some(quantity.to_string()),
                Some(false),
                None,
            );
            mark_done(env, &order);
            env.place_market(&stop, stopped.order_side(), quantity, false, announce)
        }
        Job::Abort {
            order,
            cause,
            reason,
        } => {
            if is_panic_aborted(env, &order) {
                return Ok(());
            }
            let stop = env.stop(&order)?;
            let _ = env.out.send(env.line(
                &stop,
                ConversionStage::Aborted,
                &cause,
                ConversionRoute::CancelFirst,
                None,
                None,
                Some(reason),
            ));
            Ok(())
        }
    }
}

/// Ends a conversion step without submitting its market order because a panic close is acting on the account:
/// the `conversion` line says `aborted` with the reason `panic_close`.
fn abort_for_panic_close(
    env: &Env,
    stop: &Stop,
    order: &ClientOrderId,
    cause: &str,
    submit: bool,
) -> Result<(), String> {
    let route = if submit {
        ConversionRoute::Direct
    } else {
        ConversionRoute::CancelFirst
    };
    let _ = env.out.send(env.line(
        stop,
        ConversionStage::Aborted,
        cause,
        route,
        None,
        None,
        Some("panic_close".into()),
    ));
    set_conversion(env, order, Conversion::PanicAborted);
    // The stop stays open for the panic close's cancel and for clients: no conversion step is left for it.
    if let Some(record) = registry(&stop.commands).orders.get_mut(order.as_str()) {
        record.converting = false;
    }
    Ok(())
}

/// Whether a panic close already ended the conversion of `order` (its `conversion` line said `aborted`): a step
/// still queued for it does nothing, whatever the panic close's state now.
fn is_panic_aborted(env: &Env, order: &ClientOrderId) -> bool {
    env.meta
        .try_borrow()
        .ok()
        .and_then(|meta| {
            meta.get(order)
                .map(|m| *m.conversion.borrow() == Conversion::PanicAborted)
        })
        .unwrap_or(false)
}

/// Why a conversion found its stop already closed.
fn closed_reason(order: &OrderAny) -> String {
    match order.status() {
        OrderStatus::Filled => "stop_filled".to_owned(),
        other => wire_status(other).map_or_else(|e| e, |s| format!("stop_{}", status_name(s))),
    }
}

fn set_conversion(env: &Env, order: &ClientOrderId, state: Conversion) {
    if let Ok(meta) = env.meta.try_borrow()
        && let Some(m) = meta.get(order)
    {
        *m.conversion.borrow_mut() = state;
    }
}

fn mark_done(env: &Env, order: &ClientOrderId) {
    set_conversion(env, order, Conversion::Done);
}

/// Answers a submit that never reached NautilusTrader with `error` and releases its reservation.
pub fn reject(spec: &SubmitSpec, out: &Output, message: String) {
    {
        let mut registry = registry(&spec.commands);
        registry.commands.remove(&command_key(&spec.command_id));
        registry.orders.remove(&spec.client_order_id);
    }
    let _ = out.refuse(
        EngineMessage::Error {
            command_id: Some(spec.command_id.clone()),
            code: ErrorCode::InvalidValue,
            message,
        },
        &[&spec.account.name],
        CommandKind::Submit,
    );
}

/// Answers a cancel or modify that never reached NautilusTrader with `error` and releases its reservation and
/// its place as the order's command in flight.
#[allow(clippy::too_many_arguments)]
fn refuse(
    commands: &Commands,
    command_id: &str,
    client_order_id: &str,
    account: &str,
    kind: CommandKind,
    out: &Output,
    code: ErrorCode,
    message: String,
) {
    {
        let mut registry = registry(commands);
        registry.commands.remove(&command_key(command_id));
        if let Some(record) = registry.orders.get_mut(client_order_id) {
            let slot = match kind {
                CommandKind::Cancel => &mut record.cancel,
                CommandKind::Modify => &mut record.modify,
                CommandKind::Submit
                | CommandKind::ClosePosition
                | CommandKind::PanicClose
                | CommandKind::CancelExternal => {
                    return;
                }
            };
            if slot.as_deref() == Some(command_id) {
                *slot = None;
            }
        }
    }
    let _ = out.refuse(
        EngineMessage::Error {
            command_id: Some(command_id.to_owned()),
            code,
            message,
        },
        &[account],
        kind,
    );
}

fn refuse_if_intent(
    commands: &Commands,
    command_id: &str,
    client_order_id: &str,
    account: &str,
    kind: CommandKind,
    out: &Output,
) -> bool {
    let released = {
        let r = registry(commands);
        r.orders
            .get(client_order_id)
            .is_some_and(|o| r.netting_commands.contains_key(&command_key(&o.command_id)))
    };
    if released {
        refuse(
            commands,
            command_id,
            client_order_id,
            account,
            kind,
            out,
            ErrorCode::InvalidState,
            "cancel_order and modify_order cannot change a released netting intent".into(),
        );
    }
    released
}

/// The reason a cancel or modify of a stop that is being converted to a market order is refused. Shared with
/// the server's reservation so both answer alike.
pub fn converting_message(client_order_id: &str) -> String {
    format!("order {client_order_id} is being converted to a market order")
}

/// Refuses a cancel or modify that was reserved before a conversion began and reaches the node thread while
/// the order is `converting`; releases its reservation. `true` when it was refused.
fn refuse_if_converting(
    commands: &Commands,
    command_id: &str,
    client_order_id: &str,
    account: &str,
    kind: CommandKind,
    out: &Output,
) -> bool {
    let converting = registry(commands)
        .orders
        .get(client_order_id)
        .is_some_and(|record| record.converting);
    if converting {
        refuse(
            commands,
            command_id,
            client_order_id,
            account,
            kind,
            out,
            ErrorCode::InvalidState,
            converting_message(client_order_id),
        );
    }
    converting
}

/// The cached order a cancel or modify applies to, or the refusal that answers it.
fn open_order(
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    client_order_id: &ClientOrderId,
) -> Result<OrderAny, (ErrorCode, String)> {
    let order = cache.borrow().order(client_order_id).map(|o| o.clone());
    match order {
        None => Err((
            ErrorCode::UnknownOrder,
            format!("order {client_order_id} is not known to NautilusTrader"),
        )),
        Some(order) if order.is_closed() => Err((
            ErrorCode::InvalidState,
            format!("order {client_order_id} is closed ({:?})", order.status()),
        )),
        Some(order) => Ok(order),
    }
}

fn cancel(
    spec: &CancelSpec,
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    trader_id: TraderId,
    out: &Output,
) {
    if refuse_if_intent(
        &spec.commands,
        &spec.command_id,
        &spec.client_order_id,
        &spec.account.name,
        CommandKind::Cancel,
        out,
    ) {
        return;
    }
    if refuse_if_converting(
        &spec.commands,
        &spec.command_id,
        &spec.client_order_id,
        &spec.account.name,
        CommandKind::Cancel,
        out,
    ) {
        return;
    }
    if cache
        .borrow()
        .order(&ClientOrderId::from(spec.client_order_id.as_str()))
        .is_some_and(|o| o.is_primary() && o.status() == OrderStatus::Released)
    {
        refuse(
            &spec.commands,
            &spec.command_id,
            &spec.client_order_id,
            &spec.account.name,
            CommandKind::Cancel,
            out,
            ErrorCode::InvalidState,
            "order has been released into a netting intent".into(),
        );
        return;
    }
    let client_order_id = ClientOrderId::from(spec.client_order_id.as_str());
    let order = match open_order(cache, &client_order_id) {
        Ok(order) => order,
        Err((code, message)) => {
            refuse(
                &spec.commands,
                &spec.command_id,
                &spec.client_order_id,
                &spec.account.name,
                CommandKind::Cancel,
                out,
                code,
                message,
            );
            return;
        }
    };
    let _ = out.send(EngineMessage::CommandReceived {
        command_id: spec.command_id.clone(),
        client_order_id: spec.client_order_id.clone(),
        duplicate: false,
    });
    dispatch_cancel(trader_id, &spec.account, &order);
}

fn external_account<'a>(order: &OrderAny, accounts: &'a [AccountDef]) -> Option<&'a AccountDef> {
    accounts.iter().find(|a| {
        order.instrument_id().venue == Venue::new(&a.venue)
            && order
                .account_id()
                .is_none_or(|id| id == AccountId::from(a.nautilus_account().as_str()))
    })
}

/// A complete projection of the cached order, after NautilusTrader applied its event.
fn external_order_message(
    order: &OrderAny,
    account: &AccountDef,
    commands: &Commands,
) -> EngineMessage {
    use tickbrew_proto::{ExternalCancelState, ExternalOrderState};
    let refusals = cancel_refusals(order);
    let (cancel, owner) = {
        let mut r = registry(commands);
        let cancel =
            r.external_cancel
                .get_mut(&order.client_order_id())
                .map(|(cancel, baseline)| {
                    if cancel.state == ExternalCancelState::Pending && refusals.len() > *baseline {
                        cancel.state = ExternalCancelState::Rejected;
                        cancel.reason = refusals.last().cloned();
                    }
                    cancel.clone()
                });
        (cancel, order_owner(&r, &account.name, order))
    };
    let order_type = match order.order_type() {
        nautilus_model::enums::OrderType::Market => "market".into(),
        nautilus_model::enums::OrderType::Limit => "limit".into(),
        nautilus_model::enums::OrderType::StopMarket => "stop".into(),
        nautilus_model::enums::OrderType::StopLimit => "stop_limit".into(),
        other => other.to_string().to_lowercase(),
    };
    EngineMessage::ExternalOrder {
        account: account.name.clone(),
        symbol: order.instrument_id().symbol.to_string(),
        order_id: order.client_order_id().to_string(),
        venue_order_id: order.venue_order_id().map(|id| id.to_string()),
        owner,
        side: match order.order_side() {
            OrderSide::Buy => Side::Buy,
            OrderSide::Sell => Side::Sell,
        },
        order_type,
        quantity: order.quantity().to_string(),
        filled_qty: order.filled_qty().to_string(),
        price: order.price().map(|p| p.to_string()),
        trigger_price: order.trigger_price().map(|p| p.to_string()),
        state: match order.status() {
            OrderStatus::Canceled => ExternalOrderState::Canceled,
            OrderStatus::Filled => ExternalOrderState::Filled,
            OrderStatus::Expired => ExternalOrderState::Expired,
            OrderStatus::Rejected | OrderStatus::Denied => ExternalOrderState::Rejected,
            _ => ExternalOrderState::Working,
        },
        reduce_only: order.is_reduce_only(),
        cancel,
        ts_event: order.last_event().clone().into_boxed().ts_event().as_u64(),
    }
}

fn subscribe_external_reports(
    meta: Meta,
    cache: Rc<RefCell<nautilus_common::cache::Cache>>,
    accounts: Vec<AccountDef>,
    commands: Commands,
    out: Output,
    fatal: Fatal,
) {
    let last: RefCell<HashMap<ClientOrderId, EngineMessage>> = RefCell::default();
    msgbus::subscribe_order_events(
        "events.order.*".into(),
        TypedHandler::from_with_id(
            format!("tickbrew-external-orders-{}", UUID4::new()),
            move |event: &OrderEventAny| {
                if fatal.raised() {
                    return;
                }
                let id = event.client_order_id();
                {
                    let Ok(meta) = meta.try_borrow() else {
                        fatal.raise("the order table is borrowed while an external order event is published".into());
                        return;
                    };
                    if meta.contains_key(&id) {
                        return;
                    }
                }
                let order = {
                    let Ok(cache) = cache.try_borrow() else {
                        fatal.raise("the order cache is borrowed while an external order event is published".into());
                        return;
                    };
                    let Some(order) = cache.order(&id) else {
                        return;
                    };
                    if !order.events().contains(&event) {
                        return;
                    }
                    order.clone()
                };
                let Some(account) = external_account(&order, &accounts) else {
                    return;
                };
                let message = external_order_message(&order, account, &commands);
                let Ok(mut last) = last.try_borrow_mut() else {
                    fatal.raise("the external order report table is borrowed while an order event is published".into());
                    return;
                };
                if last.get(&id) != Some(&message) {
                    last.insert(id, message.clone());
                    drop(last);
                    let _ = out.send(message);
                }
            },
        ),
        None,
    );
}

fn cancel_external(spec: &CancelSpec, authority: Authority, env: &ClxEnv) {
    let id = ClientOrderId::from(spec.client_order_id.as_str());
    let result = (|| {
        let cache = env.cache.borrow();
        let order = cache.order(&id).ok_or((
            ErrorCode::UnknownOrder,
            format!("account {} has no order {id}", spec.account.name),
        ))?;
        if external_account(&order, std::slice::from_ref(&spec.account)).is_none() {
            return Err((
                ErrorCode::UnknownOrder,
                format!("account {} has no order {id}", spec.account.name),
            ));
        }
        if env.meta.borrow().contains_key(&id) {
            return Err((
                ErrorCode::UnknownOrder,
                format!("order {id} belongs to TickBrew's flow; use cancel_order"),
            ));
        }
        if order.is_closed()
            || order.status() == OrderStatus::PendingCancel
            || env.external_cancels.borrow().get(&id) == Some(&cancel_refusals(&order).len())
        {
            return Err((
                ErrorCode::InvalidState,
                format!("order {id} is closed or a cancel is already in flight"),
            ));
        }
        if authority == Authority::Own
            && clx_order_owner(&spec.commands, &spec.account.name, &order) != Owner::Tickbrew
        {
            return Err((
                ErrorCode::NotOwned,
                format!("order {id} is not owned by TickBrew"),
            ));
        }
        Ok(order.clone())
    })();
    let order = match result {
        Ok(order) => order,
        Err((code, message)) => {
            registry(&spec.commands)
                .commands
                .remove(&command_key(&spec.command_id));
            let _ = env.out.refuse(
                EngineMessage::Error {
                    command_id: Some(spec.command_id.clone()),
                    code,
                    message,
                },
                &[&spec.account.name],
                CommandKind::CancelExternal,
            );
            return;
        }
    };
    let baseline = cancel_refusals(&order).len();
    env.external_cancels.borrow_mut().insert(id, baseline);
    registry(&spec.commands).external_cancel.insert(
        id,
        (
            tickbrew_proto::ExternalCancel {
                command_id: spec.command_id.clone(),
                state: tickbrew_proto::ExternalCancelState::Pending,
                reason: None,
            },
            baseline,
        ),
    );
    let _ = env.out.send(EngineMessage::CommandReceived {
        command_id: spec.command_id.clone(),
        client_order_id: id.to_string(),
        duplicate: false,
    });
    let _ = env.out.send(external_order_message(
        &order,
        &spec.account,
        &spec.commands,
    ));
    dispatch_cancel(env.trader_id, &spec.account, &order);
}

/// Hands a cancel of `order` to NautilusTrader. The command path of a client's cancel and of a conversion's own
/// cancel.
fn dispatch_cancel(trader_id: TraderId, account: &AccountDef, order: &OrderAny) {
    let cmd = CancelOrder::new(
        trader_id,
        Some(ClientId::new(account.venue.as_str())),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        order.venue_order_id(),
        UUID4::new(),
        UnixNanos::from(now_ns()),
        None,
        None,
    );
    // The risk engine only checks submits and modifies: NautilusTrader's own strategies send a cancel straight
    // to the execution engine, and the risk engine refuses to handle one. An order the emulator holds is
    // canceled by the emulator, as NautilusTrader's Strategy does (`strategy/mod.rs`, `cancel_order`).
    let endpoint = if held_by_emulator(order) {
        MessagingSwitchboard::order_emulator_execute()
    } else {
        MessagingSwitchboard::exec_engine_execute()
    };
    msgbus::send_trading_command(endpoint, TradingCommand::CancelOrder(cmd));
}

fn modify(
    spec: &ModifySpec,
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    trader_id: TraderId,
    meta: &Meta,
    out: &Output,
) {
    if refuse_if_intent(
        &spec.commands,
        &spec.command_id,
        &spec.client_order_id,
        &spec.account.name,
        CommandKind::Modify,
        out,
    ) {
        return;
    }
    if refuse_if_converting(
        &spec.commands,
        &spec.command_id,
        &spec.client_order_id,
        &spec.account.name,
        CommandKind::Modify,
        out,
    ) {
        return;
    }
    if cache
        .borrow()
        .order(&ClientOrderId::from(spec.client_order_id.as_str()))
        .is_some_and(|o| o.is_primary() && o.status() == OrderStatus::Released)
    {
        refuse(
            &spec.commands,
            &spec.command_id,
            &spec.client_order_id,
            &spec.account.name,
            CommandKind::Modify,
            out,
            ErrorCode::InvalidState,
            "order has been released into a netting intent".into(),
        );
        return;
    }
    let client_order_id = ClientOrderId::from(spec.client_order_id.as_str());
    let order = match open_order(cache, &client_order_id) {
        Ok(order) => order,
        Err((code, message)) => {
            refuse(
                &spec.commands,
                &spec.command_id,
                &spec.client_order_id,
                &spec.account.name,
                CommandKind::Modify,
                out,
                code,
                message,
            );
            return;
        }
    };
    let _ = out.send(EngineMessage::CommandReceived {
        command_id: spec.command_id.clone(),
        client_order_id: spec.client_order_id.clone(),
        duplicate: false,
    });
    // Remembered before the dispatch: NautilusTrader may refuse the modify synchronously.
    if let Some(m) = meta.borrow().get(&client_order_id) {
        m.modify_policy
            .borrow_mut()
            .insert(spec.command_id.clone(), spec.stop_in_market);
    }
    let cmd = ModifyOrder::new(
        trader_id,
        Some(ClientId::new(spec.account.venue.as_str())),
        StrategyId::from(STRATEGY_ID),
        order.instrument_id(),
        client_order_id,
        order.venue_order_id(),
        spec.quantity,
        spec.price,
        spec.trigger_price,
        UUID4::new(),
        UnixNanos::from(now_ns()),
        None,
        None,
    );
    // An order the emulator holds is modified by the emulator, as NautilusTrader's Strategy does.
    let endpoint = if held_by_emulator(&order) {
        MessagingSwitchboard::order_emulator_execute()
    } else {
        MessagingSwitchboard::risk_engine_execute()
    };
    msgbus::send_trading_command(endpoint, TradingCommand::ModifyOrder(cmd));
}

/// Whether the order's cancels and modifies go to the `OrderEmulator`: NautilusTrader's Strategy sends them
/// there for an order with an emulation trigger or that is emulated (`strategy/mod.rs`).
pub(super) fn held_by_emulator(order: &OrderAny) -> bool {
    !left_emulator(order) && (order.emulation_trigger().is_some() || order.is_emulated())
}

const ACCOUNT_TAG: &str = "tickbrew.account=";
const COMMAND_TAG: &str = "tickbrew.command=";
const CLOSES_TAG: &str = "tickbrew.closes=";
const INTENT_TAG: &str = "tickbrew.intent=";
const LEGS_TAG: &str = "tickbrew.legs=";
const POLICY_TAG: &str = "tickbrew.stop_in_market=";
const CUT_REVERSAL_OFF_REASON: &str = "cut: reversal is off";

pub(super) struct OrderTags {
    pub(super) account: Option<String>,
    command_id: String,
    pub(super) closes_position: Option<String>,
    stop_in_market: StopInMarket,
    intent: Option<String>,
    legs: Option<usize>,
}

pub(super) fn parse_order_tags(order: &OrderAny) -> Option<OrderTags> {
    let tags = order.tags()?;
    let value = |prefix| {
        tags.iter()
            .find_map(|t| t.as_str().strip_prefix(prefix))
            .filter(|s| !s.is_empty())
    };
    Some(OrderTags {
        account: value(ACCOUNT_TAG).map(str::to_owned),
        command_id: value(COMMAND_TAG)?.into(),
        intent: value(INTENT_TAG).map(str::to_owned),
        legs: value(LEGS_TAG)
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&n| n > 0),
        closes_position: value(CLOSES_TAG).map(str::to_owned),
        stop_in_market: if value(POLICY_TAG) == Some("market") {
            StopInMarket::Market
        } else {
            StopInMarket::Reject
        },
    })
}

fn restored_intent_identity<'a>(order: &OrderAny, tags: &'a OrderTags) -> Option<&'a str> {
    tags.intent.as_deref().or_else(|| {
        (order
            .exec_algorithm_id()
            .is_some_and(|id| id.as_str() == NETTING_ALGORITHM_ID)
            && (order.is_spawned() || left_emulator(order)))
        .then_some("submit")
    })
}

fn restored_order_type(order: &OrderAny) -> Result<OrderType, String> {
    match order.init_event().order_type {
        nautilus_model::enums::OrderType::Market => Ok(OrderType::Market),
        nautilus_model::enums::OrderType::Limit => Ok(OrderType::Limit),
        nautilus_model::enums::OrderType::StopMarket => Ok(OrderType::Stop),
        nautilus_model::enums::OrderType::StopLimit => Ok(OrderType::StopLimit),
        _ => Err(format!(
            "unsupported restored order type: {}",
            order.client_order_id()
        )),
    }
}

fn order_snapshot(order: &OrderAny, meta: &OrderMeta) -> Result<EngineMessage, String> {
    let ty = restored_order_type(order)?;
    let init = order.init_event();
    let (mut quantity, mut price, mut trigger_price) =
        (init.quantity, init.price, init.trigger_price);
    // Release replaces the order's operational type and prices. The submitted intent ends at that boundary.
    for event in order.events().into_iter().skip(1) {
        match event {
            OrderEventAny::Released(_) => break,
            OrderEventAny::Updated(update) => {
                quantity = update.quantity;
                if update.price.is_some() {
                    price = update.price;
                }
                if update.trigger_price.is_some() {
                    trigger_price = update.trigger_price;
                }
            }
            _ => {}
        }
    }
    let closes_position = closing_position(order, meta);
    let custody = custody_as_of(order);
    let reason =
        match order.status() {
            OrderStatus::Denied | OrderStatus::Rejected => order
                .events()
                .into_iter()
                .rev()
                .find_map(|event| match event {
                    OrderEventAny::Denied(e) => Some(e.reason.to_string()),
                    OrderEventAny::Rejected(e) => Some(e.reason.to_string()),
                    _ => None,
                }),
            _ => None,
        };
    let last = order.last_event().clone().into_boxed();
    Ok(EngineMessage::OrderSnapshot {
        command_id: meta.command_id.clone(),
        account: meta.account.clone(),
        symbol: meta.symbol.clone(),
        client_order_id: order.client_order_id().to_string(),
        venue_order_id: order.venue_order_id().map(|v| v.to_string()),
        side: match order.order_side() {
            OrderSide::Buy => Side::Buy,
            OrderSide::Sell => Side::Sell,
        },
        order_type: ty,
        quantity: quantity.to_string(),
        price: matches!(ty, OrderType::Limit | OrderType::StopLimit)
            .then_some(price)
            .flatten()
            .map(|v| v.to_string()),
        trigger_price: matches!(ty, OrderType::Stop | OrderType::StopLimit)
            .then_some(trigger_price)
            .flatten()
            .map(|v| v.to_string()),
        // Only an abandoned primary is restored as `initialized`: it had been released.
        status: match order.status() {
            OrderStatus::Initialized => WireStatus::Released,
            status => wire_status(status)?,
        },
        filled_qty: if order.filled_qty().is_zero() {
            "0".into()
        } else {
            order.filled_qty().to_string()
        },
        avg_px: if order.filled_qty().is_zero() {
            None
        } else {
            order.avg_px().map(average)
        },
        custody,
        stop_in_market: (!meta.local
            && custody == Custody::Venue
            && order.exec_algorithm_id().is_none()
            && closes_position.is_none()
            && matches!(ty, OrderType::Stop | OrderType::StopLimit))
        .then_some(meta.stop_in_market),
        reduce_only: order.is_reduce_only() || closes_position.is_some(),
        closes_position,
        reason,
        ts_event: last.ts_event().as_u64(),
        ts_init: last.ts_init().as_u64(),
    })
}

fn is_conversion_active(conversion: &Conversion) -> bool {
    matches!(
        conversion,
        Conversion::Queued { .. } | Conversion::Waiting { .. } | Conversion::MarketQueued { .. }
    )
}

fn cut_reversal_off_primary(order: &OrderAny) -> bool {
    order.is_primary()
        && order.status() == OrderStatus::Denied
        && order
            .events()
            .into_iter()
            .rev()
            .find_map(|event| match event {
                OrderEventAny::Denied(e) => Some(e.reason.as_str()),
                _ => None,
            })
            == Some(CUT_REVERSAL_OFF_REASON)
}

/// Whether a cached order counts toward the plan's `tickbrew.legs` total after a restart.
/// A held primary enters the cache at submit without `tickbrew.legs` and receives that tag only
/// when sent; an unsent primary does not count as a sent leg unless it was deliberately cut
/// (`cut: reversal is off`) as part of a finished plan.
fn counts_as_cached_leg(order: &OrderAny, leg_count: Option<usize>) -> bool {
    !order.is_primary() || leg_count.is_some() || cut_reversal_off_primary(order)
}

/// Gathers the node-side facts for a `query_command` without mutating any engine state.
fn build_query_answer(
    command_id: String,
    account: String,
    commands: &Commands,
    cache: &nautilus_common::cache::Cache,
    meta: &Meta,
    intents: &[MarketIntent],
) -> QueryAnswer {
    let key = command_key(&command_id);
    let base_key = key.strip_suffix(MARKET_ORDER_SUFFIX);
    let is_market_query = base_key.is_some();
    let market_key = (!is_market_query).then(|| format!("{key}{MARKET_ORDER_SUFFIX}"));

    let (mut wrong_kind, mut other_account, mut reserved_for_account) = (false, false, false);
    {
        let r = registry(commands);
        if let Some(entry) = r.commands.get(&key) {
            match entry.kind {
                CommandKind::Submit => {
                    let owner = r
                        .netting_commands
                        .get(&key)
                        .or_else(|| r.orders.get(&entry.client_order_id).map(|o| &o.account))
                        .or_else(|| {
                            r.orders
                                .values()
                                .find(|o| command_key(&o.command_id) == key)
                                .map(|o| &o.account)
                        });
                    if owner.is_some_and(|a| a != &account) {
                        other_account = true;
                    } else if owner.is_some_and(|a| a == &account) {
                        reserved_for_account = true;
                    }
                }
                CommandKind::ClosePosition => {
                    let owner = r
                        .close_keys
                        .get(&key)
                        .map(|(a, _, _)| a)
                        .or_else(|| r.netting_commands.get(&key))
                        .or_else(|| r.orders.get(&entry.client_order_id).map(|o| &o.account))
                        .or_else(|| {
                            r.orders
                                .values()
                                .find(|o| command_key(&o.command_id) == key)
                                .map(|o| &o.account)
                        });
                    if owner.is_some_and(|a| a != &account) {
                        other_account = true;
                    } else if owner.is_some_and(|a| a == &account) {
                        reserved_for_account = true;
                    }
                }
                CommandKind::Cancel | CommandKind::Modify => {
                    let owner = r
                        .orders
                        .get(&entry.client_order_id)
                        .map(|o| o.account.as_str());
                    if owner == Some(account.as_str()) {
                        wrong_kind = true;
                    } else if owner.is_some() {
                        other_account = true;
                    }
                }
                CommandKind::CancelExternal => {
                    let owner = serde_json::from_str::<(String, String)>(&entry.client_order_id)
                        .ok()
                        .map(|(a, _)| a);
                    if owner.as_deref() == Some(account.as_str()) {
                        wrong_kind = true;
                    } else if owner.is_some() {
                        other_account = true;
                    }
                }
                CommandKind::PanicClose => {
                    if let Some(accounts) = r.clx_accounts.get(&key) {
                        if accounts.iter().any(|a| a == &account) {
                            wrong_kind = true;
                        } else {
                            other_account = true;
                        }
                    }
                }
            }
        } else if let Some(stop_key) = base_key
            && let Some(stop_entry) = r.commands.get(stop_key)
        {
            let stop_owner = r
                .orders
                .get(&stop_entry.client_order_id)
                .map(|o| o.account.as_str());
            if stop_owner.is_some_and(|a| a != account.as_str()) {
                other_account = true;
            }
        }
    }

    if other_account || wrong_kind {
        return QueryAnswer {
            command_id,
            account,
            is_market_query,
            wrong_kind,
            other_account,
            reserved_for_account: false,
            in_progress: false,
            snapshots: Vec::new(),
            closed_orders: Vec::new(),
            missing_plan_legs: false,
            last_ts_event: 0,
        };
    }

    let mut in_progress = !is_market_query
        && intents
            .iter()
            .any(|i| i.account.name == account && command_key(&i.command_id) == key && i.active());

    let matches_cmd = |order_cmd: &str| {
        let k = command_key(order_cmd);
        k == key || market_key.as_deref() == Some(k.as_str())
    };

    let meta_table = meta.borrow();
    if let Some(stop_key) = base_key
        && meta_table.values().any(|m| {
            m.account == account
                && command_key(&m.command_id) == stop_key
                && is_conversion_active(&m.conversion.borrow())
        })
    {
        in_progress = true;
    }

    let mut collected: Vec<(bool, String, bool, EngineMessage)> = Vec::new();
    let mut expected_legs: Option<usize> = None;
    let mut cached_legs: usize = 0;
    let mut last_ts_event: u64 = 0;
    for order in cache.orders(None, None, None, None, None) {
        let cid = order.client_order_id();
        if let Some(m) = meta_table.get(&cid) {
            if m.account != account || !matches_cmd(&m.command_id) {
                continue;
            }
            if !is_market_query && command_key(&m.command_id) == key {
                let leg_count = parse_order_tags(&order).and_then(|t| t.legs);
                if counts_as_cached_leg(&order, leg_count) {
                    cached_legs += 1;
                }
                last_ts_event = last_ts_event.max(order.last_event().ts_event().as_u64());
                if let Some(n) = leg_count {
                    expected_legs = Some(expected_legs.map_or(n, |cur| cur.max(n)));
                }
            }
            if !order.is_closed() {
                in_progress = true;
            }
            if !is_market_query
                && command_key(&m.command_id) == key
                && is_conversion_active(&m.conversion.borrow())
            {
                in_progress = true;
            }
            if (order.status() != OrderStatus::Initialized || abandoned_primary(&order))
                && let Ok(snap) = order_snapshot(&order, m)
            {
                collected.push((
                    command_key(&m.command_id) != key,
                    cid.to_string(),
                    order.is_closed(),
                    snap,
                ));
            }
        } else {
            // Orders restored from `cache_database` without metadata (closed orders, and open
            // `Initialized` orders skipped by `rebuild_orders`) are read directly from NautilusTrader's cache.
            let Some(tags) = parse_order_tags(&order) else {
                continue;
            };
            if tags.account.as_deref() != Some(account.as_str()) || !matches_cmd(&tags.command_id) {
                continue;
            }
            if !is_market_query && command_key(&tags.command_id) == key {
                if counts_as_cached_leg(&order, tags.legs) {
                    cached_legs += 1;
                }
                last_ts_event = last_ts_event.max(order.last_event().ts_event().as_u64());
                if let Some(n) = tags.legs {
                    expected_legs = Some(expected_legs.map_or(n, |cur| cur.max(n)));
                }
            }
            if !order.is_closed() {
                in_progress = true;
                continue;
            }
            if order.status() == OrderStatus::Initialized && !abandoned_primary(&order) {
                continue;
            }
            let Ok(ty) = restored_order_type(&order) else {
                continue;
            };
            let symbol = order.instrument_id().symbol.to_string();
            let mut temp = OrderMeta::new(
                &tags.command_id,
                cid.as_str(),
                commands,
                &account,
                &symbol,
                ty,
                tags.stop_in_market,
            );
            if held_by_emulator(&order)
                || (order.is_primary()
                    && order
                        .exec_algorithm_id()
                        .is_some_and(|id| id.as_str() == NETTING_ALGORITHM_ID))
                || order
                    .events()
                    .iter()
                    .any(|e| matches!(e, OrderEventAny::Emulated(_) | OrderEventAny::Released(_)))
            {
                temp = temp.held_locally();
            }
            temp.restored_position = cache
                .position_id(&cid)
                .and_then(|pid| cache.position(pid).map(|p| (pid.to_string(), p.entry)));
            if let Ok(snap) = order_snapshot(&order, &temp) {
                collected.push((
                    command_key(&tags.command_id) != key,
                    cid.to_string(),
                    true,
                    snap,
                ));
            }
        }
    }
    collected.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    let mut snapshots = Vec::with_capacity(collected.len());
    let mut closed_orders = Vec::new();
    for (_, cid, closed, snap) in collected {
        if closed {
            closed_orders.push(cid);
        }
        snapshots.push(snap);
    }

    QueryAnswer {
        command_id,
        account,
        is_market_query,
        wrong_kind,
        other_account,
        reserved_for_account,
        in_progress,
        snapshots,
        closed_orders,
        missing_plan_legs: expected_legs.is_some_and(|expected| cached_legs < expected),
        last_ts_event,
    }
}

fn rebuild_orders(
    cache: &nautilus_common::cache::Cache,
    accounts: &[AccountDef],
    commands: &Commands,
    meta: &Meta,
    watch: &Watch,
) -> Result<Vec<EngineMessage>, String> {
    let mut snapshots = Vec::new();
    for order in cache.orders(None, None, None, None, None) {
        if order.is_closed() {
            continue;
        }
        let Some(tags) = parse_order_tags(&order) else {
            eprintln!(
                "restored untagged open order {} is not reported",
                order.client_order_id()
            );
            continue;
        };
        let Some(account) = accounts
            .iter()
            .find(|a| tags.account.as_deref() == Some(a.name.as_str()))
        else {
            eprintln!(
                "restored order {} has no configured tickbrew.account and is not reported",
                order.client_order_id()
            );
            continue;
        };
        if order.status() == OrderStatus::Initialized && !abandoned_primary(&order) {
            eprintln!(
                "restored initialized order {} is not reported",
                order.client_order_id()
            );
            continue;
        }
        let id = order.client_order_id();
        let symbol = order.instrument_id().symbol.to_string();
        let ty = restored_order_type(&order)?;
        let mut m = OrderMeta::new(
            &tags.command_id,
            id.as_str(),
            commands,
            &account.name,
            &symbol,
            ty,
            tags.stop_in_market,
        );
        if held_by_emulator(&order)
            || (order.is_primary()
                && order
                    .exec_algorithm_id()
                    .is_some_and(|id| id.as_str() == NETTING_ALGORITHM_ID))
            || order
                .events()
                .iter()
                .any(|e| matches!(e, OrderEventAny::Emulated(_) | OrderEventAny::Released(_)))
        {
            m = m.held_locally();
        }
        m.handled.set(order.events().len());
        m.triggered_sent.set(
            order
                .events()
                .iter()
                .any(|e| matches!(e, OrderEventAny::Triggered(_))),
        );
        if m.stop_limit && !m.local && !m.triggered_sent.get() {
            watch.borrow_mut().insert(id);
        }
        let intent = restored_intent_identity(&order, &tags);
        m.restored_position = cache
            .position_id(&id)
            .and_then(|id| cache.position(id).map(|p| (id.to_string(), p.entry)));
        let closes_position = closing_position(&order, &m);
        {
            let mut r = registry(commands);
            r.commands.insert(
                command_key(&tags.command_id),
                CommandEntry {
                    kind: if intent.is_some_and(|i| i != "submit")
                        || (intent.is_none() && tags.closes_position.is_some())
                    {
                        CommandKind::ClosePosition
                    } else {
                        CommandKind::Submit
                    },
                    client_order_id: if intent.is_some() {
                        String::new()
                    } else {
                        id.to_string()
                    },
                },
            );
            if let Some(identity) = intent {
                let key = command_key(&tags.command_id);
                r.netting_commands.insert(key.clone(), account.name.clone());
                if identity != "submit" {
                    r.close_keys.insert(
                        key,
                        (
                            account.name.clone(),
                            format!("virtual-{symbol}"),
                            match identity {
                                "keep_long" => Some(WireSide::Long),
                                "keep_short" => Some(WireSide::Short),
                                _ => None,
                            },
                        ),
                    );
                }
            }
            r.orders.insert(
                id.to_string(),
                OrderRecord {
                    account: account.name.clone(),
                    symbol,
                    order_type: ty,
                    closed: false,
                    cancel: None,
                    modify: None,
                    converting: false,
                    closes_position,
                    close_origin: CloseOrigin::Client,
                    command_id: tags.command_id,
                },
            );
        }
        snapshots.push(order_snapshot(&order, &m)?);
        meta.borrow_mut().insert(id, m);
    }
    Ok(snapshots)
}

/// What a new NautilusTrader order is built from.
struct OrderParams<'a> {
    account: &'a str,
    command_id: &'a str,
    closes_position: Option<&'a str>,
    stop_in_market: StopInMarket,
    trader_id: TraderId,
    strategy_id: StrategyId,
    instrument_id: InstrumentId,
    client_order_id: ClientOrderId,
    side: OrderSide,
    quantity: Quantity,
    order_type: OrderType,
    price: Option<Price>,
    trigger_price: Option<Price>,
    emulation_trigger: Option<TriggerType>,
    reduce_only: bool,
    init_id: UUID4,
    ts_init: UnixNanos,
}

enum NewOrderError {
    /// The order type needs a price (or trigger price) the caller did not give.
    MissingPrice(OrderType),
    /// NautilusTrader refused to build the order.
    Invalid(anyhow::Error),
}

/// Builds the NautilusTrader order of a submit or of a conversion's market order. All orders are GTC with the
/// default venue trigger type and the requested emulation trigger.
fn new_order(p: &OrderParams<'_>) -> Result<OrderAny, NewOrderError> {
    let OrderParams {
        account,
        command_id,
        closes_position,
        stop_in_market,
        trader_id,
        strategy_id,
        instrument_id,
        client_order_id,
        side,
        quantity,
        order_type,
        price,
        trigger_price,
        emulation_trigger,
        reduce_only,
        init_id,
        ts_init,
    } = *p;
    let mut tags = vec![ustr::Ustr::from(
        format!("{COMMAND_TAG}{command_id}").as_str(),
    )];
    tags.push(ustr::Ustr::from(format!("{ACCOUNT_TAG}{account}").as_str()));
    if let Some(position) = closes_position {
        tags.push(ustr::Ustr::from(format!("{CLOSES_TAG}{position}").as_str()));
    }
    if stop_in_market == StopInMarket::Market {
        tags.push(ustr::Ustr::from(format!("{POLICY_TAG}market").as_str()));
    }
    let tags = Some(tags);
    let built = match (order_type, price, trigger_price) {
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
            reduce_only,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            tags,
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
            emulation_trigger,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            tags,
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
            emulation_trigger,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            tags,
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
            emulation_trigger,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            tags,
            init_id,
            ts_init,
        )
        .map(OrderAny::StopLimit),
        (ty, _, _) => return Err(NewOrderError::MissingPrice(ty)),
    };
    built.map_err(|e| NewOrderError::Invalid(e.into()))
}

fn submit(
    spec: &SubmitSpec,
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    trader_id: TraderId,
    meta: &Meta,
    watch: &Watch,
    out: &Output,
) {
    submit_order(spec, cache, trader_id, meta, watch, out, false);
}

#[allow(clippy::too_many_arguments)]
fn submit_order(
    spec: &SubmitSpec,
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    trader_id: TraderId,
    meta: &Meta,
    watch: &Watch,
    out: &Output,
    netting: bool,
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
    let params = OrderParams {
        account: &spec.account.name,
        command_id: &spec.command_id,
        closes_position: None,
        stop_in_market: spec.stop_in_market,
        trader_id,
        strategy_id,
        instrument_id,
        client_order_id,
        side,
        quantity,
        order_type: spec.order_type,
        price,
        trigger_price,
        emulation_trigger: (spec.custody == Custody::Local).then_some(TriggerType::BidAsk),
        reduce_only: false,
        init_id,
        ts_init,
    };
    let mut order = match new_order(&params) {
        Ok(order) => order,
        Err(NewOrderError::MissingPrice(ty)) => {
            reject(
                spec,
                out,
                format!("{} order lacks a required price", ty.as_str()),
            );
            return;
        }
        Err(NewOrderError::Invalid(e)) => {
            reject(spec, out, e.to_string());
            return;
        }
    };
    if netting {
        let mut init = order.init_event().clone();
        init.exec_algorithm_id = Some(NETTING_ALGORITHM_ID.into());
        init.exec_spawn_id = Some(client_order_id);
        order = OrderAny::try_from(init).expect("valid held netting order");
    }
    let order_meta = OrderMeta::new(
        &spec.command_id,
        &spec.client_order_id,
        &spec.commands,
        &spec.account.name,
        &spec.symbol,
        spec.order_type,
        spec.stop_in_market,
    );
    meta.borrow_mut().insert(
        client_order_id,
        if spec.custody == Custody::Local {
            order_meta.held_locally()
        } else {
            order_meta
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
    if spec.order_type == OrderType::StopLimit && spec.custody == Custody::Venue {
        watch.borrow_mut().insert(client_order_id);
    }
    // Everything that can fail has succeeded: `command_received` goes out immediately before the dispatch,
    // so it always precedes the first order event, and a command gets exactly one of it or `error`.
    let _ = out.send(EngineMessage::CommandReceived {
        command_id: spec.command_id.clone(),
        client_order_id: spec.client_order_id.clone(),
        duplicate: false,
    });
    dispatch_submit(&order, trader_id, client_id);
}

/// Why a position cannot be closed, from the facts of the position: `None` when it can. `any_owner`: the close
/// reaches what TickBrew did not open too (`authority = full`, or a panic close's action).
fn close_refusal(
    owner: Owner,
    open: bool,
    position_id: &str,
    any_owner: bool,
) -> Option<(ErrorCode, String)> {
    if !open {
        return Some((
            ErrorCode::InvalidState,
            format!("position {position_id} is closed"),
        ));
    }
    if !any_owner && owner != Owner::Tickbrew {
        return Some((
            ErrorCode::NotOwned,
            format!("position {position_id} was not opened by TickBrew"),
        ));
    }
    None
}

/// Answers a `close_position` that never reached NautilusTrader with `error` and releases its reservation.
fn refuse_close(spec: &CloseSpec, out: &Output, code: ErrorCode, message: String) {
    release_close(spec);
    let _ = out.refuse(
        EngineMessage::Error {
            command_id: Some(spec.command_id.clone()),
            code,
            message,
        },
        &[&spec.account.name],
        CommandKind::ClosePosition,
    );
}

/// Releases the reservation of a close that never reached NautilusTrader.
fn release_close(spec: &CloseSpec) {
    let mut registry = registry(&spec.commands);
    registry.commands.remove(&command_key(&spec.command_id));
    registry.close_keys.remove(&command_key(&spec.command_id));
    registry.orders.remove(&spec.client_order_id);
}

/// Answers a `panic_close` that never started with `error` and releases its reservation.
fn refuse_panic(spec: &PanicSpec, out: &Output, code: ErrorCode, message: String) {
    {
        let mut registry = registry(&spec.commands);
        let key = command_key(&spec.command_id);
        registry.commands.remove(&key);
        registry.clx_accounts.remove(&key);
    }
    let accounts: Vec<&str> = spec.accounts.iter().map(|a| a.name.as_str()).collect();
    let _ = out.refuse(
        EngineMessage::Error {
            command_id: Some(spec.command_id.clone()),
            code,
            message,
        },
        &accounts,
        CommandKind::PanicClose,
    );
}

/// Closes the whole open quantity of a position: a reduce-only GTC market order on the opposite side, submitted
/// through the risk engine tied to the position. Its events carry the close's `command_id`. With
/// `authority = own` only a position TickBrew opened is closed.
fn close_position(
    spec: &CloseSpec,
    authority: Authority,
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    trader_id: TraderId,
    meta: &Meta,
    out: &Output,
) {
    let any_owner = authority == Authority::Full;
    if let Err((code, message)) = start_close(spec, cache, trader_id, meta, out, false, any_owner) {
        refuse_close(spec, out, code, message);
    }
}

/// Build a validated close without caching or submitting it.
fn build_close(
    spec: &CloseSpec,
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    trader_id: TraderId,
    any_owner: bool,
    requested: Option<Quantity>,
) -> Result<(OrderAny, PositionId), (ErrorCode, String)> {
    let Ok(position_id) = PositionId::new_checked(spec.position_id.as_str()) else {
        return Err((
            ErrorCode::UnknownPosition,
            format!("invalid position id {:?}", spec.position_id),
        ));
    };
    let nautilus_account = AccountId::from(spec.account.nautilus_account().as_str());
    let found = {
        let cache = cache.borrow();
        cache
            .position(&position_id)
            .filter(|p| p.account_id == nautilus_account)
            .map(|p| {
                (
                    p.strategy_id,
                    p.is_open(),
                    p.instrument_id,
                    p.side,
                    p.quantity,
                    p.ts_opened.as_u64(),
                )
            })
    };
    let Some((strategy_id, open, instrument_id, position_side, quantity, ts_opened)) = found else {
        return Err((
            ErrorCode::UnknownPosition,
            format!(
                "account {} has no position {}",
                spec.account.name, spec.position_id
            ),
        ));
    };
    let owner = position_owner(
        &spec.commands,
        &spec.account.name,
        &spec.position_id,
        ts_opened,
        strategy_id,
    );
    if let Some(refusal) = close_refusal(owner, open, &spec.position_id, any_owner) {
        return Err(refusal);
    }
    let side = match position_side {
        PositionSide::Long => OrderSide::Sell,
        PositionSide::Short => OrderSide::Buy,
        _ => {
            return Err((
                ErrorCode::InvalidState,
                format!("position {} is flat", spec.position_id),
            ));
        }
    };
    let quantity = match requested {
        Some(q) if q > quantity => {
            return Err((
                ErrorCode::InvalidState,
                "close quantity exceeds the open position".into(),
            ));
        }
        Some(q) => q,
        None => quantity,
    };
    let client_order_id = ClientOrderId::from(spec.client_order_id.as_str());
    let params = OrderParams {
        account: &spec.account.name,
        command_id: &spec.command_id,
        closes_position: Some(&spec.position_id),
        stop_in_market: StopInMarket::Reject,
        trader_id,
        strategy_id: StrategyId::from(STRATEGY_ID),
        instrument_id,
        client_order_id,
        side,
        quantity,
        order_type: OrderType::Market,
        price: None,
        trigger_price: None,
        emulation_trigger: None,
        reduce_only: true,
        init_id: UUID4::new(),
        ts_init: UnixNanos::from(now_ns()),
    };
    let order = match new_order(&params) {
        Ok(order) => order,
        Err(NewOrderError::MissingPrice(ty)) => {
            return Err((
                ErrorCode::InvalidValue,
                format!("{} order lacks a required price", ty.as_str()),
            ));
        }
        Err(NewOrderError::Invalid(e)) => return Err((ErrorCode::InvalidValue, e.to_string())),
    };
    Ok((order, position_id))
}

/// The close of [`close_position`]. `clx`: a panic close's action, which reaches any owner and is not announced
/// with `command_received` (the panic close's plan lists it). On `Err` nothing was sent to NautilusTrader and the
/// caller releases the reservation and tells the client.
fn start_close(
    spec: &CloseSpec,
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    trader_id: TraderId,
    meta: &Meta,
    out: &Output,
    clx: bool,
    any_owner: bool,
) -> Result<(), (ErrorCode, String)> {
    let (order, position_id) = build_close(spec, cache, trader_id, clx || any_owner, None)?;
    let client_order_id = order.client_order_id();
    let client_id = ClientId::new(spec.account.venue.as_str());
    let instrument_id = order.instrument_id();
    let symbol = instrument_id.symbol.to_string();
    {
        let mut r = registry(&spec.commands);
        if !clx
            && r.orders.iter().any(|(id, o)| {
                id != &spec.client_order_id
                    && o.account == spec.account.name
                    && !o.closed
                    && meta
                        .borrow()
                        .contains_key(&ClientOrderId::from(id.as_str()))
                    && o.closes_position.as_deref() == Some(&spec.position_id)
            })
        {
            return Err((
                ErrorCode::InvalidState,
                format!(
                    "position {} already has a close in flight",
                    spec.position_id
                ),
            ));
        }
        if let Some(record) = r.orders.get_mut(&spec.client_order_id) {
            record.symbol.clone_from(&symbol);
            record.closes_position = Some(spec.position_id.clone());
        }
    }
    meta.borrow_mut().insert(
        client_order_id,
        OrderMeta::new(
            &spec.command_id,
            &spec.client_order_id,
            &spec.commands,
            &spec.account.name,
            &symbol,
            OrderType::Market,
            StopInMarket::Reject,
        ),
    );
    if let Err(e) =
        cache
            .borrow_mut()
            .add_order(order.clone(), Some(position_id), Some(client_id), false)
    {
        meta.borrow_mut().remove(&client_order_id);
        return Err((ErrorCode::InvalidValue, e.to_string()));
    }
    if !clx {
        let _ = out.send(EngineMessage::CommandReceived {
            command_id: spec.command_id.clone(),
            client_order_id: spec.client_order_id.clone(),
            duplicate: false,
        });
    }
    dispatch_submit_for(&order, trader_id, client_id, Some(position_id));
    Ok(())
}

fn restore_startup_intents(
    cache: &nautilus_common::cache::Cache,
    accounts: &[AccountDef],
    commands: &Commands,
    virtuals: &VirtualTracker,
    unresolved: &Cell<bool>,
    out: &Output,
    ts: u64,
) -> Vec<MarketIntent> {
    let intents = restored_intents(cache, accounts, commands, virtuals);
    project_intent_unknowns(&intents, virtuals, out, ts);
    unresolved.set(!intents.is_empty());
    intents
}

/// Recover only the unresolved outcomes; a lost plan is never executed again.
fn restored_intents(
    cache: &nautilus_common::cache::Cache,
    accounts: &[AccountDef],
    commands: &Commands,
    virtuals: &VirtualTracker,
) -> Vec<MarketIntent> {
    let r = registry(commands);
    let mut intents: Vec<MarketIntent> = Vec::new();
    for order in cache.orders(None, None, None, None, None) {
        let Some(record) = r.orders.get(order.client_order_id().as_str()) else {
            continue;
        };
        if order.is_closed()
            || !r
                .netting_commands
                .contains_key(&command_key(&record.command_id))
            || abandoned_primary(&order)
        {
            continue;
        }
        let Some(account) = accounts.iter().find(|a| a.name == record.account) else {
            continue;
        };
        let index = intents
            .iter()
            .position(|i| command_key(&i.command_id) == command_key(&record.command_id));
        let index = index.unwrap_or_else(|| {
            intents.push(MarketIntent {
                commands: Arc::clone(commands),
                command_id: record.command_id.clone(),
                account: account.clone(),
                symbol: record.symbol.clone(),
                legs: Vec::new(),
                stopped: true,
                cycle: virtuals.borrow().open_cycle(&account.name, &record.symbol),
                cycle_closed: false,
                unknown_outcome_ts: None,
            });
            intents.len() - 1
        });
        intents[index].legs.push(IntentLeg {
            wire: tickbrew_proto::NettingLeg {
                client_order_id: order.client_order_id().to_string(),
                kind: if record.closes_position.is_some() {
                    tickbrew_proto::NettingLegKind::Close
                } else {
                    tickbrew_proto::NettingLegKind::Entry
                },
                side: if order.order_side() == OrderSide::Buy {
                    Side::Buy
                } else {
                    Side::Sell
                },
                position_id: record.closes_position.clone(),
                quantity: order.quantity().to_string(),
                after_closes: false,
            },
            order: order.clone(),
            state: IntentLegState::Unknown,
        });
    }
    intents
}

#[derive(Clone, Copy)]
enum IntentLegState {
    Waiting,
    // Monotonic nanoseconds since node start, independent of wire timestamps.
    Sent(u64),
    Unknown,
    Done(OrderStatus),
    NotSent,
}
struct IntentLeg {
    wire: tickbrew_proto::NettingLeg,
    order: OrderAny,
    state: IntentLegState,
}
struct MarketIntent {
    commands: Commands,
    command_id: String,
    account: AccountDef,
    symbol: String,
    legs: Vec<IntentLeg>,
    stopped: bool,
    cycle: Option<u64>,
    cycle_closed: bool,
    unknown_outcome_ts: Option<u64>,
}
impl MarketIntent {
    fn active(&self) -> bool {
        self.legs
            .iter()
            .any(|l| matches!(l.state, IntentLegState::Waiting | IntentLegState::Sent(_)))
    }
    fn stop_failed_leg(&mut self, n: usize, reason: &str, out: &Output, ts: u64) {
        let denied = matches!(
            self.legs[n].state,
            IntentLegState::Done(OrderStatus::Denied)
        );
        let waiting = self
            .legs
            .iter()
            .any(|l| matches!(l.state, IntentLegState::Waiting));
        self.stop(reason, out, ts);
        if denied && !waiting {
            let _ = out.send(EngineMessage::NettingStatus {
                command_id: self.command_id.clone(),
                account: self.account.name.clone(),
                legs: vec![],
                stopped: Some(reason.into()),
                ts_event: ts,
            });
        }
    }
    fn stop(&mut self, reason: &str, out: &Output, ts: u64) {
        self.stop_with_status(reason, out, ts, Vec::new());
    }
    fn stop_with_status(
        &mut self,
        reason: &str,
        out: &Output,
        ts: u64,
        mut legs: Vec<tickbrew_proto::NettingStatusLeg>,
    ) {
        let previous = legs.len();
        for leg in &mut self.legs {
            if matches!(leg.state, IntentLegState::Waiting) {
                if leg.order.is_primary() {
                    deny_primary(&leg.order, &format!("stopped: {reason}"));
                }
                leg.state = IntentLegState::NotSent;
                if let Some(record) = registry(&self.commands)
                    .orders
                    .get_mut(&leg.wire.client_order_id)
                {
                    record.closed = true;
                }
                legs.push(tickbrew_proto::NettingStatusLeg {
                    client_order_id: leg.wire.client_order_id.clone(),
                    status: tickbrew_proto::NettingLegStatus::NotSent,
                });
            }
        }
        let stopped = (legs.len() > previous).then(|| reason.into());
        if !legs.is_empty() {
            let _ = out.send(EngineMessage::NettingStatus {
                command_id: self.command_id.clone(),
                account: self.account.name.clone(),
                legs,
                stopped,
                ts_event: ts,
            });
        }
        self.stopped = true;
    }
}

fn refuse_intent(spec: &SubmitSpec, out: &Output, code: ErrorCode, message: String) {
    let mut r = registry(&spec.commands);
    r.commands.remove(&command_key(&spec.command_id));
    r.close_keys.remove(&command_key(&spec.command_id));
    r.orders.remove(&spec.client_order_id);
    drop(r);
    let _ = out.refuse(
        EngineMessage::Error {
            command_id: Some(spec.command_id.clone()),
            code,
            message,
        },
        &[&spec.account.name],
        CommandKind::Submit,
    );
}

#[allow(clippy::too_many_arguments)]
fn start_intent(
    spec: &SubmitSpec,
    settings: tickbrew_proto::AccountSettings,
    intents: &mut Vec<MarketIntent>,
    virtuals: &VirtualTracker,
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    trader_id: TraderId,
    meta: &Meta,
    out: &Output,
    clock: &dyn Fn() -> u64,
    monotonic: &dyn Fn() -> u64,
) {
    start_intent_action(
        spec, settings, intents, virtuals, cache, trader_id, meta, out, clock, monotonic, None,
    );
}

#[allow(clippy::too_many_arguments)]
fn start_intent_action(
    spec: &SubmitSpec,
    settings: tickbrew_proto::AccountSettings,
    intents: &mut Vec<MarketIntent>,
    virtuals: &VirtualTracker,
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    trader_id: TraderId,
    meta: &Meta,
    out: &Output,
    clock: &dyn Fn() -> u64,
    monotonic: &dyn Fn() -> u64,
    action: Option<Option<tickbrew_proto::PositionSide>>,
) {
    let ts = clock();
    let primary = if spec.order_type != OrderType::Market {
        let Some(primary) = cache
            .borrow()
            .order_owned(&ClientOrderId::from(spec.client_order_id.as_str()))
        else {
            intent_invariant("missing released primary".into());
            return;
        };
        Some(primary)
    } else {
        None
    };
    let refuse = |code: ErrorCode, reason: String| {
        if let Some(primary) = &primary {
            let prefix = if code == ErrorCode::MixedPosition {
                "mixed_position"
            } else {
                "invalid_state"
            };
            deny_primary(primary, &format!("{prefix}: {reason}"));
        } else {
            refuse_intent(spec, out, code, reason);
        }
    };
    let same = |i: &&MarketIntent| i.account.name == spec.account.name && i.symbol == spec.symbol;
    let refusal = if intents.iter().filter(same).any(MarketIntent::active) {
        Some(format!("an intent on {} is in progress", spec.symbol))
    } else if action.is_none()
        && intents.iter().filter(same).any(|i| {
            !i.cycle_closed
                && i.legs
                    .iter()
                    .any(|l| matches!(l.state, IntentLegState::Unknown))
        })
    {
        Some(format!(
            "unknown outcome on {}: close the virtual position, keep a side or wait for the outcome",
            spec.symbol
        ))
    } else {
        None
    };
    if let Some(reason) = refusal {
        refuse(ErrorCode::InvalidState, reason);
        return;
    }
    let (members, count) = virtuals
        .borrow()
        .open_members(&spec.account.name, &spec.symbol);
    let planned = if let Some(keep) = action {
        crate::netting::plan_close(&members, keep)
    } else {
        crate::netting::plan(
            settings,
            &members,
            count,
            spec.side,
            spec.quantity.as_decimal(),
        )
    };
    let plan = match planned {
        Ok(plan) => plan,
        Err((code, reason)) => {
            refuse(code, reason);
            return;
        }
    };
    let mut planned_legs = plan.legs;
    {
        let r = registry(&spec.commands);
        if action.is_none()
            && let Some(position) = planned_legs
                .iter()
                .filter(|leg| leg.kind == tickbrew_proto::NettingLegKind::Close)
                .filter_map(|leg| leg.position_id.as_ref())
                .find(|position| {
                    r.orders.values().any(|order| {
                        order.account == spec.account.name
                            && !order.closed
                            && order.closes_position.as_ref() == Some(position)
                    })
                })
        {
            let reason = format!("position {position} already has a close in flight");
            drop(r);
            refuse(ErrorCode::InvalidState, reason);
            return;
        }
        if action.is_some() {
            planned_legs.retain(|leg| {
                !r.orders.values().any(|order| {
                    order.account == spec.account.name
                        && !order.closed
                        && order.closes_position == leg.position_id
                })
            });
            if planned_legs.is_empty() {
                drop(r);
                refuse_intent(
                    spec,
                    out,
                    ErrorCode::InvalidState,
                    "no open member without a close in flight".into(),
                );
                return;
            }
        }
        drop(r);
    }
    let plan_legs = planned_legs.len() + usize::from(primary.is_some() && plan.cut.is_some());
    let mut legs = Vec::new();
    for (n, leg) in planned_legs.into_iter().enumerate() {
        let id = if n == 0 {
            spec.client_order_id.clone()
        } else {
            registry(&spec.commands).next_client_order_id()
        };
        let quantity = match parse_quantity(&leg.quantity.to_string()) {
            Ok(q) => q,
            Err(reason) => {
                refuse(ErrorCode::InvalidValue, reason);
                return;
            }
        };
        let mut order = if leg.kind == tickbrew_proto::NettingLegKind::Close {
            let close = CloseSpec {
                expires_at: None,
                command_id: spec.command_id.clone(),
                client_order_id: id.clone(),
                account: spec.account.clone(),
                position_id: leg.position_id.clone().expect("close target"),
                commands: Arc::clone(&spec.commands),
            };
            match build_close(
                &close,
                cache,
                trader_id,
                settings.authority == Authority::Full,
                Some(quantity),
            ) {
                Ok((order, _)) => order,
                Err((code, reason)) => {
                    refuse(code, reason);
                    return;
                }
            }
        } else {
            let params = OrderParams {
                account: &spec.account.name,
                command_id: &spec.command_id,
                closes_position: None,
                stop_in_market: StopInMarket::Reject,
                trader_id,
                strategy_id: StrategyId::from(STRATEGY_ID),
                instrument_id: instrument_id(&spec.symbol, &spec.account.venue),
                client_order_id: ClientOrderId::from(id.as_str()),
                side: if leg.side == Side::Buy {
                    OrderSide::Buy
                } else {
                    OrderSide::Sell
                },
                quantity,
                order_type: OrderType::Market,
                price: None,
                trigger_price: None,
                emulation_trigger: None,
                reduce_only: false,
                init_id: UUID4::new(),
                ts_init: UnixNanos::from(ts),
            };
            match new_order(&params) {
                Ok(order) => order,
                Err(NewOrderError::Invalid(e)) => {
                    refuse(ErrorCode::InvalidValue, e.to_string());
                    return;
                }
                Err(NewOrderError::MissingPrice(_)) => unreachable!("market needs no price"),
            }
        };
        // Every newly built leg carries the command identity and plan leg count needed after a cache restart.
        {
            let identity = match action {
                None => "submit",
                Some(None) => "close",
                Some(Some(WireSide::Long)) => "keep_long",
                Some(Some(WireSide::Short)) => "keep_short",
                _ => unreachable!("keep has a side"),
            };
            let mut init = order.init_event().clone();
            let tags = init.tags.get_or_insert_with(Vec::new);
            tags.push(ustr::Ustr::from(format!("{INTENT_TAG}{identity}").as_str()));
            tags.push(ustr::Ustr::from(format!("{LEGS_TAG}{plan_legs}").as_str()));
            order = OrderAny::Market(MarketOrder::try_from(init).expect("valid market leg"));
        }
        legs.push(IntentLeg {
            wire: tickbrew_proto::NettingLeg {
                client_order_id: id,
                kind: leg.kind,
                side: leg.side,
                position_id: leg.position_id,
                quantity: leg.quantity.normalize().to_string(),
                after_closes: leg.after_closes,
            },
            order,
            state: IntentLegState::Waiting,
        });
    }
    if let Some(mut primary) = primary {
        let last = legs.len() - 1;
        for (n, leg) in legs.iter_mut().enumerate() {
            let order = if leg.wire.kind == tickbrew_proto::NettingLegKind::Entry
                || (n == last && plan.cut.is_none())
            {
                primary.clone()
            } else {
                match netting_algorithm().spawn_market(
                    &mut primary,
                    leg.order.quantity(),
                    TimeInForce::Gtc,
                    true,
                    leg.order.tags().map(<[_]>::to_vec),
                    true,
                ) {
                    Ok(order) => OrderAny::Market(order),
                    Err(e) => {
                        deny_primary(&primary, &format!("stopped: {e}"));
                        return;
                    }
                }
            };
            leg.wire.client_order_id = order.client_order_id().to_string();
            leg.order = order;
        }
        if let Some(cut) = plan.cut {
            legs.push(IntentLeg {
                wire: tickbrew_proto::NettingLeg {
                    client_order_id: primary.client_order_id().to_string(),
                    kind: tickbrew_proto::NettingLegKind::Cut,
                    side: spec.side,
                    position_id: None,
                    quantity: cut.normalize().to_string(),
                    after_closes: false,
                },
                order: primary,
                state: IntentLegState::Waiting,
            });
        }
    }
    {
        let mut r = registry(&spec.commands);
        if spec.order_type == OrderType::Market {
            r.commands
                .get_mut(&command_key(&spec.command_id))
                .expect("reserved command")
                .client_order_id
                .clear();
        }
        r.netting_commands
            .insert(command_key(&spec.command_id), spec.account.name.clone());
        r.orders.remove(&spec.client_order_id);
        for leg in &legs {
            r.orders.insert(
                leg.wire.client_order_id.clone(),
                OrderRecord {
                    account: spec.account.name.clone(),
                    symbol: spec.symbol.clone(),
                    order_type: OrderType::Market,
                    closed: false,
                    cancel: None,
                    modify: None,
                    converting: false,
                    closes_position: (leg.wire.kind == tickbrew_proto::NettingLegKind::Close)
                        .then(|| leg.wire.position_id.clone())
                        .flatten(),
                    close_origin: CloseOrigin::Client,
                    command_id: spec.command_id.clone(),
                },
            );
        }
    }
    if spec.order_type == OrderType::Market {
        let _ = out.send(EngineMessage::CommandReceived {
            command_id: spec.command_id.clone(),
            client_order_id: String::new(),
            duplicate: false,
        });
    }
    for line in tickbrew_proto::netting_plan_lines(EngineMessage::NettingPlan {
        command_id: spec.command_id.clone(),
        account: spec.account.name.clone(),
        symbol: spec.symbol.clone(),
        virtual_id: format!("virtual-{}", spec.symbol),
        origin: if spec.order_type != OrderType::Market {
            "trigger"
        } else {
            match action {
                None => "submit",
                Some(None) => "close",
                Some(Some(_)) => "keep",
            }
        }
        .into(),
        side: if action.is_none() {
            Some(spec.side)
        } else {
            let side = legs[0].wire.side;
            legs.iter().all(|l| l.wire.side == side).then_some(side)
        },
        quantity: if action.is_none() {
            spec.quantity.to_string()
        } else {
            legs.iter()
                .map(|l| l.order.quantity().as_decimal())
                .sum::<rust_decimal::Decimal>()
                .normalize()
                .to_string()
        },
        legs: legs.iter().map(|l| l.wire.clone()).collect(),
        cut: plan.cut.map(|q| q.normalize().to_string()),
        last: true,
        ts_event: ts,
    }) {
        let _ = out.send(line);
    }
    let mut intent = MarketIntent {
        commands: Arc::clone(&spec.commands),
        command_id: spec.command_id.clone(),
        account: spec.account.clone(),
        symbol: spec.symbol.clone(),
        legs,
        stopped: false,
        cycle: virtuals
            .borrow()
            .open_cycle(&spec.account.name, &spec.symbol),
        cycle_closed: false,
        unknown_outcome_ts: None,
    };
    let plan_legs = intent.legs.len();
    for n in 0..intent.legs.len() {
        if !intent.legs[n].wire.after_closes
            && let Err(reason) = send_intent_leg(
                &mut intent.legs[n],
                &intent.account,
                &intent.command_id,
                plan_legs,
                &spec.commands,
                cache,
                trader_id,
                meta,
                monotonic(),
            )
        {
            intent.stop_failed_leg(n, &reason, out, ts);
            break;
        }
    }
    intents.push(intent);
}

/// The released primary as it is handed to the send path. NautilusTrader's Redis `add_order` replaces the stored
/// history with the initial event alone, so that event must tell the truth after a restart: the type the order was
/// submitted with, its current quantity, its last prices, no emulation trigger (the emulator must never take it
/// back) and the intent tags the other legs carry. `OrderUpdated` events stay in memory, ahead of the market
/// order's own `OrderInitialized`, so the history keeps its length ([`OrderMeta::handled`] counts positions).
fn sent_primary(
    order: &OrderAny,
    closes: Option<PositionId>,
    plan_legs: usize,
) -> Result<OrderAny, String> {
    let history = order.events();
    let Some(released) = history
        .iter()
        .rev()
        .find(|e| matches!(e, OrderEventAny::Released(_)))
    else {
        return Err("the primary was not released".into());
    };
    let mut stored = order.init_event().clone();
    stored.quantity = order.quantity();
    stored.emulation_trigger = None;
    for event in &history {
        if let OrderEventAny::Updated(update) = event {
            stored.price = update.price.or(stored.price);
            stored.trigger_price = update.trigger_price.or(stored.trigger_price);
        }
    }
    let mut tags = order.tags().map(<[_]>::to_vec).unwrap_or_default();
    tags.push(ustr::Ustr::from(format!("{INTENT_TAG}submit").as_str()));
    tags.push(ustr::Ustr::from(format!("{LEGS_TAG}{plan_legs}").as_str()));
    if let Some(position) = closes {
        tags.push(ustr::Ustr::from(format!("{CLOSES_TAG}{position}").as_str()));
    }
    stored.tags = Some(tags.clone());
    let mut market = OrderInitialized::from(order);
    market.tags = Some(tags);
    let mut market = MarketOrder::try_from(market).map_err(|e| e.to_string())?;
    let events: Vec<_> = std::iter::once(OrderEventAny::Initialized(stored))
        .chain(
            history
                .iter()
                .filter(|e| {
                    !matches!(
                        e,
                        OrderEventAny::Initialized(_) | OrderEventAny::Released(_)
                    )
                })
                .map(|e| (*e).clone()),
        )
        .collect();
    market.prepend_events(events);
    let mut market = OrderAny::Market(market);
    market
        .apply((*released).clone())
        .map_err(|e| e.to_string())?;
    Ok(market)
}

/// Whether the order is past NautilusTrader's `OrderEmulator`: released, or seen by the venue. The second covers
/// an order reloaded from the cache database, which keeps no `released` event of a sent primary.
fn left_emulator(order: &OrderAny) -> bool {
    order.events().iter().any(|e| {
        matches!(
            e,
            OrderEventAny::Released(_) | OrderEventAny::Submitted(_) | OrderEventAny::Accepted(_)
        )
    })
}

/// A netting primary a restart found between its release and `submitted`: its plan is lost, so it is denied and
/// never held, triggered or sent again. A stored one that was never held no longer has an emulation trigger.
fn abandoned_primary(order: &OrderAny) -> bool {
    order.is_primary()
        && order
            .exec_algorithm_id()
            .is_some_and(|id| id.as_str() == NETTING_ALGORITHM_ID)
        && (order.status() == OrderStatus::Released
            || (order.status() == OrderStatus::Initialized && order.emulation_trigger().is_none()))
}

#[allow(clippy::too_many_arguments)]
fn send_intent_leg(
    leg: &mut IntentLeg,
    account: &AccountDef,
    command_id: &str,
    plan_legs: usize,
    commands: &Commands,
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    trader_id: TraderId,
    meta: &Meta,
    ts: u64,
) -> Result<(), String> {
    let id = leg.order.client_order_id();
    let position = leg.wire.position_id.as_deref().map(PositionId::from);
    let client = ClientId::new(&account.venue);
    meta.borrow_mut().entry(id).or_insert_with(|| {
        OrderMeta::new(
            command_id,
            &leg.wire.client_order_id,
            commands,
            &account.name,
            leg.order.instrument_id().symbol.as_ref(),
            OrderType::Market,
            StopInMarket::Reject,
        )
    });
    if leg.order.exec_algorithm_id().is_some() {
        if leg.order.is_primary() {
            let Some(primary) = cache.borrow().order_owned(&id) else {
                intent_invariant("missing cached primary".into());
                return Err("missing cached primary".into());
            };
            if primary.quantity() != leg.order.quantity() {
                deny_primary(
                    &primary,
                    "stopped: cached primary quantity differs from plan",
                );
                leg.state = IntentLegState::Done(OrderStatus::Denied);
                return Err("cached primary quantity differs from plan".into());
            }
            if leg.wire.kind == tickbrew_proto::NettingLegKind::Cut {
                deny_primary(&primary, CUT_REVERSAL_OFF_REASON);
                leg.state = IntentLegState::Done(OrderStatus::Denied);
                return Ok(());
            }
            if leg.wire.kind == tickbrew_proto::NettingLegKind::Close
                && position.is_none_or(|id| {
                    cache
                        .borrow()
                        .position(&id)
                        .is_none_or(|p| p.is_closed() || p.quantity < primary.quantity())
                })
            {
                deny_primary(
                    &primary,
                    "position_changed: member quantity is below primary quantity",
                );
                leg.state = IntentLegState::Done(OrderStatus::Denied);
                return Err("position_changed: member quantity is below primary quantity".into());
            }
            leg.order = match sent_primary(
                &primary,
                (leg.wire.kind == tickbrew_proto::NettingLegKind::Close)
                    .then_some(position)
                    .flatten(),
                plan_legs,
            ) {
                Ok(order) => order,
                Err(error) => {
                    deny_primary(&primary, &format!("stopped: {error}"));
                    leg.state = IntentLegState::Done(OrderStatus::Denied);
                    return Err(error);
                }
            };
        }
        if let Err(error) = submit_intent_order(leg.order.clone(), position, client) {
            if !leg.order.is_primary() {
                meta.borrow_mut().remove(&id);
            }
            return Err(format!("submit failed: {error}"));
        }
        leg.state = IntentLegState::Sent(ts);
        return Ok(());
    }
    if cache
        .borrow_mut()
        .add_order(leg.order.clone(), position, Some(client), false)
        .is_err()
    {
        meta.borrow_mut().remove(&id);
        return Err("leg could not enter the cache".into());
    }
    leg.state = IntentLegState::Sent(ts);
    dispatch_submit_for(&leg.order, trader_id, client, position);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn step_intent(
    intent: &mut MarketIntent,
    virtuals: &VirtualTracker,
    cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
    trader_id: TraderId,
    meta: &Meta,
    out: &Output,
    deadline: Duration,
    clock: &dyn Fn() -> u64,
    monotonic: &dyn Fn() -> u64,
) {
    let ts = clock();
    let mut unknowns = Vec::new();
    let mut failure = None;
    for leg in &mut intent.legs {
        if !matches!(leg.state, IntentLegState::Sent(_) | IntentLegState::Unknown) {
            continue;
        }
        let status = cache
            .borrow()
            .order(&leg.order.client_order_id())
            .map(|o| (o.status(), o.is_closed(), o.ts_last().as_u64()));
        if let Some((status, true, event_ts)) = status {
            if matches!(leg.state, IntentLegState::Unknown) {
                intent.unknown_outcome_ts =
                    Some(intent.unknown_outcome_ts.unwrap_or(0).max(event_ts));
            }
            leg.state = IntentLegState::Done(status);
            if status != OrderStatus::Filled {
                failure = Some(format!(
                    "{} {} {}",
                    if leg.wire.kind == tickbrew_proto::NettingLegKind::Entry {
                        "entry"
                    } else {
                        "close"
                    },
                    leg.wire.client_order_id,
                    status.to_string().to_lowercase()
                ));
            }
        } else if let IntentLegState::Sent(since) = leg.state
            && monotonic().saturating_sub(since) as u128 >= deadline.as_nanos()
        {
            leg.state = IntentLegState::Unknown;
            unknowns.push(tickbrew_proto::NettingStatusLeg {
                client_order_id: leg.wire.client_order_id.clone(),
                status: tickbrew_proto::NettingLegStatus::Unknown,
            });
            failure = Some(format!(
                "leg {} has no outcome by the deadline",
                leg.wire.client_order_id
            ));
        }
    }
    if let Some(reason) = failure {
        intent.stop_with_status(&reason, out, ts, unknowns);
    }
    let cycle = virtuals
        .borrow()
        .open_cycle(&intent.account.name, &intent.symbol);
    let flat = cycle.is_none();
    if let Some(previous) = intent.cycle {
        if cycle != Some(previous) {
            intent.cycle_closed = true;
        }
    } else if !intent
        .legs
        .iter()
        .any(|leg| matches!(leg.state, IntentLegState::Unknown))
    {
        intent.cycle = cycle;
    }
    let closes_filled = intent
        .legs
        .iter()
        .filter(|l| l.wire.kind == tickbrew_proto::NettingLegKind::Close)
        .all(|l| matches!(l.state, IntentLegState::Done(OrderStatus::Filled)));
    if !intent.stopped
        && !account_catching_up(&intent.commands, &intent.account.name)
        && closes_filled
        && intent
            .legs
            .iter()
            .any(|l| l.wire.after_closes && matches!(l.state, IntentLegState::Waiting))
    {
        if !flat {
            intent.stop("virtual position is not flat after closes", out, ts);
            return;
        }
        if injected_fault() == Injected::IntentBeforeEntry {
            intent_invariant("injected fault: stop before second leg".into());
            return;
        }
        // The reversal entry belongs to a new cycle, including an unknown entry from flat.
        intent.cycle = None;
        intent.cycle_closed = false;
        let commands = Arc::clone(&intent.commands);
        let plan_legs = intent.legs.len();
        for n in 0..intent.legs.len() {
            if intent.legs[n].wire.after_closes
                && matches!(intent.legs[n].state, IntentLegState::Waiting)
                && let Err(reason) = send_intent_leg(
                    &mut intent.legs[n],
                    &intent.account,
                    &intent.command_id,
                    plan_legs,
                    &commands,
                    cache,
                    trader_id,
                    meta,
                    monotonic(),
                )
            {
                intent.stop_failed_leg(n, &reason, out, ts);
                break;
            }
        }
    }
}

/// Aggregate once after every intent has progressed, so sibling intents cannot clear each other.
fn project_intent_unknowns(
    intents: &[MarketIntent],
    virtuals: &VirtualTracker,
    out: &Output,
    ts: u64,
) {
    let mut unknowns = std::collections::BTreeMap::new();
    for intent in intents
        .iter()
        .filter(|i| !i.cycle_closed && i.cycle.is_some())
    {
        let unknown = intent
            .legs
            .iter()
            .any(|leg| matches!(leg.state, IntentLegState::Unknown));
        let entry = unknowns
            .entry((intent.account.name.as_str(), intent.symbol.as_str()))
            .or_insert((false, None::<u64>));
        entry.0 |= unknown;
        entry.1 = entry.1.max(intent.unknown_outcome_ts);
    }
    let lines: Vec<_> = {
        let mut tracker = virtuals.borrow_mut();
        unknowns
            .into_iter()
            .filter_map(|((account, symbol), (unknown, outcome_ts))| {
                tracker.set_unknown(
                    account,
                    symbol,
                    unknown,
                    if unknown {
                        ts
                    } else {
                        outcome_ts.unwrap_or(ts)
                    },
                )
            })
            .collect()
    };
    for line in lines {
        let _ = out.send(line);
    }
}

// ---- panic close (CLX) ----------------------------------------------------------------------------

/// What a running panic close needs from the node thread.
struct ClxEnv<'a> {
    settings: Option<&'a std::collections::BTreeMap<String, tickbrew_proto::AccountSettings>>,
    cache: &'a Rc<RefCell<nautilus_common::cache::Cache>>,
    /// Where NautilusTrader's execution clients are; `None` knows no client's state.
    exec: Option<&'a Rc<RefCell<nautilus_execution::engine::ExecutionEngine>>>,
    trader_id: TraderId,
    meta: &'a Meta,
    out: &'a Output,
    /// How long each phase waits for terminal answers.
    deadline: Duration,
    /// The cancels a panic close sent for orders the registry does not know (opened outside TickBrew), with the
    /// number of cancel refusals the order had when it was sent: such an order has no record of its own to say a
    /// cancel is in flight, so a second panic close finds it here and does not send another.
    external_cancels: &'a RefCell<HashMap<ClientOrderId, usize>>,
}

/// What an action waits for in NautilusTrader's cache.
enum ClxWatch {
    /// Nothing: the action was settled when it was planned.
    None,
    /// A cancel: the order reaches a terminal state, or a cancel refusal beyond the `rejects` it had. `sent`: the
    /// cancel was handed to NautilusTrader (or found already in flight). An order that has no venue order id yet
    /// is not canceled until the venue acknowledged it (or it ended), because a cancel of it cannot be asked.
    Order {
        id: ClientOrderId,
        rejects: usize,
        sent: bool,
    },
    /// A close: the position closes, or the closing order (`close`, once there is one) ends without filling.
    Position {
        id: PositionId,
        close: Option<ClientOrderId>,
    },
}

struct ClxAct {
    action: ClxAction,
    watch: ClxWatch,
    result: Option<(ClxOutcome, Option<String>)>,
    /// The action's `child_command_id` is that of a command already in flight (a client's cancel or close, or
    /// another panic close's close), not one this panic close handed out.
    adopted: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClxPhase {
    /// The cancels are sent and their answers awaited.
    Cancel,
    /// The closes are sent and their answers awaited.
    Close,
    Done,
}

struct ClxAccount {
    authority: Authority,
    def: AccountDef,
    phase: ClxPhase,
    /// When the phase began.
    since: std::time::Instant,
    acts: Vec<ClxAct>,
    /// Recovery observed during this CLX; continue discovering its newly learned actions.
    recovery_seen: bool,
    /// A catch-up seen during this CLX has not ended yet.
    awaiting_catch_up: bool,
    /// Registry order sequence last observed while catching up or disconnected; a panic close reserved with a
    /// strictly greater sequence outside a catch-up was started after this account's catch-up ended.
    catch_up_seq: u64,
    /// Side and volume last planned, sent or refused since the last catch-up ended: only a change is a new action.
    planned: HashMap<PositionId, (PositionSide, Quantity)>,
    /// Why the account was unchecked when its own part ended.
    unchecked: Option<&'static str>,
}

impl ClxAccount {
    /// Follows the account's catch-up as last sampled. A catch-up ends here only: with the link up and the
    /// account not `catching_up`. What was planned before it then decides nothing.
    fn follow_catch_up(&mut self, catching_up: bool, link_down: bool, sequence: u64) {
        if catching_up || (self.recovery_seen && link_down) {
            self.recovery_seen = true;
            self.awaiting_catch_up = true;
            self.catch_up_seq = sequence;
        } else if self.awaiting_catch_up {
            self.awaiting_catch_up = false;
            self.planned.clear();
            for act in &mut self.acts {
                if act.result.is_some() && matches!(act.watch, ClxWatch::Position { .. }) {
                    act.adopted = false;
                }
            }
        }
    }

    /// Registry sequence at the end of this account's catch-up, only when recovery was seen and has ended.
    fn post_catch_up_seq(&self) -> Option<u64> {
        (self.recovery_seen && !self.awaiting_catch_up).then_some(self.catch_up_seq)
    }

    /// Whether an action still waits to be sent.
    fn has_unsent(&self) -> bool {
        self.acts.iter().any(|a| {
            a.result.is_none()
                && matches!(
                    a.watch,
                    ClxWatch::Order { sent: false, .. } | ClxWatch::Position { close: None, .. }
                )
        })
    }
}

fn clx_not_connected() -> (ClxOutcome, Option<String>) {
    (
        ClxOutcome::NotClosed,
        Some("the account's execution client is not connected".into()),
    )
}

/// cTrader cannot cancel what it has no id for; the `OrderEmulator` holds its orders itself.
fn clx_cancelable(order: &OrderAny) -> bool {
    order.venue_order_id().is_some() || held_by_emulator(order)
}

/// A panic close in progress: each account runs its two phases independently of the others.
struct ClxRun {
    command_id: String,
    commands: Commands,
    accounts: Vec<ClxAccount>,
    /// Child command ids handed out so far.
    children: u64,
}

impl ClxRun {
    fn next_child(&mut self) -> String {
        self.children += 1;
        format!("{}.{}", self.command_id, self.children)
    }
}

/// The accounts a panic close is acting on now (its close phase has not ended).
fn clx_active_accounts(runs: &[ClxRun]) -> Vec<String> {
    runs.iter()
        .flat_map(|r| &r.accounts)
        .filter(|a| a.phase != ClxPhase::Done)
        .map(|a| a.def.name.clone())
        .collect()
}

/// Whether the account's execution client is connected, when NautilusTrader's execution engine knows it.
fn clx_connected(exec: &ClxEnv, def: &AccountDef) -> Option<bool> {
    let engine = exec.exec?.try_borrow().ok()?;
    let client = ClientId::new(def.venue.as_str());
    engine
        .client_connection_status()
        .into_iter()
        .find_map(|(id, connected)| (id == client).then_some(connected))
}

/// The close of `position_id` that is already in flight (a single `close_position` or another panic close), as
/// the closing order and its `command_id`. Read from the registry the server fills when it accepts the command,
/// so a close the node thread has not started yet is found too.
fn close_in_flight(
    commands: &Commands,
    account: &str,
    position_id: &str,
) -> Option<(ClientOrderId, String)> {
    registry(commands)
        .orders
        .iter()
        .find(|(_, o)| {
            !o.closed && o.account == account && o.closes_position.as_deref() == Some(position_id)
        })
        .map(|(id, o)| (ClientOrderId::from(id.as_str()), o.command_id.clone()))
}

/// Whether the newest panic close of `position_id` was reserved outside a catch-up after `account`'s catch-up
/// ended (`sequence > catch_up_seq`), for the side and quantity the position has now, and ended refused without
/// filling. Returns that close's order id and `command_id` when so.
fn refused_panic_close_after(
    commands: &Commands,
    account: &str,
    catch_up_seq: u64,
    position_id: &PositionId,
    env: &ClxEnv,
) -> Option<(ClientOrderId, String)> {
    let cache = env.cache.borrow();
    let position = cache.position(position_id).filter(|p| p.is_open())?;
    let now = (position.side, position.quantity);
    let (close_id, command_id) = {
        let r = registry(commands);
        let (id, record, sequence, outside_catch_up, sent_for) = r
            .orders
            .iter()
            .filter_map(|(id, o)| {
                let CloseOrigin::PanicClose {
                    sequence,
                    outside_catch_up,
                    side,
                    quantity,
                } = o.close_origin
                else {
                    return None;
                };
                (o.account == account && o.closes_position.as_deref() == Some(position_id.as_str()))
                    .then_some((id, o, sequence, outside_catch_up, (side, quantity)))
            })
            .max_by_key(|(_, _, sequence, ..)| *sequence)?;
        if !outside_catch_up || sequence <= catch_up_seq || sent_for != now {
            return None;
        }
        (ClientOrderId::from(id.as_str()), record.command_id.clone())
    };
    let order = cache.order(&close_id)?;
    let refused = matches!(
        order.status(),
        OrderStatus::Rejected | OrderStatus::Denied | OrderStatus::Canceled | OrderStatus::Expired
    ) && order.filled_qty().is_zero();
    // A close submitted since that filled, even in part, is a change: the same volume again is not the refused one.
    let filled_since = registry(commands).orders.iter().any(|(id, o)| {
        o.account == account
            && o.closes_position.as_deref() == Some(position_id.as_str())
            && cache
                .order(&ClientOrderId::from(id.as_str()))
                .is_some_and(|c| c.ts_init() > order.ts_init() && !c.filled_qty().is_zero())
    });
    (refused && !filled_since).then_some((close_id, command_id))
}

/// Settles `act` with the close the venue already refused for the side and volume the position has now: that is
/// its answer, so nothing is sent or awaited, and only a change asks for another. Returns the action, to announce
/// it, when its `child_command_id` changed.
fn clx_take_refusal(
    act: &mut ClxAct,
    planned: &mut HashMap<PositionId, (PositionSide, Quantity)>,
    (close_id, command_id): (ClientOrderId, String),
    env: &ClxEnv,
) -> Option<ClxAction> {
    let ClxWatch::Position { id, close } = &mut act.watch else {
        return None;
    };
    let cache = env.cache.borrow();
    if let Some(position) = cache.position(id) {
        planned.insert(*id, (position.side, position.quantity));
    }
    *close = Some(close_id);
    act.adopted = false;
    act.result = cache
        .order(&close_id)
        .map(|o| (ClxOutcome::Rejected, Some(ended_reason(&o, o.status()))));
    (act.action.child_command_id != command_id).then(|| {
        act.action.child_command_id = command_id;
        act.action.clone()
    })
}

/// Sends `actions` as `clx_plan` lines that each fit a frame.
fn clx_announce(command_id: &str, actions: Vec<ClxAction>, env: &ClxEnv) {
    for line in tickbrew_proto::clx_plan_lines(command_id, actions) {
        let _ = env.out.send(line);
    }
}

/// A new panic close: announces it, plans every action, then sends the cancels.
fn clx_start(spec: &PanicSpec, env: &ClxEnv) -> ClxRun {
    let _ = env.out.send(EngineMessage::CommandReceived {
        command_id: spec.command_id.clone(),
        client_order_id: String::new(),
        duplicate: false,
    });
    let mut run = ClxRun {
        command_id: spec.command_id.clone(),
        commands: Arc::clone(&spec.commands),
        accounts: Vec::new(),
        children: 0,
    };
    let mut plan = Vec::new();
    // Before anything is planned or sent, offline accounts included: no conversion of these accounts is left
    // to place a market order while, or after, the panic close acts.
    for def in &spec.accounts {
        clx_abort_conversions(&def.name, None, env);
    }
    for def in &spec.accounts {
        let (catching_up, sequence) = account_catch_up_state(&spec.commands, &def.name);
        let mut account = ClxAccount {
            authority: env
                .settings
                .and_then(|settings| settings.get(&def.name))
                .map_or(Authority::Full, |s| s.authority),
            def: def.clone(),
            phase: ClxPhase::Cancel,
            since: std::time::Instant::now(),
            recovery_seen: catching_up,
            awaiting_catch_up: catching_up,
            catch_up_seq: if catching_up { sequence } else { 0 },
            planned: HashMap::new(),
            unchecked: None,
            acts: Vec::new(),
        };
        clx_plan_orders(&mut run, &mut account, env);
        clx_plan_positions(&mut run, &mut account, env);
        if clx_connected(env, def) == Some(false) {
            // The engine knows the connector is offline: nothing is sent, everything is reported as not closed.
            for act in &mut account.acts {
                if act.result.is_some() {
                    continue;
                }
                act.watch = ClxWatch::None;
                act.result = Some(clx_not_connected());
            }
            account.phase = ClxPhase::Done;
            account.unchecked = account_unchecked(&spec.commands, &def.name);
        }
        plan.extend(account.acts.iter().map(|a| a.action.clone()));
        run.accounts.push(account);
    }
    clx_announce(&run.command_id, plan, env);
    let mut accounts = std::mem::take(&mut run.accounts);
    for account in &mut accounts {
        if account.phase == ClxPhase::Cancel {
            clx_send_cancels(&run, account, env);
        }
    }
    run.accounts = accounts;
    run
}

/// Ends the conversions in progress (`stop_in_market = market`) of `account`, or only that of `only`, because a
/// panic close is acting on it (`docs/protocol-v1.md` § `panic_close`, step 2): each `conversion` line says
/// `aborted` with the reason `panic_close`, and the conversion is `PanicAborted`, so no step still queued for it
/// places a market order. A conversion whose own cancel is in flight (`Waiting`) keeps that cancel and stays
/// `converting` until its answer. A queued step has no cancel in flight, so its order is no longer `converting`
/// and the panic close's cancel can take it over if needed. Returns whether it ended one.
fn clx_abort_conversions(account: &str, only: Option<&ClientOrderId>, env: &ClxEnv) -> bool {
    let mut lines = Vec::new();
    {
        let meta = env.meta.borrow();
        for (id, m) in meta.iter() {
            if m.account != account || only.is_some_and(|o| o != id) {
                continue;
            }
            let (cause, route, queued) = match &*m.conversion.borrow() {
                Conversion::Queued { cause, submit } => (
                    cause.clone(),
                    if *submit {
                        ConversionRoute::Direct
                    } else {
                        ConversionRoute::CancelFirst
                    },
                    true,
                ),
                Conversion::Waiting { cause } => {
                    (cause.clone(), ConversionRoute::CancelFirst, false)
                }
                Conversion::MarketQueued { cause } => {
                    (cause.clone(), ConversionRoute::CancelFirst, true)
                }
                _ => continue,
            };
            if queued && let Some(record) = registry(&m.commands).orders.get_mut(id.as_str()) {
                record.converting = false;
            }
            *m.conversion.borrow_mut() = Conversion::PanicAborted;
            lines.push(EngineMessage::Conversion {
                stage: ConversionStage::Aborted,
                account: m.account.clone(),
                order_command_id: m.command_id.clone(),
                cause_command_id: cause,
                market_command_id: format!("{}{MARKET_ORDER_SUFFIX}", m.command_id),
                route,
                quantity: None,
                reduce_only: None,
                reason: Some("panic_close".into()),
            });
        }
    }
    let ended = !lines.is_empty();
    for line in lines {
        let _ = env.out.send(line);
    }
    ended
}

/// The strategy or venue label proves ownership; an unclassified startup order stays unknown.
fn clx_order_owner(commands: &Commands, account: &str, order: &OrderAny) -> Owner {
    if order.strategy_id() == StrategyId::from(STRATEGY_ID) {
        return Owner::Tickbrew;
    }
    order_owner(&registry(commands), account, order)
}

fn order_owner(registry: &Registry, account: &str, order: &OrderAny) -> Owner {
    if order.strategy_id() == StrategyId::from(STRATEGY_ID) {
        return Owner::Tickbrew;
    }
    let ownership = &registry.ownership;
    let label = order
        .venue_order_id()
        .and_then(|id| ownership.labels.get(account)?.order(&id));
    match label {
        Some(true) => Owner::Tickbrew,
        Some(false) => Owner::External,
        None if !ownership.started
            || ownership.startup_orders.contains(&order.client_order_id()) =>
        {
            Owner::Unknown
        }
        None => Owner::External,
    }
}

fn clx_left(authority: Authority, owner: Owner) -> Option<(ClxOutcome, Option<String>)> {
    match (authority, owner) {
        (Authority::Own, Owner::External) => Some((ClxOutcome::LeftExternal, None)),
        (Authority::Own, Owner::Unknown) => Some((ClxOutcome::LeftUnknownOwner, None)),
        _ => None,
    }
}

/// Adds an action for every working order of the account: every order of the venue that has not ended (open, in
/// flight, held by the `OrderEmulator`, or not acknowledged yet), whoever owns it. A closing order is not a
/// working order: its position is the action. An order whose cancel is already in flight keeps that cancel's
/// `command_id`.
fn clx_plan_orders(run: &mut ClxRun, account: &mut ClxAccount, env: &ClxEnv) {
    let venue = Venue::new(account.def.venue.as_str());
    let found: Vec<(ClientOrderId, String, usize, Owner)> = env
        .cache
        .borrow()
        .orders(Some(&venue), None, None, None, None)
        .iter()
        .filter(|o| !o.is_closed())
        .map(|o| {
            (
                o.client_order_id(),
                o.instrument_id().symbol.to_string(),
                cancel_refusals(o).len(),
                if account.authority == Authority::Own {
                    clx_order_owner(&run.commands, &account.def.name, o)
                } else {
                    Owner::Tickbrew
                },
            )
        })
        .collect();
    for (id, symbol, rejects, owner) in found {
        if account.acts.iter().any(|a| {
            a.action.target == ClxTarget::Order
                && a.action.target_id == id.as_str()
                && !(owner == Owner::Tickbrew
                    && matches!(a.result, Some((ClxOutcome::LeftUnknownOwner, _))))
        }) {
            continue;
        }
        let left = clx_left(account.authority, owner);
        let (closes, cancel) = {
            let r = registry(&run.commands);
            (
                r.orders
                    .get(id.as_str())
                    .is_some_and(|o| o.closes_position.is_some()),
                cancel_in_flight(&r, &id),
            )
        };
        if closes {
            continue;
        }
        let order_command_id = env.meta.borrow().get(&id).map(|m| m.command_id.clone());
        let adopted = cancel.is_some();
        let action = ClxAction {
            account: account.def.name.clone(),
            target: ClxTarget::Order,
            target_id: id.to_string(),
            symbol,
            child_command_id: if left.is_some() {
                String::new()
            } else {
                cancel.unwrap_or_else(|| run.next_child())
            },
            order_command_id,
        };
        account.acts.push(ClxAct {
            action,
            watch: if left.is_some() {
                ClxWatch::None
            } else {
                ClxWatch::Order {
                    id,
                    rejects,
                    sent: false,
                }
            },
            result: left,
            adopted,
        });
    }
}

/// Adds an action for every position the account has open now (any strategy) that has no action yet. A position
/// whose single close is in flight keeps that close's `command_id`.
fn clx_plan_positions(run: &mut ClxRun, account: &mut ClxAccount, env: &ClxEnv) {
    let nautilus_account = AccountId::from(account.def.nautilus_account().as_str());
    let found: Vec<(PositionId, String, Owner, (PositionSide, Quantity))> = env
        .cache
        .borrow()
        .positions_open(None, None, None, Some(&nautilus_account), None)
        .iter()
        .map(|p| {
            (
                p.id,
                p.instrument_id.symbol.to_string(),
                if account.authority == Authority::Own {
                    position_owner(
                        &run.commands,
                        &account.def.name,
                        p.id.as_str(),
                        p.ts_opened.as_u64(),
                        p.strategy_id,
                    )
                } else {
                    Owner::Tickbrew
                },
                (p.side, p.quantity),
            )
        })
        .collect();
    let catch_up_seq = account.post_catch_up_seq();
    for (id, symbol, owner, now) in found {
        let refused = catch_up_seq.and_then(|seq| {
            refused_panic_close_after(&run.commands, &account.def.name, seq, &id, env)
        });
        if account
            .acts
            .iter()
            .any(|a| a.action.target == ClxTarget::Position && a.action.target_id == id.as_str())
        {
            // A completed close may leave exactly the original volume after a concurrent add.
            // Compare the last action as well as side and volume; an unanswered close is never repeated.
            let reduced = account
                .acts
                .iter()
                .rev()
                .find_map(|a| match &a.watch {
                    ClxWatch::Position { id: p, close } if *p == id => Some(
                        a.result.is_some()
                            && close.as_ref().is_some_and(|close| {
                                env.cache
                                    .borrow()
                                    .order(close)
                                    .is_some_and(|o| o.is_closed() && !o.filled_qty().is_zero())
                            }),
                    ),
                    _ => None,
                })
                .unwrap_or(false);
            let ours = account.authority == Authority::Full || owner == Owner::Tickbrew;
            let changed = ours
                && account.recovery_seen
                && (reduced || account.planned.get(&id) != Some(&now));
            // A refusal this run already shows is what it planned last: only a change asks for another close.
            // One it does not show is taken below, once no action of the position is unanswered.
            let shown = refused.as_ref().is_some_and(|(_, command_id)| {
                account
                    .acts
                    .iter()
                    .any(|a| a.action.child_command_id == *command_id)
            });
            if ours && shown {
                account.planned.insert(id, now);
            }
            if !changed
                || shown
                || account.acts.iter().any(|a| {
                    matches!(a.watch, ClxWatch::Position { id: p, .. } if p == id)
                        && a.result.is_none()
                })
            {
                continue;
            }
        }
        let left = clx_left(account.authority, owner);
        // Only a position this run may close takes a place in `planned`: one left for its unknown owner has to
        // count as new once it is known to be TickBrew's.
        if left.is_none() {
            account.planned.insert(id, now);
        }
        let in_flight = if left.is_none() {
            close_in_flight(&run.commands, &account.def.name, id.as_str())
        } else {
            None
        };
        let refused = refused.filter(|_| left.is_none() && in_flight.is_none());
        let adopted = in_flight.is_some();
        let child = if left.is_some() {
            String::new()
        } else {
            in_flight
                .or_else(|| refused.clone())
                .map_or_else(|| run.next_child(), |(_, command_id)| command_id)
        };
        let mut act = ClxAct {
            action: ClxAction {
                account: account.def.name.clone(),
                target: ClxTarget::Position,
                target_id: id.to_string(),
                symbol,
                child_command_id: child,
                order_command_id: None,
            },
            watch: if left.is_some() {
                ClxWatch::None
            } else {
                ClxWatch::Position { id, close: None }
            },
            result: left,
            adopted,
        };
        if let Some(refusal) = refused {
            clx_take_refusal(&mut act, &mut account.planned, refusal, env);
        }
        account.acts.push(act);
    }
}

/// The reasons of the cancel refusals the order has had (`cancel_rejected` and `cancel_denied`), oldest first.
fn cancel_refusals(order: &OrderAny) -> Vec<String> {
    order
        .events()
        .iter()
        .filter_map(|e| match e {
            OrderEventAny::CancelRejected(e) => Some(e.reason.to_string()),
            OrderEventAny::CancelDenied(e) => Some(e.reason.to_string()),
            _ => None,
        })
        .collect()
}

/// Whether the engine's own cancel of a converting stop is in flight: the conversion waits for it, or went on
/// without waiting. A conversion still queued has sent none.
fn conversion_cancel_in_flight(env: &ClxEnv, id: &ClientOrderId) -> bool {
    env.meta.borrow().get(id).is_none_or(|m| {
        !matches!(
            *m.conversion.borrow(),
            Conversion::Queued { .. } | Conversion::None
        )
    })
}

/// What to do about the cancel of an order.
enum CancelStep {
    /// Send it.
    Send,
    /// One is in flight already (the `command_id` of a client's, when there is one): wait for its answer.
    Await(Option<String>),
}

/// The command already canceling this order, regardless of who submitted the order.
fn cancel_in_flight(r: &Registry, id: &ClientOrderId) -> Option<String> {
    r.orders
        .get(id.as_str())
        .and_then(|o| o.cancel.clone())
        .or_else(|| {
            r.external_cancel
                .get(id)
                .filter(|(c, _)| c.state == tickbrew_proto::ExternalCancelState::Pending)
                .map(|(c, _)| c.command_id.clone())
        })
}

/// Sends the cancel of every order action of the account that is ready, through the same path as a single cancel.
/// A cancel already in flight (a client's, a conversion's own, or an earlier panic close's) is awaited, not sent
/// again. An order the venue has not acknowledged yet waits: it is looked at again on every step.
fn clx_send_cancels(run: &ClxRun, account: &mut ClxAccount, env: &ClxEnv) {
    let mut retargeted = Vec::new();
    let mut to_send: Vec<OrderAny> = Vec::new();
    let mut taken_over = Vec::new();
    for act in &mut account.acts {
        if act.result.is_some() {
            continue;
        }
        let ClxWatch::Order { id, sent, .. } = &mut act.watch else {
            continue;
        };
        if *sent {
            continue;
        }
        let Some(order) = env.cache.borrow().order(id).map(|o| o.clone()) else {
            act.result = Some((
                ClxOutcome::Unknown,
                Some("the order is not in NautilusTrader's cache".into()),
            ));
            continue;
        };
        if order.is_closed() {
            continue; // its terminal state is the answer
        }
        if !clx_cancelable(&order) {
            continue; // not acknowledged yet
        }
        let expired = (account.authority == Authority::Own || account.recovery_seen)
            && account.since.elapsed() >= env.deadline;
        if expired && account.phase == ClxPhase::Cancel {
            continue; // canceled in the close phase, under its deadline
        }
        let step = if expired {
            let existing = cancel_in_flight(&registry(&run.commands), id);
            if order.status() == OrderStatus::PendingCancel
                || existing.is_some()
                || env.external_cancels.borrow().get(id) == Some(&cancel_refusals(&order).len())
            {
                *sent = true;
                if let Some(command_id) = existing
                    && act.action.child_command_id != command_id
                {
                    act.action.child_command_id = command_id;
                    act.adopted = true;
                    retargeted.push(act.action.clone());
                }
                continue;
            }
            act.result = Some((
                ClxOutcome::Unknown,
                Some("the deadline passed before sending, so no cancel was sent".into()),
            ));
            continue;
        } else if order.status() == OrderStatus::PendingCancel {
            CancelStep::Await(cancel_in_flight(&registry(&run.commands), id))
        } else {
            let mut registry = registry(&run.commands);
            if let Some(record) = registry.orders.get_mut(id.as_str()) {
                if let Some(cancel) = record.cancel.clone() {
                    CancelStep::Await(Some(cancel))
                } else if record.converting && conversion_cancel_in_flight(env, id) {
                    CancelStep::Await(None)
                } else {
                    if record.converting {
                        // A conversion still queued: the panic close takes the stop over, so it is no longer
                        // `converting` (its events then answer this cancel's `child_command_id`).
                        record.converting = false;
                        taken_over.push(*id);
                    }
                    record.cancel = Some(act.action.child_command_id.clone());
                    registry
                        .commands
                        .entry(command_key(&act.action.child_command_id))
                        .or_insert(CommandEntry {
                            kind: CommandKind::Cancel,
                            client_order_id: id.to_string(),
                        });
                    CancelStep::Send
                }
            } else {
                let refusals = cancel_refusals(&order).len();
                let mut ledger = env.external_cancels.borrow_mut();
                if ledger.get(id) == Some(&refusals) {
                    CancelStep::Await(cancel_in_flight(&registry, id))
                } else {
                    ledger.insert(*id, refusals);
                    CancelStep::Send
                }
            }
        };
        *sent = true;
        match step {
            CancelStep::Send => to_send.push(order),
            CancelStep::Await(Some(command_id)) if command_id != act.action.child_command_id => {
                act.action.child_command_id = command_id;
                act.adopted = true;
                retargeted.push(act.action.clone());
            }
            CancelStep::Await(_) => {}
        }
    }
    for id in &taken_over {
        clx_abort_conversions(&account.def.name, Some(id), env);
    }
    if !retargeted.is_empty() {
        clx_announce(&run.command_id, retargeted, env);
    }
    for order in &to_send {
        dispatch_cancel(env.trader_id, &account.def, order);
    }
}

/// The outcome of a cancel from the cached order, `None` while it has no terminal answer.
fn clx_poll_order(
    env: &ClxEnv,
    id: &ClientOrderId,
    rejects: usize,
) -> Option<(ClxOutcome, Option<String>)> {
    let cache = env.cache.borrow();
    let Some(order) = cache.order(id) else {
        return Some((
            ClxOutcome::Unknown,
            Some("the order is not in NautilusTrader's cache".into()),
        ));
    };
    if order.is_closed() {
        return Some(match order.status() {
            OrderStatus::Canceled => (ClxOutcome::Canceled, None),
            OrderStatus::Filled => (ClxOutcome::Filled, None),
            OrderStatus::Expired => (ClxOutcome::Canceled, Some("the order expired".into())),
            other => (ClxOutcome::Rejected, Some(ended_reason(&order, other))),
        });
    }
    let refusals = cancel_refusals(&order);
    if refusals.len() > rejects {
        return Some((ClxOutcome::Rejected, refusals.last().cloned()));
    }
    None
}

/// The reason NautilusTrader gave when an order ended `rejected` or `denied`, verbatim.
fn ended_reason(order: &OrderAny, status: OrderStatus) -> String {
    order
        .events()
        .iter()
        .rev()
        .find_map(|e| match e {
            OrderEventAny::Rejected(e) => Some(e.reason.to_string()),
            OrderEventAny::Denied(e) => Some(e.reason.to_string()),
            _ => None,
        })
        .unwrap_or_else(|| format!("the order ended {status:?}"))
}

/// The outcome of a close from the cached position and closing order, `None` while it has no terminal answer. An
/// `adopted` close (a client's, in flight) whose command never reached NautilusTrader is a refusal too.
fn clx_poll_position(
    env: &ClxEnv,
    commands: &Commands,
    id: &PositionId,
    close: Option<&ClientOrderId>,
    adopted: bool,
) -> Option<(ClxOutcome, Option<String>)> {
    let cache = env.cache.borrow();
    match cache.position(id) {
        Some(position) if position.is_closed() => return Some((ClxOutcome::Closed, None)),
        Some(_) => {}
        None => {
            return Some((
                ClxOutcome::Unknown,
                Some("the position is not in NautilusTrader's cache".into()),
            ));
        }
    }
    let close = close?;
    let Some(order) = cache.order(close) else {
        let gone = adopted && !registry(commands).orders.contains_key(close.as_str());
        return gone.then(|| {
            (
                ClxOutcome::Rejected,
                Some("the close in flight never reached NautilusTrader".into()),
            )
        });
    };
    match order.status() {
        status @ (OrderStatus::Rejected
        | OrderStatus::Denied
        | OrderStatus::Canceled
        | OrderStatus::Expired) => Some((ClxOutcome::Rejected, Some(ended_reason(&order, status)))),
        OrderStatus::Filled => Some((
            ClxOutcome::Rejected,
            Some("the closing order filled but the position is still open".into()),
        )),
        _ => None,
    }
}

/// Starts the closes of an account: reads its open positions fresh (a position that closed and opened again
/// while the orders were canceled is open now, and is closed), then closes each through the close path of a
/// single `close_position` (reduce-only market order tied to the position), except the one already in flight.
fn clx_begin_close(run: &mut ClxRun, account: &mut ClxAccount, env: &ClxEnv, replanning: bool) {
    let expired = replanning
        && (account.authority == Authority::Own || account.recovery_seen)
        && account.since.elapsed() >= env.deadline;
    account.phase = ClxPhase::Close;
    if !replanning {
        account.since = std::time::Instant::now();
    }
    let before = account.acts.len();
    if !replanning || !account.awaiting_catch_up {
        clx_plan_positions(run, account, env);
    }
    let mut announce: Vec<ClxAction> = account.acts[before..]
        .iter()
        .map(|a| a.action.clone())
        .collect();
    let nautilus_account = AccountId::from(account.def.nautilus_account().as_str());
    let open: Vec<PositionId> = env
        .cache
        .borrow()
        .positions_open(None, None, None, Some(&nautilus_account), None)
        .iter()
        .map(|p| p.id)
        .collect();
    let offline = clx_connected(env, &account.def) == Some(false);
    let catch_up_seq = account.post_catch_up_seq();
    let mut to_send = Vec::new();
    for (index, act) in account.acts.iter_mut().enumerate() {
        let ClxWatch::Position { id, close } = &mut act.watch else {
            continue;
        };
        if act.result.is_some() || close.is_some() {
            continue;
        }
        if !open.contains(id) {
            act.result = Some((
                ClxOutcome::Closed,
                Some("the position was already closed when the closes began".into()),
            ));
            continue;
        }
        let in_flight = close_in_flight(&run.commands, &account.def.name, id.as_str());
        // A refusal already known is the answer, whether or not the client is connected now.
        if in_flight.is_none()
            && let Some(refusal) = catch_up_seq.and_then(|seq| {
                refused_panic_close_after(&run.commands, &account.def.name, seq, id, env)
            })
        {
            announce.extend(clx_take_refusal(act, &mut account.planned, refusal, env));
            continue;
        }
        if offline {
            act.result = Some(clx_not_connected());
            continue;
        }
        if let Some((close_id, command_id)) = in_flight {
            *close = Some(close_id);
            act.adopted = true;
            if act.action.child_command_id != command_id {
                act.action.child_command_id = command_id;
                announce.push(act.action.clone());
            }
            continue;
        }
        if act.adopted {
            // The close that was in flight ended without closing the position: this is a new decision on
            // confirmed state, under a command id of its own.
            act.adopted = false;
            act.action.child_command_id = run.next_child();
            announce.push(act.action.clone());
        }
        if expired {
            act.result = Some((
                ClxOutcome::Unknown,
                Some("the deadline passed before sending, so no close was sent".into()),
            ));
        } else {
            to_send.push(index);
        }
    }
    if !announce.is_empty() {
        clx_announce(&run.command_id, announce, env);
    }
    let mut readopted = Vec::new();
    for index in to_send {
        readopted.extend(clx_close_act(run, account, index, env));
    }
    if !readopted.is_empty() {
        clx_announce(&run.command_id, readopted, env);
    }
}

/// Sends the close of the position action `index` under its `child_command_id`. When a close of the position
/// is already open (found under the lock that reserves this one), nothing is sent: the action adopts it, and is
/// returned to be announced again with that close's `command_id`.
fn clx_close_act(
    run: &ClxRun,
    account: &mut ClxAccount,
    index: usize,
    env: &ClxEnv,
) -> Option<ClxAction> {
    let def = account.def.clone();
    if let ClxWatch::Position { id, .. } = account.acts[index].watch
        && let Some(position) = env.cache.borrow().position(&id)
    {
        account
            .planned
            .insert(id, (position.side, position.quantity));
    }
    let act = &mut account.acts[index];
    let ClxWatch::Position { id, close } = &mut act.watch else {
        return None;
    };
    match clx_send_close(run, &def, id, &act.action.child_command_id, env) {
        Ok(CloseSent::Sent(client_order_id)) => {
            *close = Some(client_order_id);
            None
        }
        Ok(CloseSent::Adopted(client_order_id, command_id)) => {
            *close = Some(client_order_id);
            act.adopted = true;
            (act.action.child_command_id != command_id).then(|| {
                act.action.child_command_id = command_id;
                act.action.clone()
            })
        }
        Err(reason) => {
            act.result = Some((ClxOutcome::Rejected, Some(reason)));
            None
        }
    }
}

/// A position whose close in flight (a client's) ended without closing it gets a close of its own: a new action
/// under a new `child_command_id`, announced before it is sent. The ended close keeps its own result.
fn clx_follow_up(run: &mut ClxRun, account: &mut ClxAccount, env: &ClxEnv) {
    if account.since.elapsed() >= env.deadline {
        // Past the deadline a close sent now would be `unknown` on this very tick: the close that ended keeps
        // its own result (`rejected`) and nothing is sent.
        return;
    }
    let catch_up_seq = account.post_catch_up_seq();
    let mut spawned = Vec::new();
    for act in &mut account.acts {
        let ClxWatch::Position { id, .. } = &act.watch else {
            continue;
        };
        if act.adopted && matches!(act.result, Some((ClxOutcome::Rejected, _))) {
            act.adopted = false;
            if catch_up_seq.is_some_and(|seq| {
                refused_panic_close_after(&run.commands, &account.def.name, seq, id, env).is_some()
            }) {
                continue;
            }
            spawned.push((*id, act.action.clone()));
        }
    }
    if spawned.is_empty() {
        return;
    }
    let offline = clx_connected(env, &account.def) == Some(false);
    let first = account.acts.len();
    for (id, mut action) in spawned {
        let position = env
            .cache
            .borrow()
            .position(&id)
            .filter(|p| p.is_open())
            .map(|p| (p.side, p.quantity));
        let Some(now) = position else {
            continue;
        };
        if account.acts.iter().any(|a| {
            matches!(a.watch, ClxWatch::Position { id: p, .. } if p == id) && a.result.is_none()
        }) {
            continue;
        }
        account.planned.insert(id, now);
        action.child_command_id = run.next_child();
        action.order_command_id = None;
        account.acts.push(ClxAct {
            action,
            watch: ClxWatch::Position { id, close: None },
            result: offline.then(clx_not_connected),
            adopted: false,
        });
    }
    if account.acts.len() == first {
        return;
    }
    let announce: Vec<ClxAction> = account.acts[first..]
        .iter()
        .map(|a| a.action.clone())
        .collect();
    clx_announce(&run.command_id, announce, env);
    let mut readopted = Vec::new();
    for index in first..account.acts.len() {
        if account.acts[index].result.is_none() {
            readopted.extend(clx_close_act(run, account, index, env));
        }
    }
    if !readopted.is_empty() {
        clx_announce(&run.command_id, readopted, env);
    }
}

/// What `clx_send_close` did.
enum CloseSent {
    /// A close of the panic close's own was started: its closing order.
    Sent(ClientOrderId),
    /// A close of the position was already open (a client's, or another panic close's): its closing order and
    /// its `command_id`. Nothing was sent.
    Adopted(ClientOrderId, String),
}

/// Reserves a close of `position_id` under `child` and hands it to the close path of a single close.
fn clx_send_close(
    run: &ClxRun,
    def: &AccountDef,
    position_id: &PositionId,
    child: &str,
    env: &ClxEnv,
) -> Result<CloseSent, String> {
    let key = command_key(child);
    let (side, quantity) = env
        .cache
        .borrow()
        .position(position_id)
        .map_or((PositionSide::Flat, Quantity::from(0)), |p| {
            (p.side, p.quantity)
        });
    let client_order_id = {
        let mut registry = registry(&run.commands);
        // The check for a close of the position that is open and the reservation of this one are one step
        // under one lock: a client's `close_position` reserved a moment ago, or a close of another panic
        // close, is adopted and no second close is sent.
        if let Some((open_id, open_command)) = registry
            .orders
            .iter()
            .find(|(_, o)| {
                !o.closed
                    && o.account == def.name
                    && o.closes_position.as_deref() == Some(position_id.as_str())
            })
            .map(|(id, o)| (ClientOrderId::from(id.as_str()), o.command_id.clone()))
        {
            return Ok(CloseSent::Adopted(open_id, open_command));
        }
        if registry.commands.contains_key(&key) {
            return Err(format!(
                "command_id {child} is already used by another command"
            ));
        }
        let client_order_id = registry.next_client_order_id();
        let catching_up = registry
            .recovery
            .get(&def.name)
            .is_some_and(|(state, online)| {
                !*online || *state == tickbrew_ctrader_adapter::AccountLinkState::CatchingUp
            });
        let close_origin = CloseOrigin::PanicClose {
            sequence: registry.sequence,
            outside_catch_up: !catching_up,
            side,
            quantity,
        };
        registry.commands.insert(
            key,
            CommandEntry {
                kind: CommandKind::ClosePosition,
                client_order_id: client_order_id.clone(),
            },
        );
        registry.orders.insert(
            client_order_id.clone(),
            OrderRecord {
                account: def.name.clone(),
                symbol: String::new(),
                order_type: OrderType::Market,
                closed: false,
                cancel: None,
                modify: None,
                converting: false,
                closes_position: Some(position_id.to_string()),
                close_origin,
                command_id: child.to_owned(),
            },
        );
        client_order_id
    };
    let spec = CloseSpec {
        expires_at: None,
        command_id: child.to_owned(),
        client_order_id: client_order_id.clone(),
        account: def.clone(),
        position_id: position_id.to_string(),
        commands: Arc::clone(&run.commands),
    };
    match start_close(
        &spec,
        env.cache,
        env.trader_id,
        env.meta,
        env.out,
        true,
        true,
    ) {
        Ok(()) => Ok(CloseSent::Sent(ClientOrderId::from(
            client_order_id.as_str(),
        ))),
        Err((_, message)) => {
            release_close(&spec);
            Err(message)
        }
    }
}

/// Whether `act` is waited for in `phase`.
fn clx_phase_act(act: &ClxAct, phase: ClxPhase) -> bool {
    match act.watch {
        ClxWatch::Order { .. } => phase == ClxPhase::Cancel,
        ClxWatch::Position { .. } => phase == ClxPhase::Close,
        ClxWatch::None => false,
    }
}

/// Moves a panic close forward from what the cache holds now. Returns `true` when it is over and its summary was
/// sent. Nothing is ever resent: an action without a terminal answer by the deadline is `unknown`.
fn clx_step(run: &mut ClxRun, env: &ClxEnv) -> bool {
    let mut accounts = std::mem::take(&mut run.accounts);
    for account in &mut accounts {
        let link_down = account_link_down(&run.commands, &account.def.name);
        if account.phase != ClxPhase::Done {
            let (catching_up, sequence) = account_catch_up_state(&run.commands, &account.def.name);
            account.follow_catch_up(catching_up, link_down, sequence);
        }
        // A link that dropped again ends no catch-up: nothing is planned for the account or sent to it.
        let held = account.recovery_seen && link_down;
        let recovered = account.recovery_seen && !account.awaiting_catch_up;
        if !held && account.phase != ClxPhase::Done {
            let replan =
                !account.awaiting_catch_up && (account.authority == Authority::Own || recovered);
            if replan {
                let before = account.acts.len();
                clx_plan_orders(run, account, env);
                if account.acts.len() > before {
                    clx_announce(
                        &run.command_id,
                        account.acts[before..]
                            .iter()
                            .map(|a| a.action.clone())
                            .collect(),
                        env,
                    );
                }
            }
            // With the link back after the cancel deadline, what it held back goes out with what is known.
            if account.phase == ClxPhase::Close
                && (replan || (account.recovery_seen && account.has_unsent()))
            {
                clx_send_cancels(run, account, env);
                clx_begin_close(run, account, env, true);
            }
        }
        if account.phase == ClxPhase::Cancel && !held {
            // An order acknowledged since the last step can be canceled now.
            clx_send_cancels(run, account, env);
        }
        let phase = account.phase;
        for act in &mut account.acts {
            if act.result.is_some()
                || !(clx_phase_act(act, phase)
                    || ((account.authority == Authority::Own || account.recovery_seen)
                        && matches!(act.watch, ClxWatch::Order { .. })))
            {
                continue;
            }
            act.result = match &act.watch {
                ClxWatch::Order { id, rejects, .. } => clx_poll_order(env, id, *rejects),
                ClxWatch::Position { id, close } => {
                    clx_poll_position(env, &run.commands, id, close.as_ref(), act.adopted)
                }
                ClxWatch::None => None,
            };
        }
        if phase == ClxPhase::Close && !held && !account.awaiting_catch_up {
            clx_follow_up(run, account, env);
            if recovered {
                // Polling the final close can make the remaining volume actionable in this step.
                // Run the last plan before deciding that the phase has no work left.
                clx_begin_close(run, account, env, true);
            }
        }
        let waiting = account.acts.iter().any(|a| {
            a.result.is_none()
                && (clx_phase_act(a, account.phase)
                    || ((account.authority == Authority::Own || account.recovery_seen)
                        && matches!(a.watch, ClxWatch::Order { .. })))
        });
        let late = account.since.elapsed() >= env.deadline;
        match account.phase {
            ClxPhase::Cancel if (!waiting && !account.awaiting_catch_up) || late => {
                for act in &mut account.acts {
                    if act.result.is_none() && clx_phase_act(act, ClxPhase::Cancel) {
                        act.result = match &act.watch {
                            // Not sent, and it still can be: the close phase sends it.
                            ClxWatch::Order {
                                id, sent: false, ..
                            } if account.awaiting_catch_up
                                || held
                                || env
                                    .cache
                                    .borrow()
                                    .order(id)
                                    .is_some_and(|o| clx_cancelable(&o)) =>
                            {
                                None
                            }
                            ClxWatch::Order { sent: false, .. } => Some(clx_unacknowledged()),
                            _ => Some(clx_unknown()),
                        };
                    }
                }
                account.phase = ClxPhase::Close;
                account.since = std::time::Instant::now();
                if !held {
                    clx_send_cancels(run, account, env);
                    clx_begin_close(run, account, env, false);
                }
            }
            ClxPhase::Close if (!waiting && !account.awaiting_catch_up) || late => {
                for act in &mut account.acts {
                    // A previously flat position can reopen during recovery. Report the final picture,
                    // even when its earlier close succeeded and no time remains for another action.
                    if matches!(act.result, Some((ClxOutcome::Closed, _)))
                        && let ClxWatch::Position { id, .. } = &act.watch
                        && env
                            .cache
                            .borrow()
                            .position(id)
                            .is_some_and(|p| !p.is_closed())
                    {
                        act.result = Some((
                            ClxOutcome::Rejected,
                            Some("the position is still open at the end of the close phase".into()),
                        ));
                    }
                    if act.result.is_none() {
                        let unsent = !act.adopted
                            && matches!(
                                act.watch,
                                ClxWatch::Order { sent: false, .. }
                                    | ClxWatch::Position { close: None, .. }
                            );
                        act.result = Some(if held && unsent {
                            clx_not_connected()
                        } else if (account.authority == Authority::Own || account.recovery_seen)
                            && matches!(act.watch, ClxWatch::Order { sent: false, .. })
                        {
                            clx_unacknowledged()
                        } else {
                            clx_unknown()
                        });
                    }
                }
                account.phase = ClxPhase::Done;
                account.unchecked = account_unchecked(&run.commands, &account.def.name);
            }
            _ => {}
        }
    }
    let done = accounts.iter().all(|a| a.phase == ClxPhase::Done);
    run.accounts = accounts;
    if done {
        for line in clx_summary(run) {
            let _ = env.out.send(line);
        }
    }
    done
}

fn clx_unknown() -> (ClxOutcome, Option<String>) {
    (
        ClxOutcome::Unknown,
        Some("no terminal answer by the deadline; nothing is resent".into()),
    )
}

fn clx_unacknowledged() -> (ClxOutcome, Option<String>) {
    (
        ClxOutcome::Unknown,
        Some(
            "the venue had not acknowledged the order by the deadline, so no cancel was sent"
                .into(),
        ),
    )
}

/// The summary of a finished panic close: every action with its outcome, accounts in the order listed, as
/// `clx_summary` lines that each fit a frame (the final one is marked `last`).
fn clx_summary(run: &ClxRun) -> Vec<EngineMessage> {
    let mut results: Vec<_> = run
        .accounts
        .iter()
        .flat_map(|a| &a.acts)
        .map(|act| {
            let (outcome, reason) = act.result.clone().unwrap_or_else(clx_unknown);
            ClxResult {
                action: act.action.clone(),
                outcome,
                reason,
            }
        })
        .collect();
    results.sort_by_key(|result| result.outcome != ClxOutcome::LeftUnknownOwner);
    let incomplete = run
        .accounts
        .iter()
        .filter_map(|account| {
            let reason =
                account_unchecked(&run.commands, &account.def.name).or(account.unchecked)?;
            Some(tickbrew_proto::IncompleteAccount {
                account: account.def.name.clone(),
                reason: reason.into(),
            })
        })
        .collect();
    tickbrew_proto::clx_summary_with_incomplete(&run.command_id, results, incomplete)
}

/// Hands a new order to NautilusTrader: to the `OrderEmulator` when the order has an emulation trigger (the
/// Strategy layer does that in NautilusTrader, and TickBrew has none), otherwise to the risk engine. The command
/// path of a client's submit and of a conversion's market order.
fn dispatch_submit(order: &OrderAny, trader_id: TraderId, client_id: ClientId) {
    dispatch_submit_for(order, trader_id, client_id, None);
}

/// [`dispatch_submit`] for an order tied to `position_id` (a position close).
fn dispatch_submit_for(
    order: &OrderAny,
    trader_id: TraderId,
    client_id: ClientId,
    position_id: Option<PositionId>,
) {
    let cmd = SubmitOrder::from_order(
        order,
        trader_id,
        Some(client_id),
        position_id,
        UUID4::new(),
        UnixNanos::from(now_ns()),
    );
    let endpoint = if order.emulation_trigger().is_some() {
        MessagingSwitchboard::order_emulator_execute()
    } else {
        MessagingSwitchboard::risk_engine_execute()
    };
    msgbus::send_trading_command(endpoint, TradingCommand::SubmitOrder(cmd));
}

/// The wire message of one tick NautilusTrader received for a broker account, in NautilusTrader's own fields.
/// A side with size zero carries no size (the venue sent none, as cTrader spots do), so it is left out instead of
/// being sent as a size of zero.
fn quote_message(account: Option<String>, quote: &QuoteTick) -> EngineMessage {
    let size = |q: &Quantity| (!q.is_zero()).then(|| q.to_string());
    EngineMessage::Quote {
        account,
        symbol: quote.instrument_id.symbol.to_string(),
        bid: quote.bid_price.to_string(),
        ask: quote.ask_price.to_string(),
        bid_size: size(&quote.bid_size),
        ask_size: size(&quote.ask_size),
        ts_event: quote.ts_event.as_u64(),
        ts_init: Some(quote.ts_init.as_u64()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // NautilusTrader permits only one LiveNode in a process, including these report fixtures.
    static REPORT_NODE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    #[test]
    fn a_change_of_link_state_or_connection_is_announced_once() {
        use tickbrew_ctrader_adapter::AccountLinkState as Adapter;
        use tickbrew_proto::LinkState as Wire;
        let commands = Commands::default();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let out = Output::Test(tx);
        let mut sample = |links: &[(&str, Adapter, bool)]| {
            announce_links(&commands, links.iter().copied(), &out);
            std::iter::from_fn(|| rx.try_recv().ok())
                .map(|message| match message {
                    EngineMessage::AccountLink {
                        account,
                        state,
                        connected,
                        ts_event,
                    } => {
                        assert!(ts_event > 0);
                        (account, state, connected)
                    }
                    other => panic!("{other:?}"),
                })
                .collect::<Vec<_>>()
        };
        let line = |account: &str, state, connected| (account.to_owned(), state, connected);
        // An engine with simulated accounts only has no link to sample.
        assert!(sample(&[]).is_empty());
        assert_eq!(
            sample(&[("CT-1", Adapter::Current, true)]),
            [line("CT-1", Wire::Current, true)]
        );
        assert!(sample(&[("CT-1", Adapter::Current, true)]).is_empty());
        assert_eq!(
            sample(&[("CT-1", Adapter::Current, false)]),
            [line("CT-1", Wire::Current, false)]
        );
        assert_eq!(
            sample(&[("CT-1", Adapter::CatchingUp, false)]),
            [line("CT-1", Wire::CatchingUp, false)]
        );
        // Each account is compared with its own last value.
        assert_eq!(
            sample(&[
                ("CT-1", Adapter::CatchingUp, false),
                ("CT-2", Adapter::Incomplete, true)
            ]),
            [line("CT-2", Wire::Incomplete, true)]
        );
    }

    #[test]
    fn restored_order_tags_cover_submit_close_and_market_policy() {
        for (closes, policy) in [
            (None, StopInMarket::Reject),
            (Some("P-1"), StopInMarket::Reject),
            (None, StopInMarket::Market),
        ] {
            let mut p = test_order_params("O-1");
            p.command_id = "Original-CMD";
            p.closes_position = closes;
            if closes.is_some() {
                p.order_type = OrderType::Market;
                p.reduce_only = true;
            }
            if policy == StopInMarket::Market {
                p.order_type = OrderType::Stop;
                p.trigger_price = Some(Price::from("110.00"));
            }
            p.stop_in_market = policy;
            let order = new_order(&p).unwrap_or_else(|_| panic!("build order"));
            let replayed =
                OrderAny::from_events(order.events().into_iter().cloned().collect()).unwrap();
            let tags = parse_order_tags(&replayed).unwrap();
            assert_eq!(tags.command_id, "Original-CMD");
            assert_eq!(tags.account.as_deref(), Some("SIM-001"));
            assert!(
                order
                    .tags()
                    .unwrap()
                    .iter()
                    .any(|t| t.as_str() == "tickbrew.account=SIM-001")
            );
            assert_eq!(tags.closes_position.as_deref(), closes);
            assert_eq!(tags.stop_in_market, policy);
            assert!(
                order
                    .tags()
                    .unwrap()
                    .iter()
                    .any(|t| t.as_str() == "tickbrew.command=Original-CMD")
            );
        }
        let mut order = new_order(&test_order_params("O-2")).unwrap_or_else(|_| panic!("build"));
        if let OrderAny::Limit(ref mut o) = order {
            o.tags = None;
        }
        assert!(parse_order_tags(&order).is_none());
    }

    // S2/S13: pin NautilusTrader's timeout decision through its public manager interface.
    #[test]
    fn unanswered_cancel_inflight_check_invents_a_rejection() {
        use nautilus_live::execution::{config::ExecutionManagerConfig, manager::ExecutionManager};
        use nautilus_model::events::OrderPendingCancel;
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        let p = test_order_params("timeout-cancel");
        cache
            .borrow_mut()
            .add_order(
                new_order(&p).unwrap_or_else(|_| panic!("test order")),
                None,
                None,
                false,
            )
            .unwrap();
        accepted(&cache, "timeout-cancel");
        cache
            .borrow_mut()
            .update_order(&OrderEventAny::PendingCancel(OrderPendingCancel::new(
                p.trader_id,
                p.strategy_id,
                p.instrument_id,
                p.client_order_id,
                Some(AccountId::from("SIM1-001")),
                UUID4::new(),
                4u64.into(),
                4u64.into(),
                false,
                Some("V-timeout-cancel".into()),
            )))
            .unwrap();
        let mut manager = ExecutionManager::new(
            Rc::new(RefCell::new(nautilus_common::clock::VirtualClock::new())),
            Rc::clone(&cache),
            ExecutionManagerConfig {
                inflight_threshold_ms: 1,
                inflight_max_retries: 1,
                ..Default::default()
            },
        )
        .unwrap();
        manager.register_inflight(p.client_order_id, UUID4::new());
        std::thread::sleep(Duration::from_millis(5));
        let result = manager.check_inflight_orders();
        assert!(result.queries.is_empty());
        assert_eq!(result.events.len(), 1, "{:?}", result.events);
        assert!(
            matches!(&result.events[0], OrderEventAny::CancelRejected(e) if e.client_order_id == p.client_order_id)
        );
        cache.borrow_mut().update_order(&result.events[0]).unwrap();
        assert_eq!(
            cache.borrow().order(&p.client_order_id).unwrap().status(),
            OrderStatus::Accepted
        );
        let again = manager.check_inflight_orders();
        assert!(again.events.is_empty());
        assert!(again.queries.is_empty());
        let submit = test_order_params("unanswered-submit");
        cache
            .borrow_mut()
            .add_order(
                new_order(&submit).unwrap_or_else(|_| panic!("test order")),
                None,
                None,
                false,
            )
            .unwrap();
        submitted(&cache, "unanswered-submit");
        manager.register_inflight(submit.client_order_id, UUID4::new());
        std::thread::sleep(Duration::from_millis(5));
        let retained = manager.check_inflight_orders();
        assert!(retained.events.is_empty());
        assert!(retained.queries.is_empty());
        assert_eq!(
            cache
                .borrow()
                .order(&submit.client_order_id)
                .unwrap()
                .status(),
            OrderStatus::Submitted
        );
    }

    #[test]
    fn catch_up_orders_include_external_and_inflight_but_exclude_local_and_other_accounts() {
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        for id in [
            "working", "external", "inflight", "add", "close", "held", "other",
        ] {
            let mut p = test_order_params(id);
            if id == "held" {
                p.emulation_trigger = Some(TriggerType::BidAsk);
            }
            if id == "close" {
                p.closes_position = Some("701");
                p.reduce_only = true;
            }
            let mut order = new_order(&p).unwrap_or_else(|_| panic!("test order"));
            if id == "external" {
                let mut init = order.init_event().clone();
                init.tags = None;
                order = OrderAny::try_from(init).unwrap();
            }
            cache
                .borrow_mut()
                .add_order(
                    order,
                    (id == "add" || id == "close").then(|| PositionId::from("701")),
                    None,
                    false,
                )
                .unwrap();
            if id != "held" {
                submitted(&cache, id);
            }
            if id == "working" || id == "external" || id == "add" || id == "close" {
                accepted(&cache, id);
            }
            if id == "other" {
                // The account on the venue event takes precedence over the local tag.
                let mut other = cache.borrow().order(&p.client_order_id).unwrap().clone();
                other
                    .apply(OrderEventAny::Accepted(
                        nautilus_model::events::OrderAccepted::new(
                            p.trader_id,
                            p.strategy_id,
                            p.instrument_id,
                            p.client_order_id,
                            "123".into(),
                            "SIM2-001".into(),
                            UUID4::new(),
                            3u64.into(),
                            3u64.into(),
                            false,
                        ),
                    ))
                    .unwrap();
                cache.borrow_mut().update_order(other.last_event()).unwrap();
            }
        }
        let account = account_defs(&EngineConfig::dev()).remove(0);
        let orders = crate::catch_up::open_orders(&cache.borrow(), &account);
        let ids: HashSet<_> = orders.iter().map(|o| o.client_order_id.as_str()).collect();
        assert_eq!(
            ids,
            HashSet::from(["working", "external", "inflight", "add", "close"])
        );
        assert_eq!(
            orders
                .iter()
                .find(|o| o.client_order_id.as_str() == "close")
                .unwrap()
                .close_position_id,
            Some(701)
        );
        assert_eq!(
            orders
                .iter()
                .find(|o| o.client_order_id.as_str() == "add")
                .unwrap()
                .close_position_id,
            None
        );
    }

    fn test_order_params(id: &str) -> OrderParams<'_> {
        OrderParams {
            account: "SIM-001",
            command_id: "cmd",
            closes_position: None,
            stop_in_market: StopInMarket::Reject,
            trader_id: TraderId::from("TICKBREW-001"),
            strategy_id: StrategyId::from(STRATEGY_ID),
            instrument_id: instrument_id("SYN", "SIM1"),
            client_order_id: ClientOrderId::from(id),
            side: OrderSide::Buy,
            quantity: Quantity::from("1"),
            order_type: OrderType::Limit,
            price: Some(Price::from("50.00")),
            trigger_price: None,
            emulation_trigger: None,
            reduce_only: false,
            init_id: UUID4::new(),
            ts_init: UnixNanos::from(1u64),
        }
    }

    #[test]
    fn settings_prepare_stopping_drops_reply_and_stale_candidate() {
        let mut accounts = account_defs(&EngineConfig::dev());
        accounts[0].oms = Oms::Hedging;
        let raw = tickbrew_proto::AccountSettings::default();
        let mut pending = Some((accounts[0].name.clone(), raw));
        let (tx, mut rx) = oneshot::channel();
        prepare_settings(
            &mut pending,
            true,
            &accounts,
            &[(accounts[0].name.clone(), raw)].into(),
            &Default::default(),
            &Default::default(),
            &Commands::default(),
            &[],
            accounts[0].name.clone(),
            raw,
            tx,
        );
        assert!(matches!(
            rx.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        ));
        assert!(pending.is_none());
    }

    #[test]
    fn settings_refusal_clears_candidate_and_never_acknowledges_unapplied_commit() {
        let accounts = account_defs(&EngineConfig::dev());
        let raw = tickbrew_proto::AccountSettings::default();
        let netting = tickbrew_proto::AccountSettings {
            position_mode: tickbrew_proto::settings::PositionMode::Netting,
            ..raw
        };
        let mut pending = Some((accounts[0].name.clone(), raw));
        let (tx, mut rx) = oneshot::channel();
        prepare_settings(
            &mut pending,
            false,
            &accounts,
            &[(accounts[0].name.clone(), raw)].into(),
            &Default::default(),
            &Default::default(),
            &Commands::default(),
            &[],
            accounts[0].name.clone(),
            netting,
            tx,
        );
        assert!(matches!(
            rx.try_recv(),
            Ok(Err((ErrorCode::UnsupportedSetting, _)))
        ));
        assert!(pending.is_none());
        let (tx, mut rx) = oneshot::channel();
        let (out, mut reports) = mpsc::unbounded_channel();
        finish_settings(
            &mut pending,
            Some(EngineMessage::Pong { nonce: 1 }),
            tx,
            &Output::Node(out),
            |_, _| panic!("stale candidate applied"),
        );
        assert!(matches!(
            rx.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        ));
        assert!(reports.try_recv().is_err());
    }

    #[test]
    fn settings_authority_window_settles_at_finish_and_reports_projection_before_commit() {
        use tickbrew_proto::settings::PositionMode;
        for full in [false, true] {
            for commit in [false, true] {
                let mut account = dev_account();
                account.oms = Oms::Hedging;
                let old = tickbrew_proto::AccountSettings {
                    position_mode: PositionMode::Netting,
                    authority: if full {
                        Authority::Full
                    } else {
                        Authority::Own
                    },
                    ..Default::default()
                };
                let candidate = tickbrew_proto::AccountSettings {
                    authority: if full {
                        Authority::Own
                    } else {
                        Authority::Full
                    },
                    ..old
                };
                let mut tracker = crate::virtual_position::Tracker::default();
                tracker.apply(&account.name, old, vec![], 0, &mut |_, _| None);
                let commands = Commands::default();
                let mut pending = None;
                let (tx, mut prepared) = oneshot::channel();
                prepare_settings(
                    &mut pending,
                    false,
                    std::slice::from_ref(&account),
                    &[(account.name.clone(), old)].into(),
                    &Default::default(),
                    &tracker,
                    &commands,
                    &[],
                    account.name.clone(),
                    candidate,
                    tx,
                );
                assert_eq!(prepared.try_recv().unwrap(), Ok(()));
                // Only after preparation does the external position open.
                let (cache, id) = cache_with_position("EXTERNAL");
                let members = virtual_members(&cache.borrow(), &account, &commands);
                tracker.position(members[0].0.clone(), false, 1, &mut |_, _| None);
                let (tx, mut finished) = oneshot::channel();
                let (out, mut reports) = mpsc::unbounded_channel();
                let out = Output::Node(out);
                finish_settings(
                    &mut pending,
                    commit.then_some(EngineMessage::Pong { nonce: 42 }),
                    tx,
                    &out,
                    |name, settings| {
                        for line in tracker.apply(&name, settings, members, 2, &mut |_, _| None) {
                            out.send(line).unwrap();
                        }
                    },
                );
                assert!(pending.is_none());
                assert_eq!(
                    tracker.member_virtual_id(&account.name, &id).is_some(),
                    if commit { !full } else { full }
                );
                if commit {
                    let NodeEvent::Report(projection) = reports.try_recv().unwrap() else {
                        panic!("expected report");
                    };
                    assert!(
                        matches!(projection.message, EngineMessage::VirtualPosition { state, .. }
                        if state == if full { tickbrew_proto::VirtualState::Closed } else { tickbrew_proto::VirtualState::Open })
                    );
                    let NodeEvent::Report(replay) = reports.try_recv().unwrap() else {
                        panic!("expected report");
                    };
                    assert!(
                        matches!(replay.message, EngineMessage::PositionEvent { virtual_id, .. }
                        if virtual_id.is_some() != full)
                    );
                    let NodeEvent::Report(mut committed) = reports.try_recv().unwrap() else {
                        panic!("expected report");
                    };
                    assert_eq!(committed.message, EngineMessage::Pong { nonce: 42 });
                    assert!(finished.try_recv().is_err());
                    committed.acknowledgement.take().unwrap().send(()).unwrap();
                }
                assert_eq!(finished.try_recv(), Ok(()));
                assert!(reports.try_recv().is_err());
            }
        }
    }

    #[test]
    fn settings_commit_waits_for_report_forwarding() {
        let mut pending = Some(("SIM-001".into(), tickbrew_proto::AccountSettings::default()));
        let (tx, mut rx) = oneshot::channel();
        let (out, mut reports) = mpsc::unbounded_channel();
        let applied = std::cell::Cell::new(false);
        finish_settings(
            &mut pending,
            Some(EngineMessage::Pong { nonce: 1 }),
            tx,
            &Output::Node(out),
            |_, _| applied.set(true),
        );
        assert!(applied.get());
        assert!(matches!(
            rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        drop(reports.try_recv().unwrap());
        assert!(matches!(
            rx.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        ));
    }

    #[test]
    fn ctrader_conversion_never_uses_together_even_with_netting_placeholder() {
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let meta = Meta::default();
        let (out, _) = mpsc::unbounded_channel();
        let out = Output::Test(out);
        let env = Env {
            cache: &cache,
            trader_id: TraderId::from("TICKBREW-001"),
            meta: &meta,
            accounts: &[],
            out: &out,
            panic_accounts: &[],
        };
        let mut params = test_order_params("stop");
        params.side = OrderSide::Sell;
        let order = new_order(&params).unwrap_or_else(|_| panic!("build"));
        let mut account = account_defs(&EngineConfig::dev()).remove(0);
        assert!(env.is_pure_exit(&account, &order));
        account.ctrader = true;
        assert!(!env.is_pure_exit(&account, &order));
    }

    #[test]
    fn resolved_oms_checks_settings_without_a_broker_connection() {
        let raw = tickbrew_proto::AccountSettings::default();
        let netting = tickbrew_proto::AccountSettings {
            position_mode: tickbrew_proto::settings::PositionMode::Netting,
            ..raw
        };
        assert_eq!(check_settings_oms(Oms::Hedging, netting), Ok(()));
        assert_eq!(check_settings_oms(Oms::Netting, raw), Ok(()));
        assert_eq!(
            check_settings_oms(Oms::Netting, netting),
            Err((
                ErrorCode::UnsupportedSetting,
                "position_mode: the account is netting natively".into()
            ))
        );
    }

    #[test]
    fn settings_driver_refuses_raw_for_initialized_released_and_partially_filled_orders() {
        for status in [
            OrderStatus::Initialized,
            OrderStatus::Released,
            OrderStatus::PartiallyFilled,
        ] {
            let mut p = test_order_params("algorithm");
            p.quantity = Quantity::from("3");
            let mut order = new_order(&p).unwrap_or_else(|_| panic!("build"));
            if let OrderAny::Limit(ref mut o) = order {
                o.exec_algorithm_id = Some(nautilus_model::identifiers::ExecAlgorithmId::from(
                    NETTING_ALGORITHM_ID,
                ));
            }
            if status == OrderStatus::Released {
                order
                    .apply(OrderEventAny::Emulated(
                        nautilus_model::events::OrderEmulated::new(
                            p.trader_id,
                            p.strategy_id,
                            p.instrument_id,
                            p.client_order_id,
                            UUID4::new(),
                            2u64.into(),
                            2u64.into(),
                        ),
                    ))
                    .unwrap();
                order
                    .apply(OrderEventAny::Released(
                        nautilus_model::events::OrderReleased::new(
                            p.trader_id,
                            p.strategy_id,
                            p.instrument_id,
                            p.client_order_id,
                            Price::from("50.00"),
                            UUID4::new(),
                            3u64.into(),
                            3u64.into(),
                        ),
                    ))
                    .unwrap();
            }
            let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
            cache
                .borrow_mut()
                .add_order(order, None, None, false)
                .unwrap();
            if status == OrderStatus::PartiallyFilled {
                accepted(&cache, "algorithm");
                cache
                    .borrow_mut()
                    .update_order(&OrderEventAny::Filled(
                        nautilus_model::events::OrderFilled::new(
                            p.trader_id,
                            p.strategy_id,
                            p.instrument_id,
                            p.client_order_id,
                            nautilus_model::identifiers::VenueOrderId::from("V-algorithm"),
                            AccountId::from("SIM1-001"),
                            nautilus_model::identifiers::TradeId::from("fill"),
                            p.side,
                            nautilus_model::enums::OrderType::Limit,
                            Quantity::from("1"),
                            Price::from("50.00"),
                            currency("USD").unwrap(),
                            nautilus_model::enums::LiquiditySide::Taker,
                            UUID4::new(),
                            4u64.into(),
                            4u64.into(),
                            false,
                            None,
                            None,
                            None,
                        ),
                    ))
                    .unwrap();
            }
            assert_eq!(
                cache.borrow().order(&p.client_order_id).unwrap().status(),
                status
            );
            let mut accounts = account_defs(&EngineConfig::dev());
            accounts[0].oms = Oms::Hedging;
            let raw = tickbrew_proto::AccountSettings::default();
            let netting = tickbrew_proto::AccountSettings {
                position_mode: tickbrew_proto::settings::PositionMode::Netting,
                ..raw
            };
            let mut pending = Some((accounts[0].name.clone(), netting));
            let (tx, mut rx) = oneshot::channel();
            prepare_settings(
                &mut pending,
                false,
                &accounts,
                &[(accounts[0].name.clone(), netting)].into(),
                &cache.borrow(),
                &Default::default(),
                &Commands::default(),
                &[],
                accounts[0].name.clone(),
                raw,
                tx,
            );
            assert_eq!(
                rx.try_recv().unwrap(),
                Err((
                    ErrorCode::InvalidState,
                    "position_mode: 1 open TICKBREW-NETTING orders, 0 intents in progress".into()
                ))
            );
            assert!(pending.is_none());
        }
    }

    #[test]
    fn raw_guard_counts_open_and_emulated_algorithm_orders_only_on_its_account() {
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        for id in ["open", "closed", "other", "emulated", "ordinary"] {
            let mut p = test_order_params(id);
            if id == "other" {
                p.instrument_id = instrument_id("SYN", "SIM2");
                p.account = "SIM-002";
            }
            if id == "emulated" {
                p.emulation_trigger = Some(TriggerType::BidAsk);
            }
            let mut order = new_order(&p).unwrap_or_else(|_| panic!("build"));
            if id != "ordinary"
                && let OrderAny::Limit(ref mut order) = order
            {
                order.exec_algorithm_id = Some(nautilus_model::identifiers::ExecAlgorithmId::from(
                    NETTING_ALGORITHM_ID,
                ));
            }
            cache
                .borrow_mut()
                .add_order(order, None, None, false)
                .unwrap();
            if id == "emulated" {
                cache
                    .borrow_mut()
                    .update_order(&OrderEventAny::Emulated(
                        nautilus_model::events::OrderEmulated::new(
                            p.trader_id,
                            p.strategy_id,
                            p.instrument_id,
                            p.client_order_id,
                            UUID4::new(),
                            2u64.into(),
                            2u64.into(),
                        ),
                    ))
                    .unwrap();
            } else if id == "other" {
                let account = AccountId::from("SIM2-001");
                for event in [
                    OrderEventAny::Submitted(nautilus_model::events::OrderSubmitted::new(
                        p.trader_id,
                        p.strategy_id,
                        p.instrument_id,
                        p.client_order_id,
                        account,
                        UUID4::new(),
                        2u64.into(),
                        2u64.into(),
                    )),
                    OrderEventAny::Accepted(nautilus_model::events::OrderAccepted::new(
                        p.trader_id,
                        p.strategy_id,
                        p.instrument_id,
                        p.client_order_id,
                        nautilus_model::identifiers::VenueOrderId::from("V-other"),
                        account,
                        UUID4::new(),
                        3u64.into(),
                        3u64.into(),
                        false,
                    )),
                ] {
                    cache.borrow_mut().update_order(&event).unwrap();
                }
            } else {
                accepted(&cache, id);
            }
            if id == "closed" {
                cache
                    .borrow_mut()
                    .update_order(&OrderEventAny::Canceled(
                        nautilus_model::events::OrderCanceled::new(
                            p.trader_id,
                            p.strategy_id,
                            p.instrument_id,
                            p.client_order_id,
                            UUID4::new(),
                            4u64.into(),
                            4u64.into(),
                            false,
                            None,
                            None,
                            None,
                        ),
                    ))
                    .unwrap();
            }
        }
        let account = account_defs(&EngineConfig::dev()).remove(0);
        let cache = cache.borrow();
        assert_eq!(netting_open_orders(&cache, &account), 2);
        assert_eq!(cache.orders_emulated(None, None, None, None, None).len(), 1);
        assert_eq!(
            check_raw_settings(
                &cache,
                &account,
                tickbrew_proto::AccountSettings::default(),
                0
            ),
            Err((
                ErrorCode::InvalidState,
                "position_mode: 2 open TICKBREW-NETTING orders, 0 intents in progress".into()
            ))
        );
        assert_eq!(
            check_raw_settings(
                &cache,
                &account,
                tickbrew_proto::AccountSettings {
                    position_mode: tickbrew_proto::settings::PositionMode::Netting,
                    ..Default::default()
                },
                0
            ),
            Ok(())
        );
    }

    #[test]
    fn restart_cancelled_client_futures_and_stale_quotes() {
        use nautilus_common::{
            clients::DataClient,
            messages::data::{SubscribeQuotes, UnsubscribeQuotes},
        };
        struct Feed(Rc<Cell<usize>>);
        #[async_trait::async_trait(?Send)]
        impl DataClient for Feed {
            fn client_id(&self) -> ClientId {
                ClientId::new("TEST")
            }
            fn venue(&self) -> Option<nautilus_model::identifiers::Venue> {
                None
            }
            fn start(&mut self) -> anyhow::Result<()> {
                Ok(())
            }
            fn stop(&mut self) -> anyhow::Result<()> {
                Ok(())
            }
            fn reset(&mut self) -> anyhow::Result<()> {
                Ok(())
            }
            fn dispose(&mut self) -> anyhow::Result<()> {
                Ok(())
            }
            fn is_connected(&self) -> bool {
                true
            }
            fn is_disconnected(&self) -> bool {
                false
            }
            async fn connect(&mut self) -> anyhow::Result<()> {
                std::future::pending().await
            }
            async fn disconnect(&mut self) -> anyhow::Result<()> {
                std::future::pending().await
            }
            fn subscribe_quotes(&mut self, command: SubscribeQuotes) -> anyhow::Result<()> {
                anyhow::ensure!(
                    !command
                        .instrument_ids
                        .iter()
                        .any(|id| id.symbol.as_str() == "STALE"),
                    "stale symbol"
                );
                self.0.set(self.0.get() + 1);
                Ok(())
            }
        }
        for disconnect in [false, true] {
            let state = Rc::new(RefCell::new(StartupDataClient {
                client_id: ClientId::new("TEST"),
                venue: None,
                inner: Some(Box::new(Feed(Rc::default()))),
                pending: vec![],
                ready: false,
            }));
            let mut client = StartupClient(Rc::clone(&state));
            {
                let mut future = if disconnect {
                    client.disconnect()
                } else {
                    client.connect()
                };
                let waker = std::task::Waker::noop();
                let mut cx = std::task::Context::from_waker(waker);
                assert!(future.as_mut().poll(&mut cx).is_pending());
            }
            assert_eq!(client.client_id(), ClientId::new("TEST"));
            assert_eq!(client.venue(), None);
            assert!(client.is_connected());
            assert!(!client.is_disconnected());
            client.start().unwrap();
            client.stop().unwrap();
            client.reset().unwrap();
            client.dispose().unwrap();
            let id = instrument_id("SYN", "SIM1");
            client
                .subscribe_quotes(SubscribeQuotes::new(
                    id,
                    None,
                    Some(id.venue),
                    UUID4::new(),
                    1u64.into(),
                    None,
                    None,
                ))
                .unwrap();
            client
                .unsubscribe_quotes(&UnsubscribeQuotes::new(
                    id,
                    None,
                    Some(id.venue),
                    UUID4::new(),
                    1u64.into(),
                    None,
                    None,
                ))
                .unwrap();
            assert!(state.borrow().pending.is_empty());
        }
        let published = Rc::new(Cell::new(0));
        let state = Rc::new(RefCell::new(StartupDataClient {
            client_id: ClientId::new("TEST"),
            venue: None,
            inner: Some(Box::new(Feed(Rc::clone(&published)))),
            pending: vec![],
            ready: false,
        }));
        let gate = StartupQuotes::default();
        gate.0.borrow_mut().push(Rc::clone(&state));
        let mut client = StartupClient(state);
        for symbol in ["STALE", "SYN"] {
            let id = instrument_id(symbol, "SIM1");
            client
                .subscribe_quotes(SubscribeQuotes::new(
                    id,
                    None,
                    Some(id.venue),
                    UUID4::new(),
                    1u64.into(),
                    None,
                    None,
                ))
                .unwrap();
        }
        gate.open().unwrap();
        assert_eq!(
            published.get(),
            1,
            "configured command after stale command still subscribes"
        );
        for operation in ["stop", "reset", "disconnect"] {
            let state = Rc::clone(&client.0);
            state.borrow_mut().ready = false;
            let id = instrument_id("SYN", "SIM1");
            client
                .subscribe_quotes(SubscribeQuotes::new(
                    id,
                    None,
                    Some(id.venue),
                    UUID4::new(),
                    1u64.into(),
                    None,
                    None,
                ))
                .unwrap();
            match operation {
                "stop" => client.stop().unwrap(),
                "reset" => client.reset().unwrap(),
                _ => {
                    let mut future = client.disconnect();
                    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
                    assert!(future.as_mut().poll(&mut cx).is_pending());
                }
            }
            assert!(
                state.borrow().pending.is_empty(),
                "{operation} clears pending quotes"
            );
        }
        client.0.borrow_mut().inner = None;
        assert_eq!(client.client_id(), ClientId::new("TEST"));
        assert_eq!(client.venue(), None);
        assert!(!client.is_connected());
        assert!(client.is_disconnected());
        assert!(client.start().is_err());
        client.stop().unwrap();
        client.reset().unwrap();
        client.dispose().unwrap();
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(matches!(
            client.connect().as_mut().poll(&mut cx),
            std::task::Poll::Ready(Err(_))
        ));
        assert!(matches!(
            client.disconnect().as_mut().poll(&mut cx),
            std::task::Poll::Ready(Err(_))
        ));
        let id = instrument_id("SYN", "SIM1");
        assert!(
            client
                .subscribe_quotes(SubscribeQuotes::new(
                    id,
                    None,
                    Some(id.venue),
                    UUID4::new(),
                    1u64.into(),
                    None,
                    None
                ))
                .is_err()
        );
        assert!(
            client
                .unsubscribe_quotes(&UnsubscribeQuotes::new(
                    id,
                    None,
                    Some(id.venue),
                    UUID4::new(),
                    1u64.into(),
                    None,
                    None
                ))
                .is_err()
        );
    }

    #[test]
    fn restart_quote_gate_defers_emulator_subscriptions_until_open() {
        use nautilus_common::{
            clients::DataClient,
            messages::data::{SubscribeQuotes, UnsubscribeQuotes},
        };
        struct Feed(Rc<Cell<usize>>);
        #[async_trait::async_trait(?Send)]
        impl DataClient for Feed {
            fn client_id(&self) -> ClientId {
                ClientId::new("TEST")
            }
            fn venue(&self) -> Option<nautilus_model::identifiers::Venue> {
                None
            }
            fn start(&mut self) -> anyhow::Result<()> {
                Ok(())
            }
            fn stop(&mut self) -> anyhow::Result<()> {
                Ok(())
            }
            fn reset(&mut self) -> anyhow::Result<()> {
                Ok(())
            }
            fn dispose(&mut self) -> anyhow::Result<()> {
                Ok(())
            }
            fn is_connected(&self) -> bool {
                true
            }
            fn is_disconnected(&self) -> bool {
                false
            }
            fn subscribe_quotes(&mut self, _: SubscribeQuotes) -> anyhow::Result<()> {
                self.0.set(self.0.get() + 1);
                Ok(())
            }
        }
        let published = Rc::new(Cell::new(0));
        let state = Rc::new(RefCell::new(StartupDataClient {
            client_id: ClientId::new("TEST"),
            venue: None,
            inner: Some(Box::new(Feed(Rc::clone(&published)))),
            pending: vec![],
            ready: false,
        }));
        let gate = StartupQuotes::default();
        gate.0.borrow_mut().push(Rc::clone(&state));
        let mut client = StartupClient(state);
        let id = instrument_id("SYN", "SIM1");
        let subscribe = || {
            SubscribeQuotes::new(
                id,
                None,
                Some(id.venue),
                UUID4::new(),
                1u64.into(),
                None,
                None,
            )
        };
        client.subscribe_quotes(subscribe()).unwrap();
        assert_eq!(published.get(), 0);
        client
            .unsubscribe_quotes(&UnsubscribeQuotes::new(
                id,
                None,
                Some(id.venue),
                UUID4::new(),
                2u64.into(),
                None,
                None,
            ))
            .unwrap();
        client.subscribe_quotes(subscribe()).unwrap();
        assert_eq!(published.get(), 0);
        gate.open().unwrap();
        assert_eq!(published.get(), 1);
        client.subscribe_quotes(subscribe()).unwrap();
        assert_eq!(published.get(), 2);
        // A second open does not replay subscriptions already forwarded.
        gate.open().unwrap();
        assert_eq!(published.get(), 2);
    }

    #[test]
    fn restart_held_stop_keeps_algorithm_in_saved_events() {
        let sent = capture_trading_commands();
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        let clx = Clx::new(cache);
        let mut spec = intent_test_spec(&clx, "held");
        spec.order_type = OrderType::Stop;
        spec.custody = Custody::Local;
        spec.trigger_price = Some(Price::from("49.00"));
        submit_order(
            &spec,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &Watch::default(),
            &clx.out,
            true,
        );
        let id = ClientOrderId::from(spec.client_order_id.as_str());
        let saved = clx.cache.borrow().order_owned(&id).unwrap();
        let replay = OrderAny::from_events(saved.events().into_iter().cloned().collect()).unwrap();
        assert_eq!(
            replay.exec_algorithm_id(),
            Some(NETTING_ALGORITHM_ID.into())
        );
        assert_eq!(replay.exec_spawn_id(), Some(id));
        assert_eq!(sent.borrow().len(), 1);
    }

    #[test]
    fn restart_open_close_leg_blocks_entries_until_outcome_and_clx_adopts_it() {
        let _node_guard = REPORT_NODE.blocking_lock();
        for panic in [false, true] {
            let node = LiveNode::builder(TraderId::from("TICKBREW-001"), Environment::Sandbox)
                .unwrap()
                .build()
                .unwrap();
            let sent = capture_trading_commands();
            let (cache, target) = cache_with_position(STRATEGY_ID);
            let mut clx = Clx::new(cache);
            let virtuals = intent_test_virtuals(&clx);
            let mut original = vec![];
            start_intent(
                &intent_test_spec(&clx, "original"),
                Default::default(),
                &mut original,
                &virtuals,
                &clx.cache,
                TraderId::from("TICKBREW-001"),
                &clx.meta,
                &clx.out,
                &|| 10,
                &|| 10,
            );
            let id = original[0].legs[0].order.client_order_id();
            submitted(&clx.cache, id.as_str());
            *registry(&clx.commands) = Registry::default();
            clx.meta.borrow_mut().clear();
            let snapshots = rebuild_orders(
                &clx.cache.borrow(),
                &[dev_account()],
                &clx.commands,
                &clx.meta,
                &Watch::default(),
            )
            .unwrap();
            assert!(snapshots.iter().any(|m| matches!(m, EngineMessage::OrderSnapshot {closes_position:Some(p),..} if p == &target)));
            while clx.rx.try_recv().is_ok() {}
            let unresolved = Rc::new(Cell::new(false));
            let wake = Rc::new(tokio::sync::Notify::new());
            let fatal = Fatal {
                message: Rc::default(),
                handle: node.handle(),
            };
            let (jobs, _jobs_rx) = mpsc::unbounded_channel();
            subscribe_order_reports(
                Rc::clone(&clx.meta),
                Rc::clone(&clx.cache),
                clx.out.clone(),
                fatal.clone(),
                Injected::None,
                jobs,
                Some((Rc::clone(&unresolved), Rc::clone(&wake))),
            );
            let mut intents = restore_startup_intents(
                &clx.cache.borrow(),
                &[dev_account()],
                &clx.commands,
                &virtuals,
                &unresolved,
                &clx.out,
                11,
            );
            assert!(
                unresolved.get(),
                "an immediate outcome must wake the driver"
            );
            assert!(matches!(
                clx.rx.try_recv().unwrap(),
                EngineMessage::VirtualPosition { unknown: true, .. }
            ));
            while clx.rx.try_recv().is_ok() {}
            start_intent(
                &intent_test_spec(&clx, "blocked"),
                Default::default(),
                &mut intents,
                &virtuals,
                &clx.cache,
                TraderId::from("TICKBREW-001"),
                &clx.meta,
                &clx.out,
                &|| 11,
                &|| 11,
            );
            assert!(
                matches!(clx.rx.try_recv().unwrap(), EngineMessage::Error {code:ErrorCode::InvalidState, message,..} if message.starts_with("unknown outcome"))
            );
            assert_eq!(sent.borrow().len(), 1);
            if panic {
                let mut run = clx.start("panic", LONG);
                assert!(!clx_step(&mut run, &clx.env(LONG)));
                assert_eq!(sent.borrow().len(), 1, "restored close is adopted");
            }
            fill_intent_test_close(&clx, id, &target);
            let fill_event = clx
                .cache
                .borrow()
                .order(&id)
                .unwrap()
                .events()
                .last()
                .unwrap()
                .to_owned()
                .clone();
            msgbus::publish_order_event(format!("events.order.{STRATEGY_ID}").into(), &fill_event);
            let mut notified = std::pin::pin!(wake.notified());
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(
                std::future::Future::poll(notified.as_mut(), &mut cx).is_ready(),
                "the first restored outcome wakes the driver immediately"
            );
            assert!(!fatal.raised());
            feed_closed_intent_member(&clx, &virtuals);
            step_intent(
                &mut intents[0],
                &virtuals,
                &clx.cache,
                TraderId::from("TICKBREW-001"),
                &clx.meta,
                &clx.out,
                LONG,
                &|| 12,
                &|| 12,
            );
            start_intent(
                &intent_test_spec(&clx, "allowed"),
                Default::default(),
                &mut intents,
                &virtuals,
                &clx.cache,
                TraderId::from("TICKBREW-001"),
                &clx.meta,
                &clx.out,
                &|| 13,
                &|| 13,
            );
            assert_eq!(sent.borrow().len(), 2);
        }
    }

    #[test]
    fn restart_cycle_closure_resolves_unknown_with_leg_still_open() {
        let _sent = capture_trading_commands();
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let clx = Clx::new(cache);
        let virtuals = intent_test_virtuals(&clx);
        let mut original = vec![];
        start_intent(
            &intent_test_spec(&clx, "original"),
            Default::default(),
            &mut original,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            &|| 10,
            &|| 10,
        );
        let id = original[0].legs[0].order.client_order_id();
        submitted(&clx.cache, id.as_str());
        *registry(&clx.commands) = Registry::default();
        clx.meta.borrow_mut().clear();
        rebuild_orders(
            &clx.cache.borrow(),
            &[dev_account()],
            &clx.commands,
            &clx.meta,
            &Watch::default(),
        )
        .unwrap();
        let unresolved = Cell::new(false);
        let mut intents = restore_startup_intents(
            &clx.cache.borrow(),
            &[dev_account()],
            &clx.commands,
            &virtuals,
            &unresolved,
            &clx.out,
            11,
        );
        assert!(unresolved.get());
        let mut member = virtual_members(&clx.cache.borrow(), &dev_account(), &clx.commands)
            .remove(0)
            .0;
        if let EngineMessage::PositionEvent {
            side,
            quantity,
            ts_closed,
            ..
        } = &mut member
        {
            *side = WireSide::Flat;
            *quantity = "0".into();
            *ts_closed = Some(12);
        }
        let closed = virtuals
            .borrow_mut()
            .position(member, true, 12, &mut |_, _| None);
        assert!(closed.iter().any(|m| matches!(
            m,
            EngineMessage::VirtualPosition {
                unknown: false,
                state: tickbrew_proto::VirtualState::Closed,
                ..
            }
        )));
        refresh_intents(
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            LONG,
            &|| 12,
            &|| 12,
            &clx.commands,
            &unresolved,
            &mut FreezeWatch::new(|| 0),
        );
        assert!(
            !unresolved.get(),
            "closing the cycle resolves the unknown while its leg stays open"
        );
        assert!(!clx.cache.borrow().order(&id).unwrap().is_closed());
    }

    #[test]
    fn restart_keeps_all_intent_legs_and_the_command_identity() {
        for identity in ["submit", "close", "keep_long", "keep_short"] {
            let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
            for (id, closes) in [("entry", None), ("close", Some("P-1"))] {
                let mut params = test_order_params(id);
                params.order_type = OrderType::Market;
                params.price = None;
                params.closes_position = closes;
                let mut order = new_order(&params).unwrap_or_else(|_| panic!("build"));
                let mut init = order.init_event().clone();
                init.tags.as_mut().unwrap().push(ustr::Ustr::from(
                    format!("tickbrew.intent={identity}").as_str(),
                ));
                order = OrderAny::Market(MarketOrder::try_from(init).unwrap());
                cache
                    .borrow_mut()
                    .add_order(order, None, None, false)
                    .unwrap();
                accepted(&cache, id);
            }
            let commands = Commands::default();
            let snapshots = rebuild_orders(
                &cache.borrow(),
                &account_defs(&EngineConfig::dev()),
                &commands,
                &Meta::default(),
                &Watch::default(),
            )
            .unwrap();
            assert_eq!(snapshots.len(), 2);
            let r = registry(&commands);
            assert_eq!(r.orders.len(), 2);
            assert_eq!(r.commands["cmd"].client_order_id, "");
            assert_eq!(r.netting_commands["cmd"], "SIM-001");
            assert_eq!(r.orders["close"].closes_position.as_deref(), Some("P-1"));
            assert_eq!(
                r.commands["cmd"].kind,
                if identity == "submit" {
                    CommandKind::Submit
                } else {
                    CommandKind::ClosePosition
                }
            );
            if identity != "submit" {
                assert_eq!(
                    r.close_keys["cmd"],
                    (
                        "SIM-001".into(),
                        "virtual-SYN".into(),
                        match identity {
                            "keep_long" => Some(WireSide::Long),
                            "keep_short" => Some(WireSide::Short),
                            _ => None,
                        }
                    )
                );
            }
            assert!(snapshots.iter().any(|s| matches!(s, EngineMessage::OrderSnapshot {client_order_id, closes_position: Some(p), ..} if client_order_id == "close" && p == "P-1")));
        }
    }

    #[test]
    fn rebuilding_restored_orders_skips_untagged_and_closed_and_handles_history() {
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        for id in [
            "tagged",
            "untagged",
            "closed",
            "missing-account",
            "unknown-account",
            "initialized",
        ] {
            let mut order = new_order(&test_order_params(id)).unwrap_or_else(|_| panic!("build"));
            if id == "untagged"
                && let OrderAny::Limit(ref mut o) = order
            {
                o.tags = None;
            }
            if let OrderAny::Limit(ref mut o) = order {
                if id == "missing-account" {
                    o.tags
                        .as_mut()
                        .unwrap()
                        .retain(|t| !t.as_str().starts_with("tickbrew.account="));
                } else if id == "unknown-account" {
                    o.tags
                        .as_mut()
                        .unwrap()
                        .retain(|t| !t.as_str().starts_with("tickbrew.account="));
                    o.tags
                        .as_mut()
                        .unwrap()
                        .push(ustr::Ustr::from("tickbrew.account=UNKNOWN"));
                }
            }
            cache
                .borrow_mut()
                .add_order(order, None, None, false)
                .unwrap();
            if id != "initialized" {
                accepted(&cache, id);
            }
            if id == "closed" {
                cache
                    .borrow_mut()
                    .update_order(&OrderEventAny::Canceled(
                        nautilus_model::events::OrderCanceled::new(
                            TraderId::from("TICKBREW-001"),
                            StrategyId::from(STRATEGY_ID),
                            instrument_id("SYN", "SIM1"),
                            ClientOrderId::from(id),
                            UUID4::new(),
                            UnixNanos::from(4u64),
                            UnixNanos::from(4u64),
                            false,
                            None,
                            None,
                            None,
                        ),
                    ))
                    .unwrap();
            }
        }
        let commands = Commands::default();
        let meta = Meta::default();
        let watch = Watch::default();
        let messages = rebuild_orders(
            &cache.borrow(),
            &account_defs(&EngineConfig::dev()),
            &commands,
            &meta,
            &watch,
        )
        .unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(meta.borrow().len(), 1);
        assert_eq!(
            meta.borrow()[&ClientOrderId::from("tagged")].handled.get(),
            cache
                .borrow()
                .order(&ClientOrderId::from("tagged"))
                .unwrap()
                .events()
                .len()
        );
        let r = registry(&commands);
        assert_eq!(r.orders.len(), 1);
        assert_eq!(r.locate("CMD", "SIM-001").as_deref(), Some("tagged"));
    }

    #[tokio::test]
    async fn restored_conversion_registers_market_before_server_commands_without_attach() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let commands = Commands::default();
        let (node_tx, mut node_rx) = mpsc::unbounded_channel();
        let (exit, _) = mpsc::unbounded_channel();
        let shared = crate::server::Shared::new(
            EngineConfig::dev(),
            node_tx,
            Arc::clone(&commands),
            None,
            None,
            exit,
        )
        .unwrap();
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        let id = format!("O-{}-000041", utc_date());
        let mut params = test_order_params(&id);
        params.command_id = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b01";
        let order = new_order(&params).unwrap_or_else(|_| panic!("build"));
        cache
            .borrow_mut()
            .add_order(order, None, None, false)
            .unwrap();
        accepted(&cache, &id);
        registry(&commands).seed_sequence(highest_sequence(std::iter::once(id.as_str())));
        let meta = Meta::default();
        let accounts = account_defs(&EngineConfig::dev());
        rebuild_orders(
            &cache.borrow(),
            &accounts,
            &commands,
            &meta,
            &Watch::default(),
        )
        .unwrap();
        let (out, mut reports) = mpsc::unbounded_channel();
        let out = Output::Test(out);
        let env = Env {
            cache: &cache,
            trader_id: params.trader_id,
            meta: &meta,
            accounts: &accounts,
            out: &out,
            panic_accounts: &[],
        };
        convert(
            Job::Start {
                order: ClientOrderId::from(id.as_str()),
                cause: params.command_id.into(),
                submit: true,
            },
            &env,
        )
        .unwrap();
        assert!(matches!(
            reports.try_recv().unwrap(),
            EngineMessage::Conversion {
                stage: ConversionStage::Started,
                ..
            }
        ));
        assert!(reports.try_recv().is_err());
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("registry.sock");
        let listener = crate::server::bind(&path).unwrap();
        let task = tokio::spawn(crate::server::accept_loop(listener, Arc::clone(&shared)));
        let stream = tokio::net::UnixStream::connect(&path).await.unwrap();
        let (read, mut write) = stream.into_split();
        let mut read = BufReader::new(read);
        let mut line = String::new();
        read.read_line(&mut line).await.unwrap();
        assert!(matches!(
            tickbrew_proto::decode_engine(&line).unwrap(),
            EngineMessage::Hello { .. }
        ));
        let Some(NodeCommand::ReplayBarrier { reply }) =
            tokio::time::timeout(Duration::from_secs(5), node_rx.recv())
                .await
                .unwrap()
        else {
            panic!("expected replay barrier");
        };
        shared.forward_report(NodeReport {
            message: EngineMessage::ReplayDone,
            snapshot: None,
            acknowledgement: Some(reply),
        });
        for account in ["SIM-001", "SIM-002"] {
            line.clear();
            tokio::time::timeout(Duration::from_secs(5), read.read_line(&mut line))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                tickbrew_proto::decode_engine(&line).unwrap(),
                EngineMessage::AccountSettings {
                    account: account.into(),
                    command_id: None,
                    persisted: false,
                    settings: tickbrew_proto::AccountSettings::default(),
                }
            );
        }
        line.clear();
        tokio::time::timeout(Duration::from_secs(5), read.read_line(&mut line))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            tickbrew_proto::decode_engine(&line).unwrap(),
            EngineMessage::ReplayDone
        );
        let cancel = tickbrew_proto::GatewayMessage::CancelOrder {
            command_id: "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b03".into(),
            account: "SIM-001".into(),
            order_command_id: format!("{}.m", params.command_id),
        };
        let submit = tickbrew_proto::GatewayMessage::SubmitOrder {
            expires_at: None,
            command_id: "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b02".into(),
            account: "SIM-001".into(),
            symbol: "SYN".into(),
            side: "buy".into(),
            order_type: "market".into(),
            quantity: "1".into(),
            price: None,
            trigger_price: None,
            stop_in_market: StopInMarket::Reject,
            custody: Custody::Venue,
        };
        for (msg, sequence) in [(cancel, "000042"), (submit, "000043")] {
            write
                .write_all(
                    format!("{}\n", tickbrew_proto::encode_gateway(&msg).unwrap()).as_bytes(),
                )
                .await
                .unwrap();
            let command = tokio::time::timeout(Duration::from_secs(5), node_rx.recv())
                .await
                .unwrap()
                .unwrap();
            match command {
                NodeCommand::Cancel(spec) => {
                    assert_eq!(sequence, "000042");
                    assert_eq!(spec.client_order_id.split('-').nth(2), Some(sequence));
                    assert!(Arc::ptr_eq(&spec.commands, &commands));
                }
                NodeCommand::Submit(spec) => {
                    assert_eq!(sequence, "000043");
                    assert_eq!(spec.client_order_id.split('-').nth(2), Some(sequence));
                    assert!(Arc::ptr_eq(&spec.commands, &commands));
                }
                other => panic!("unexpected command: {other:?}"),
            }
        }
        assert!(node_rx.try_recv().is_err(), "no attach or duplicate submit");
        line.clear();
        assert!(
            tokio::time::timeout(Duration::from_millis(100), read.read_line(&mut line))
                .await
                .is_err(),
            "acknowledgements wait for the node"
        );
        drop(write);
        task.abort();
        let _ = task.await;
    }

    // S11(e, f): restored tags retain the original identity while server commands supply each cause.
    #[tokio::test]
    async fn restored_modify_and_cancel_events_keep_their_cause_command_ids() {
        let _node_guard = REPORT_NODE.lock().await;
        use tickbrew_proto::GatewayMessage;
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        let original = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b01";
        let modify_id = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b02";
        let cancel_id = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b03";
        let id = "O-restored";
        let commands = Commands::default();
        let (node_tx, mut node_rx) = mpsc::unbounded_channel();
        let (exit, _) = mpsc::unbounded_channel();
        let shared = crate::server::Shared::new(
            EngineConfig::dev(),
            node_tx,
            Arc::clone(&commands),
            None,
            None,
            exit,
        )
        .unwrap();
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        let mut params = test_order_params(id);
        params.command_id = original;
        let order = new_order(&params).unwrap_or_else(|_| panic!("build"));
        let order = OrderAny::from_events(order.events().into_iter().cloned().collect()).unwrap();
        cache
            .borrow_mut()
            .add_order(order, None, None, false)
            .unwrap();
        accepted(&cache, id);
        let meta = Meta::default();
        let snapshots = rebuild_orders(
            &cache.borrow(),
            &account_defs(&EngineConfig::dev()),
            &commands,
            &meta,
            &Watch::default(),
        )
        .unwrap();
        assert!(matches!(&snapshots[..], [EngineMessage::OrderSnapshot {
            command_id, client_order_id, status: WireStatus::Accepted, ..
        }] if command_id == original && client_order_id == id));

        let node = nautilus_live::node::LiveNode::builder(
            TraderId::from("TICKBREW-001"),
            Environment::Sandbox,
        )
        .unwrap()
        .build()
        .unwrap();
        let fatal = Fatal {
            message: Rc::default(),
            handle: node.handle(),
        };
        let (tx, mut reports) = mpsc::unbounded_channel();
        let out = Output::Test(tx);
        let (jobs, mut jobs_rx) = mpsc::unbounded_channel();
        subscribe_order_reports(
            Rc::clone(&meta),
            Rc::clone(&cache),
            out.clone(),
            fatal.clone(),
            Injected::None,
            jobs,
            None,
        );
        // Stand in for the venue at NautilusTrader's dispatch boundary, returning its authoritative events.
        for endpoint in [
            MessagingSwitchboard::risk_engine_execute(),
            MessagingSwitchboard::exec_engine_execute(),
        ] {
            let cache = Rc::clone(&cache);
            msgbus::register_trading_command_endpoint(
                endpoint,
                nautilus_common::msgbus::TypedIntoHandler::from(move |cmd: TradingCommand| {
                    let event = match cmd {
                        TradingCommand::ModifyOrder(c) => {
                            OrderEventAny::Updated(nautilus_model::events::OrderUpdated::new(
                                c.trader_id,
                                c.strategy_id,
                                c.instrument_id,
                                c.client_order_id,
                                c.quantity.unwrap(),
                                UUID4::new(),
                                UnixNanos::from(11u64),
                                UnixNanos::from(13u64),
                                false,
                                None,
                                None,
                                c.price,
                                None,
                                None,
                                false,
                            ))
                        }
                        TradingCommand::CancelOrder(c) => {
                            OrderEventAny::Canceled(nautilus_model::events::OrderCanceled::new(
                                c.trader_id,
                                c.strategy_id,
                                c.instrument_id,
                                c.client_order_id,
                                UUID4::new(),
                                UnixNanos::from(17u64),
                                UnixNanos::from(19u64),
                                false,
                                None,
                                None,
                                None,
                            ))
                        }
                        other => panic!("unexpected venue command: {other:?}"),
                    };
                    cache.borrow_mut().update_order(&event).unwrap();
                    msgbus::publish_order_event("events.order.test".into(), &event);
                }),
            );
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("restored.sock");
        let listener = crate::server::bind(&path).unwrap();
        let task = tokio::spawn(crate::server::accept_loop(listener, Arc::clone(&shared)));
        let stream = tokio::net::UnixStream::connect(&path).await.unwrap();
        let (read, mut write) = stream.into_split();
        let mut read = BufReader::new(read);
        let mut line = String::new();
        tokio::time::timeout(Duration::from_secs(5), read.read_line(&mut line))
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            tickbrew_proto::decode_engine(&line).unwrap(),
            EngineMessage::Hello { .. }
        ));
        let Some(NodeCommand::ReplayBarrier { reply }) =
            tokio::time::timeout(Duration::from_secs(5), node_rx.recv())
                .await
                .unwrap()
        else {
            panic!("expected replay barrier");
        };
        shared.forward_report(NodeReport {
            message: EngineMessage::ReplayDone,
            snapshot: None,
            acknowledgement: Some(reply),
        });
        for account in ["SIM-001", "SIM-002"] {
            line.clear();
            tokio::time::timeout(Duration::from_secs(5), read.read_line(&mut line))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                tickbrew_proto::decode_engine(&line).unwrap(),
                EngineMessage::AccountSettings {
                    account: account.into(),
                    command_id: None,
                    persisted: false,
                    settings: tickbrew_proto::AccountSettings::default(),
                }
            );
        }
        line.clear();
        tokio::time::timeout(Duration::from_secs(5), read.read_line(&mut line))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            tickbrew_proto::decode_engine(&line).unwrap(),
            EngineMessage::ReplayDone
        );
        for (message, cause, kind, status, times) in [
            (
                GatewayMessage::ModifyOrder {
                    expires_at: None,
                    command_id: modify_id.into(),
                    account: "SIM-001".into(),
                    order_command_id: original.into(),
                    quantity: Some("2".into()),
                    price: Some("51.00".into()),
                    trigger_price: None,
                    stop_in_market: StopInMarket::Reject,
                },
                modify_id,
                OrderEventKind::Updated,
                WireStatus::Accepted,
                (11, 13),
            ),
            (
                GatewayMessage::CancelOrder {
                    command_id: cancel_id.into(),
                    account: "SIM-001".into(),
                    order_command_id: original.to_ascii_uppercase(),
                },
                cancel_id,
                OrderEventKind::Canceled,
                WireStatus::Canceled,
                (17, 19),
            ),
        ] {
            write
                .write_all(
                    format!("{}\n", tickbrew_proto::encode_gateway(&message).unwrap()).as_bytes(),
                )
                .await
                .unwrap();
            line.clear();
            let command = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::select! {
                    command = node_rx.recv() => command.unwrap(),
                    _ = read.read_line(&mut line) => panic!("server refused restored command: {line}"),
                }
            }).await.unwrap();
            match command {
                NodeCommand::Modify(spec) => modify(&spec, &cache, params.trader_id, &meta, &out),
                NodeCommand::Cancel(spec) => cancel(&spec, &cache, params.trader_id, &out),
                other => panic!("unexpected node command: {other:?}"),
            }
            assert!(
                matches!(reports.try_recv().unwrap(), EngineMessage::CommandReceived {
                command_id, client_order_id, duplicate: false,
            } if command_id == cause && client_order_id == id)
            );
            let event = reports.try_recv().unwrap();
            assert!(
                matches!(&event, EngineMessage::OrderEvent {
                event, status: actual_status, command_id, client_order_id, cause_command_id,
                account, symbol, ts_event, ts_init, ..
            } if *event == kind && *actual_status == status && command_id == original
                && client_order_id == id && cause_command_id.as_deref() == Some(cause)
                && account == "SIM-001" && symbol == "SYN" && (*ts_event, *ts_init) == times),
                "{event:?}"
            );
            if kind == OrderEventKind::Updated {
                assert!(
                    matches!(event, EngineMessage::OrderEvent { quantity, price, .. }
                    if quantity.as_deref() == Some("2") && price.as_deref() == Some("51.00"))
                );
            }
            assert!(
                reports.try_recv().is_err(),
                "no extra reports or replayed history"
            );
            assert!(node_rx.try_recv().is_err(), "no duplicate dispatch");
            assert!(jobs_rx.try_recv().is_err(), "no conversion queued");
            assert!(!fatal.raised());
        }
        drop(write);
        task.abort();
        let _ = task.await;
    }

    #[test]
    fn restored_history_is_suppressed_when_published_again() {
        let _node_guard = REPORT_NODE.blocking_lock();
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        let order = new_order(&test_order_params("history")).unwrap_or_else(|_| panic!("build"));
        cache
            .borrow_mut()
            .add_order(order, None, None, false)
            .unwrap();
        accepted(&cache, "history");
        let meta = Meta::default();
        rebuild_orders(
            &cache.borrow(),
            &account_defs(&EngineConfig::dev()),
            &Commands::default(),
            &meta,
            &Watch::default(),
        )
        .unwrap();
        let node = nautilus_live::node::LiveNode::builder(
            TraderId::from("TICKBREW-001"),
            Environment::Sandbox,
        )
        .unwrap()
        .build()
        .unwrap();
        let fatal = Fatal {
            message: Rc::default(),
            handle: node.handle(),
        };
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (jobs, mut jobs_rx) = mpsc::unbounded_channel();
        subscribe_order_reports(
            meta,
            Rc::clone(&cache),
            Output::Test(tx),
            fatal.clone(),
            Injected::None,
            jobs,
            None,
        );
        let history: Vec<_> = cache
            .borrow()
            .order(&ClientOrderId::from("history"))
            .unwrap()
            .events()
            .into_iter()
            .cloned()
            .collect();
        for event in history {
            msgbus::publish_order_event("events.order.test".into(), &event);
        }
        assert!(
            rx.try_recv().is_err(),
            "historical events must produce no reports"
        );
        assert!(
            jobs_rx.try_recv().is_err(),
            "historical events must queue no conversions"
        );
        let update = OrderEventAny::Updated(nautilus_model::events::OrderUpdated::new(
            TraderId::from("TICKBREW-001"),
            StrategyId::from(STRATEGY_ID),
            instrument_id("SYN", "SIM1"),
            ClientOrderId::from("history"),
            Quantity::from("2"),
            UUID4::new(),
            UnixNanos::from(11u64),
            UnixNanos::from(13u64),
            false,
            None,
            None,
            Some(Price::from("51.00")),
            None,
            None,
            false,
        ));
        cache.borrow_mut().update_order(&update).unwrap();
        msgbus::publish_order_event("events.order.test".into(), &update);
        assert!(matches!(rx.try_recv().unwrap(), EngineMessage::OrderEvent {
            event: OrderEventKind::Updated, quantity, price, ts_event: 11, ts_init: 13, ..
        } if quantity.as_deref() == Some("2") && price.as_deref() == Some("51.00")));
        assert!(rx.try_recv().is_err());
        assert!(jobs_rx.try_recv().is_err());
        assert!(!fatal.raised());
    }

    #[test]
    fn restored_partial_fill_and_together_market_snapshots_preserve_values() {
        for market in [false, true] {
            let mut p = test_order_params("partial");
            p.quantity = Quantity::from("3");
            p.command_id = if market { "cmd.m" } else { "cmd" };
            p.reduce_only = market;
            if market {
                p.order_type = OrderType::Market;
                p.price = None;
            }
            let order = new_order(&p).unwrap_or_else(|_| panic!("build"));
            let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
            cache
                .borrow_mut()
                .add_order(order, None, None, false)
                .unwrap();
            accepted(&cache, "partial");
            let fill = nautilus_model::events::OrderFilled::new(
                p.trader_id,
                p.strategy_id,
                p.instrument_id,
                p.client_order_id,
                nautilus_model::identifiers::VenueOrderId::from("V-partial"),
                AccountId::from("SIM1-001"),
                nautilus_model::identifiers::TradeId::from("T-1"),
                p.side,
                if market {
                    nautilus_model::enums::OrderType::Market
                } else {
                    nautilus_model::enums::OrderType::Limit
                },
                Quantity::from("1"),
                Price::from("50.2500"),
                currency("USD").unwrap(),
                nautilus_model::enums::LiquiditySide::Taker,
                UUID4::new(),
                UnixNanos::from(7u64),
                UnixNanos::from(9u64),
                false,
                None,
                None,
                None,
            );
            cache
                .borrow_mut()
                .update_order(&OrderEventAny::Filled(fill))
                .unwrap();
            let snapshots = rebuild_orders(
                &cache.borrow(),
                &account_defs(&EngineConfig::dev()),
                &Commands::default(),
                &Meta::default(),
                &Watch::default(),
            )
            .unwrap();
            assert_eq!(snapshots.len(), 1);
            let json = serde_json::to_value(&snapshots[0]).unwrap();
            assert_eq!(json["status"], "partially_filled");
            assert_eq!(json["filled_qty"], "1");
            assert_eq!(json["avg_px"], "50.25");
            assert_eq!(json["venue_order_id"], "V-partial");
            assert_eq!(json["ts_event"], 7);
            assert_eq!(json["ts_init"], 9);
            assert_eq!(json["reduce_only"], market);
            assert!(json["closes_position"].is_null());
            assert!(json["stop_in_market"].is_null());
            if market {
                assert_eq!(json["order_type"], "market");
                assert_eq!(json["command_id"], "cmd.m");
            }
        }
    }

    #[test]
    fn restored_snapshots_preserve_unfilled_stop_fields_and_event_times() {
        for local in [false, true] {
            let mut p = test_order_params("stop");
            p.order_type = OrderType::Stop;
            p.quantity = Quantity::from("1.00");
            p.price = None;
            p.trigger_price = Some(Price::from("110.00"));
            p.emulation_trigger = local.then_some(TriggerType::BidAsk);
            let mut order = new_order(&p).unwrap_or_else(|_| panic!("build"));
            let event = nautilus_model::events::OrderEmulated::new(
                p.trader_id,
                p.strategy_id,
                p.instrument_id,
                p.client_order_id,
                UUID4::new(),
                UnixNanos::from(7u64),
                UnixNanos::from(9u64),
            );
            if local {
                order.apply(OrderEventAny::Emulated(event)).unwrap();
                assert!(order.account_id().is_none());
            } else {
                order
                    .apply(OrderEventAny::Submitted(
                        nautilus_model::events::OrderSubmitted::new(
                            p.trader_id,
                            p.strategy_id,
                            p.instrument_id,
                            p.client_order_id,
                            AccountId::from("SIM1-001"),
                            UUID4::new(),
                            UnixNanos::from(7u64),
                            UnixNanos::from(9u64),
                        ),
                    ))
                    .unwrap();
            }
            let cache = nautilus_common::cache::Cache::default();
            let mut cache = cache;
            cache.add_order(order, None, None, false).unwrap();
            let messages = rebuild_orders(
                &cache,
                &account_defs(&EngineConfig::dev()),
                &Commands::default(),
                &Meta::default(),
                &Watch::default(),
            )
            .unwrap();
            assert_eq!(messages.len(), 1);
            let json = serde_json::to_value(&messages[0]).unwrap();
            assert_eq!(json["order_type"], "stop");
            assert_eq!(json["filled_qty"], "0");
            assert!(json["avg_px"].is_null());
            assert!(json["price"].is_null());
            assert_eq!(json["trigger_price"], "110.00");
            assert_eq!(
                json["stop_in_market"],
                if local {
                    serde_json::Value::Null
                } else {
                    serde_json::json!("reject")
                }
            );
            assert_eq!(json["ts_event"], 7);
            assert_eq!(json["ts_init"], 9);
        }
    }

    #[test]
    fn released_local_stop_limit_snapshots_the_last_modify_before_release() {
        let mut p = test_order_params("released");
        p.order_type = OrderType::StopLimit;
        p.trigger_price = Some(Price::from("110.00"));
        p.price = Some(Price::from("111.00"));
        p.emulation_trigger = Some(TriggerType::BidAsk);
        let mut held = new_order(&p).unwrap_or_else(|_| panic!("build"));
        held.apply(OrderEventAny::Emulated(
            nautilus_model::events::OrderEmulated::new(
                p.trader_id,
                p.strategy_id,
                p.instrument_id,
                p.client_order_id,
                UUID4::new(),
                UnixNanos::from(2u64),
                UnixNanos::from(3u64),
            ),
        ))
        .unwrap();
        held.apply(OrderEventAny::Updated(
            nautilus_model::events::OrderUpdated::new(
                p.trader_id,
                p.strategy_id,
                p.instrument_id,
                p.client_order_id,
                Quantity::from("2"),
                UUID4::new(),
                UnixNanos::from(4u64),
                UnixNanos::from(5u64),
                false,
                None,
                None,
                Some(Price::from("112.00")),
                Some(Price::from("111.00")),
                None,
                false,
            ),
        ))
        .unwrap();
        held.apply(OrderEventAny::Released(
            nautilus_model::events::OrderReleased::new(
                p.trader_id,
                p.strategy_id,
                p.instrument_id,
                p.client_order_id,
                Price::from("113.00"),
                UUID4::new(),
                UnixNanos::from(6u64),
                UnixNanos::from(7u64),
            ),
        ))
        .unwrap();
        // Match the emulator's replacement: a new limit with the original history prepended.
        p.order_type = OrderType::Limit;
        p.trigger_price = None;
        p.price = Some(Price::from("113.00"));
        p.emulation_trigger = None;
        let mut released = new_order(&p).unwrap_or_else(|_| panic!("build"));
        if let OrderAny::Limit(ref mut o) = released {
            o.prepend_events(held.events().into_iter().cloned());
        }
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        cache
            .borrow_mut()
            .add_order(released, None, None, false)
            .unwrap();
        accepted(&cache, "released");
        let watch = Watch::default();
        let snapshots = rebuild_orders(
            &cache.borrow(),
            &account_defs(&EngineConfig::dev()),
            &Commands::default(),
            &Meta::default(),
            &watch,
        )
        .unwrap();
        assert!(
            watch.borrow().is_empty(),
            "released local limits must not await a venue trigger"
        );
        let json = serde_json::to_value(&snapshots[0]).unwrap();
        assert_eq!(json["order_type"], "stop_limit");
        assert_eq!(json["quantity"], "2");
        assert_eq!(json["price"], "112.00");
        assert_eq!(json["trigger_price"], "111.00");
        assert_eq!(json["custody"], "venue");
        assert!(json["stop_in_market"].is_null());
    }

    #[test]
    fn rebuilt_close_keeps_the_position_reservation_and_snapshot_contract() {
        let mut p = test_order_params("close-restored");
        p.order_type = OrderType::Market;
        p.closes_position = Some("P-1");
        p.reduce_only = true;
        let order = new_order(&p).unwrap_or_else(|_| panic!("build"));
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        cache
            .borrow_mut()
            .add_order(order, None, None, false)
            .unwrap();
        accepted(&cache, "close-restored");
        let commands = Commands::default();
        let snapshots = rebuild_orders(
            &cache.borrow(),
            &account_defs(&EngineConfig::dev()),
            &commands,
            &Meta::default(),
            &Watch::default(),
        )
        .unwrap();
        assert_eq!(
            close_in_flight(&commands, "SIM-001", "P-1"),
            Some((ClientOrderId::from("close-restored"), "cmd".into()))
        );
        let json = serde_json::to_value(&snapshots[0]).unwrap();
        assert_eq!(json["reduce_only"], true);
        assert_eq!(json["closes_position"], "P-1");
        assert!(json["stop_in_market"].is_null());
        assert!(json["price"].is_null());
        assert!(json["trigger_price"].is_null());
    }

    fn tick(bid_size: &str, ask_size: &str) -> QuoteTick {
        QuoteTick::new(
            instrument_id("EURUSD", "CTRADER"),
            Price::from("1.08000"),
            Price::from("1.08010"),
            Quantity::from(bid_size),
            Quantity::from(ask_size),
            UnixNanos::from(1_765_000_000_000_000_000u64),
            UnixNanos::from(1_765_000_000_000_000_900u64),
        )
    }

    /// S3/S4: a cTrader tick (sizes zero) goes on the wire with `ts_init` and without sizes.
    #[test]
    fn a_tick_without_sizes_goes_on_the_wire_with_ts_init_and_no_sizes() {
        let msg = quote_message(Some("CT-1".into()), &tick("0", "0"));
        assert_eq!(
            tickbrew_proto::encode_engine(&msg).unwrap(),
            r#"{"v":1,"type":"quote","symbol":"EURUSD","account":"CT-1","bid":"1.08000","ask":"1.08010","ts_event":1765000000000000000,"ts_init":1765000000000000900}"#
        );
        // A tick that does carry sizes keeps them.
        let msg = quote_message(Some("CT-1".into()), &tick("1000", "2000"));
        assert_eq!(
            tickbrew_proto::encode_engine(&msg).unwrap(),
            r#"{"v":1,"type":"quote","symbol":"EURUSD","account":"CT-1","bid":"1.08000","ask":"1.08010","bid_size":"1000","ask_size":"2000","ts_event":1765000000000000000,"ts_init":1765000000000000900}"#
        );
    }

    #[test]
    fn t11e_registries_have_distinct_ids_and_a_stable_start_tag() {
        let mut first = Registry::default();
        let mut second = Registry::default();
        let first_id = first.next_client_order_id();
        let second_id = second.next_client_order_id();
        assert_ne!(first_id, second_id);
        let parts: Vec<_> = first_id.split('-').collect();
        assert_eq!(parts.len(), 4);
        assert_eq!(&parts[..3], &["O", utc_date().as_str(), "000001"]);
        let tag = parts[3];
        assert_eq!(tag.len(), 6);
        assert!(
            tag.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        );
        for sequence in 2..=4 {
            assert_eq!(
                first.next_client_order_id(),
                format!("O-{}-{sequence:06}-{tag}", utc_date())
            );
        }
        assert_eq!(second_id.split('-').nth(2), Some("000001"));
    }

    #[test]
    fn t11e_restored_ids_move_the_sequence_past_todays_highest() {
        let today = utc_date();
        let ids = [
            format!("O-{today}-000007"),
            format!("O-{today}-000012-abcdef"),
            format!("O-{today}-000009-012345"),
            "O-19990101-000099-abcdef".to_owned(),
            "O-19990101-000099".to_owned(),
            "not-an-id".to_owned(),
            format!("O-{today}-000099-"),
            format!("O-{today}-000099-ABCDE0"),
            format!("O-{today}-000099-abcde"),
            format!("O-{today}-000099-abcdef0"),
            format!("O-{today}-000099-abcdeg"),
            format!("O-{today}-000099-abcdef-extra"),
            format!("O-{today}-+000099"),
            format!("O-{today}-bad-abcdef"),
            format!("O-{today}-18446744073709551616-abcdef"),
        ];
        let highest = highest_sequence(ids.iter().map(String::as_str));
        assert_eq!(highest, 12);
        assert_eq!(highest_sequence(std::iter::empty()), 0);
        assert_eq!(highest_sequence(std::iter::once(ids[0].as_str())), 7);
        let mut registry = Registry::default();
        registry.seed_sequence(highest);
        registry.seed_sequence(3);
        let id = registry.next_client_order_id();
        let parts: Vec<_> = id.split('-').collect();
        assert_eq!(parts.len(), 4);
        assert_eq!(&parts[..3], &["O", today.as_str(), "000013"]);
    }

    // Cache-level regression: the foreign order arrives after startup, without reseeding this engine.
    #[test]
    fn t11e_live_foreign_sequence_one_allows_our_first_order_in_nautilus_cache() {
        let mut foreign = Registry::default();
        let mut ours = Registry::default();
        let foreign_id = foreign.next_client_order_id();
        let our_id = ours.next_client_order_id();
        let mut cache = nautilus_common::cache::Cache::default();
        let mut params = test_order_params(&foreign_id);
        params.strategy_id = StrategyId::from("EXTERNAL");
        let order = new_order(&params).unwrap_or_else(|_| panic!("build foreign order"));
        cache.add_order(order, None, None, false).unwrap();
        let order =
            new_order(&test_order_params(&our_id)).unwrap_or_else(|_| panic!("build our order"));
        cache.add_order(order, None, None, false).unwrap();
        assert_eq!(cache.orders(None, None, None, None, None).len(), 2);
        assert_eq!(
            cache
                .order(&ClientOrderId::from(foreign_id.as_str()))
                .unwrap()
                .strategy_id(),
            StrategyId::from("EXTERNAL")
        );
        assert_eq!(
            cache
                .order(&ClientOrderId::from(our_id.as_str()))
                .unwrap()
                .strategy_id(),
            StrategyId::from(STRATEGY_ID)
        );
    }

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

    #[test]
    fn emulation_trigger_survives_order_event_replay() {
        for order_type in [OrderType::Limit, OrderType::Stop, OrderType::StopLimit] {
            for emulation_trigger in [None, Some(TriggerType::BidAsk)] {
                let order = new_order(&OrderParams {
                    account: "SIM-001",
                    command_id: "test",
                    closes_position: None,
                    stop_in_market: StopInMarket::Reject,
                    trader_id: TraderId::from("TICKBREW-001"),
                    strategy_id: StrategyId::from(STRATEGY_ID),
                    instrument_id: instrument_id("SYN", "SIM1"),
                    client_order_id: ClientOrderId::from("O-1"),
                    side: OrderSide::Buy,
                    quantity: Quantity::from("1"),
                    order_type,
                    price: Some(Price::from("100.00")),
                    trigger_price: Some(Price::from("99.00")),
                    emulation_trigger,
                    reduce_only: false,
                    init_id: UUID4::new(),
                    ts_init: UnixNanos::from(1u64),
                })
                .unwrap_or_else(|_| panic!("could not build {order_type:?} order"));
                assert_eq!(order.emulation_trigger(), emulation_trigger);
                let replayed = OrderAny::from_events(order.events().into_iter().cloned().collect())
                    .expect("the order's events replay");
                assert_eq!(
                    replayed.emulation_trigger(),
                    emulation_trigger,
                    "{order_type:?} order lost its emulation trigger on replay"
                );
            }
        }
    }

    fn meta_of(id: &str) -> OrderMeta {
        OrderMeta::new(
            &format!("cmd-{id}"),
            id,
            &Commands::default(),
            "SIM-001",
            "SYN",
            OrderType::StopLimit,
            StopInMarket::Reject,
        )
    }

    #[test]
    fn quote_steps_look_at_stop_limit_orders_only_while_one_may_still_trigger() {
        let meta: Meta = Rc::default();
        let watch: Watch = Rc::default();
        assert!(
            !open_stop_limits(&meta, &watch),
            "no order, nothing to look at"
        );
        for id in ["O-1", "O-2", "O-3"] {
            meta.borrow_mut()
                .insert(ClientOrderId::from(id), meta_of(id));
            watch.borrow_mut().insert(ClientOrderId::from(id));
        }
        assert!(open_stop_limits(&meta, &watch));
        meta.borrow()[&ClientOrderId::from("O-1")]
            .triggered_sent
            .set(true);
        meta.borrow()[&ClientOrderId::from("O-2")].closed.set(true);
        assert!(open_stop_limits(&meta, &watch), "O-3 is still open");
        assert_eq!(
            watch.borrow().len(),
            1,
            "the others were dropped from the set"
        );
        meta.borrow()[&ClientOrderId::from("O-3")].closed.set(true);
        assert!(!open_stop_limits(&meta, &watch));
        assert!(watch.borrow().is_empty());
    }

    #[test]
    fn wire_names_exist_for_every_status_an_order_event_can_leave_behind() {
        for status in [
            OrderStatus::Submitted,
            OrderStatus::Accepted,
            OrderStatus::Triggered,
            OrderStatus::PendingUpdate,
            OrderStatus::PendingCancel,
            OrderStatus::PartiallyFilled,
            OrderStatus::Filled,
            OrderStatus::Canceled,
            OrderStatus::Expired,
            OrderStatus::Denied,
            OrderStatus::Rejected,
            OrderStatus::Emulated,
            OrderStatus::Released,
        ] {
            assert!(wire_status(status).is_ok(), "{status:?}");
        }
        assert!(wire_status(OrderStatus::Initialized).is_err());
    }

    /// A local order is never converted, whatever its choice says (`stop_in_market` does not apply to it).
    #[test]
    fn a_locally_held_order_never_starts_a_conversion() {
        let reject = order_event(
            OrderEventKind::Rejected,
            WireStatus::Rejected,
            None,
            Some(SUBMIT_TEXT),
        );
        let meta = || {
            OrderMeta::new(
                "cmd-O-1",
                "O-1",
                &Commands::default(),
                "SIM-001",
                "SYN",
                OrderType::Stop,
                StopInMarket::Market,
            )
        };
        assert!(
            conversion_job(&reject, &meta()).is_some(),
            "the same refusal converts a venue order"
        );
        assert!(conversion_job(&reject, &meta().held_locally()).is_none());
        assert!(
            !meta().held_locally().stop_limit,
            "a local stop-limit's trigger is the emulator's: it is not watched for `triggered`"
        );
    }

    const SUBMIT_TEXT: &str = "STOP_MARKET BUY order stop px of 100.25 was in the market: bid=100.00, ask=100.25, but rejected because of configuration";
    const MODIFY_TEXT: &str =
        "STOP_LIMIT SELL order new stop px of 100.00 was in the market: bid=100.00, ask=100.25";

    #[test]
    fn nautilus_traders_in_market_texts_are_told_apart_from_every_other_refusal() {
        assert!(is_in_market_submit_rejection(SUBMIT_TEXT));
        assert!(is_in_market_submit_rejection(
            &SUBMIT_TEXT.replace("STOP_MARKET BUY", "STOP_LIMIT SELL")
        ));
        assert!(is_in_market_modify_rejection(MODIFY_TEXT));
        assert!(is_in_market_modify_rejection(
            &MODIFY_TEXT.replace("STOP_LIMIT", "STOP_MARKET")
        ));
        // A text of one kind is not the other's, and neither is any other refusal.
        assert!(!is_in_market_modify_rejection(SUBMIT_TEXT));
        assert!(!is_in_market_submit_rejection(MODIFY_TEXT));
        for other in [
            "",
            "MARKET_IF_TOUCHED BUY order trigger px of 100.25 was in the market: bid=100.00, ask=100.25, but rejected because of configuration",
            "LIMIT BUY order new price of 100.25 was in the market",
            "quantity 1 is below the filled quantity 4",
            "CANCEL_REJECTED: order not found",
            "STOP_MARKET BUY order stop px of 100.25 was in the market: bid=100.00, ask=100.25",
        ] {
            assert!(!is_in_market_submit_rejection(other), "{other}");
            assert!(
                !is_in_market_modify_rejection(other) || other.contains("new stop px"),
                "{other}"
            );
        }
    }

    fn order_event(
        event: OrderEventKind,
        status: WireStatus,
        cause: Option<&str>,
        reason: Option<&str>,
    ) -> EngineMessage {
        EngineMessage::OrderEvent {
            closes_position: None,
            event,
            status,
            command_id: "cmd-O-1".into(),
            cause_command_id: cause.map(str::to_owned),
            account: "SIM-001".into(),
            symbol: "SYN".into(),
            client_order_id: "O-1".into(),
            venue_order_id: None,
            last_px: None,
            last_qty: None,
            trade_id: None,
            position_id: None,
            filled_qty: None,
            leaves_qty: Some("6".into()),
            avg_px: None,
            quantity: None,
            price: None,
            trigger_price: None,
            reason: reason.map(str::to_owned),
            custody: Custody::Venue,
            ts_event: 1,
            ts_init: 1,
        }
    }

    #[test]
    fn only_an_in_market_refusal_of_a_stop_with_the_choice_market_starts_a_conversion_and_only_once()
     {
        let reject = order_event(
            OrderEventKind::Rejected,
            WireStatus::Rejected,
            None,
            Some(SUBMIT_TEXT),
        );
        let other = order_event(
            OrderEventKind::Rejected,
            WireStatus::Rejected,
            None,
            Some("INSUFFICIENT_MARGIN"),
        );
        let meta = |ty, choice| {
            OrderMeta::new(
                "cmd-O-1",
                "O-1",
                &Commands::default(),
                "SIM-001",
                "SYN",
                ty,
                choice,
            )
        };
        // A choice of `reject`, another order type or another reason: nothing.
        assert!(conversion_job(&reject, &meta(OrderType::Stop, StopInMarket::Reject)).is_none());
        assert!(conversion_job(&reject, &meta(OrderType::Limit, StopInMarket::Market)).is_none());
        assert!(conversion_job(&other, &meta(OrderType::Stop, StopInMarket::Market)).is_none());
        // Market, stop, NautilusTrader's own text: a direct conversion, once.
        let m = meta(OrderType::StopLimit, StopInMarket::Market);
        assert!(matches!(
            conversion_job(&reject, &m),
            Some(Job::Start { submit: true, ref cause, .. }) if cause == "cmd-O-1"
        ));
        assert!(
            conversion_job(&reject, &m).is_none(),
            "at most one conversion per order"
        );
    }

    #[test]
    fn a_modify_refusal_converts_only_for_the_modify_whose_choice_is_market() {
        let refused = |cause: &str, reason: &str| {
            order_event(
                OrderEventKind::ModifyRejected,
                WireStatus::Accepted,
                Some(cause),
                Some(reason),
            )
        };
        let m = OrderMeta::new(
            "cmd-O-1",
            "O-1",
            &Commands::default(),
            "SIM-001",
            "SYN",
            OrderType::Stop,
            StopInMarket::Market, // the submit's choice never decides a modify
        );
        m.modify_policy
            .borrow_mut()
            .insert("mod-reject".into(), StopInMarket::Reject);
        m.modify_policy
            .borrow_mut()
            .insert("mod-market".into(), StopInMarket::Market);
        assert!(conversion_job(&refused("mod-reject", MODIFY_TEXT), &m).is_none());
        assert!(conversion_job(&refused("unknown-modify", MODIFY_TEXT), &m).is_none());
        assert!(conversion_job(&refused("mod-market", "quantity below filled"), &m).is_none());
        assert!(matches!(
            conversion_job(&refused("mod-market", MODIFY_TEXT), &m),
            Some(Job::Start { submit: false, ref cause, .. }) if cause == "mod-market"
        ));
        assert!(conversion_job(&refused("mod-market", MODIFY_TEXT), &m).is_none());
    }

    /// A stop whose record is in `commands`, with the choice `market` for the modify `mod-market`.
    fn registered_stop(commands: &Commands) -> OrderMeta {
        registry(commands).orders.insert(
            "O-1".into(),
            OrderRecord {
                account: "SIM-001".into(),
                symbol: "SYN".into(),
                order_type: OrderType::Stop,
                closed: false,
                cancel: None,
                modify: None,
                converting: false,
                closes_position: None,
                close_origin: CloseOrigin::Client,
                command_id: "mod-market".into(),
            },
        );
        let m = OrderMeta::new(
            "cmd-O-1",
            "O-1",
            commands,
            "SIM-001",
            "SYN",
            OrderType::Stop,
            StopInMarket::Reject,
        );
        m.modify_policy
            .borrow_mut()
            .insert("mod-market".into(), StopInMarket::Market);
        m
    }

    #[test]
    fn no_conversion_starts_while_a_client_cancel_of_the_stop_is_in_flight() {
        let commands = Commands::default();
        let m = registered_stop(&commands);
        registry(&commands).orders.get_mut("O-1").unwrap().cancel = Some("client-cancel".into());
        let refused = order_event(
            OrderEventKind::ModifyRejected,
            WireStatus::Accepted,
            Some("mod-market"),
            Some(MODIFY_TEXT),
        );
        assert!(conversion_job(&refused, &m).is_none(), "no job, so no line");
        assert_eq!(*m.conversion.borrow(), Conversion::None);
        let registry = registry(&commands);
        let record = &registry.orders["O-1"];
        assert!(
            !record.converting,
            "a stop that is not converted stays open to clients"
        );
        assert_eq!(
            record.cancel.as_deref(),
            Some("client-cancel"),
            "the client cancel is untouched"
        );
    }

    #[test]
    fn a_conversion_marks_the_stop_converting_until_it_is_terminal() {
        let commands = Commands::default();
        let m = registered_stop(&commands);
        let refused = order_event(
            OrderEventKind::ModifyRejected,
            WireStatus::Accepted,
            Some("mod-market"),
            Some(MODIFY_TEXT),
        );
        assert!(matches!(
            conversion_job(&refused, &m),
            Some(Job::Start { .. })
        ));
        assert!(registry(&commands).orders["O-1"].converting);
        // The engine's own cancel answers no client command and consumes no in-flight command.
        {
            let mut r = registry(&commands);
            let record = r.orders.get_mut("O-1").unwrap();
            record.modify = Some("client-modify".into());
        }
        assert_eq!(m.settle(OrderEventKind::PendingCancel, false), None);
        assert_eq!(
            registry(&commands).orders["O-1"].modify.as_deref(),
            Some("client-modify"),
            "an engine cancel event never consumes the modify"
        );
        assert!(
            registry(&commands).orders["O-1"].converting,
            "a pending cancel is not terminal, the stop stays converting"
        );
        assert_eq!(m.settle(OrderEventKind::Canceled, true), None);
        let r = registry(&commands);
        assert!(r.orders["O-1"].closed, "the terminal event closes the stop");
        assert!(
            !r.orders["O-1"].converting,
            "the terminal event ends the conversion"
        );
    }

    #[test]
    fn a_rejected_engine_cancel_leaves_the_stop_open_to_clients_again() {
        {
            let kind = OrderEventKind::CancelRejected;
            let commands = Commands::default();
            let m = registered_stop(&commands);
            registry(&commands)
                .orders
                .get_mut("O-1")
                .unwrap()
                .converting = true;
            assert_eq!(
                m.settle(kind, false),
                None,
                "the engine's cancel has no cause"
            );
            let r = registry(&commands);
            assert!(!r.orders["O-1"].closed);
            assert!(
                !r.orders["O-1"].converting,
                "the stop is live and open again"
            );
        }
    }

    #[test]
    fn a_queued_cancel_or_modify_of_a_converting_stop_is_refused_when_handled() {
        for kind in [CommandKind::Cancel, CommandKind::Modify] {
            let commands = Commands::default();
            let _m = registered_stop(&commands);
            {
                let mut r = registry(&commands);
                let record = r.orders.get_mut("O-1").unwrap();
                record.converting = true;
                match kind {
                    CommandKind::Cancel => record.cancel = Some("q".into()),
                    _ => record.modify = Some("q".into()),
                }
                r.commands.insert(
                    command_key("q"),
                    CommandEntry {
                        kind,
                        client_order_id: "O-1".into(),
                    },
                );
            }
            let (out, mut rx) = mpsc::unbounded_channel();
            let out = Output::Test(out);
            assert!(refuse_if_converting(
                &commands, "q", "O-1", "SIM-001", kind, &out
            ));
            match rx.try_recv().unwrap() {
                EngineMessage::Error {
                    command_id,
                    code,
                    message,
                } => {
                    assert_eq!(command_id.as_deref(), Some("q"));
                    assert_eq!(code, ErrorCode::InvalidState);
                    assert_eq!(message, converting_message("O-1"));
                }
                other => panic!("{other:?}"),
            }
            assert!(rx.try_recv().is_err(), "exactly one answer");
            let r = registry(&commands);
            assert!(r.orders["O-1"].cancel.is_none() && r.orders["O-1"].modify.is_none());
            assert!(!r.commands.contains_key(&command_key("q")));
            drop(r);
            // A stop that is not converting is not refused here.
            registry(&commands)
                .orders
                .get_mut("O-1")
                .unwrap()
                .converting = false;
            assert!(!refuse_if_converting(
                &commands, "q", "O-1", "SIM-001", kind, &out
            ));
            assert!(rx.try_recv().is_err());
        }
    }

    #[test]
    fn the_engines_own_cancel_events_never_consume_a_client_cancel() {
        let commands = Commands::default();
        let m = registered_stop(&commands);
        registry(&commands)
            .orders
            .get_mut("O-1")
            .unwrap()
            .converting = true;
        registry(&commands).orders.get_mut("O-1").unwrap().cancel = Some("c".into());
        assert_eq!(m.settle(OrderEventKind::PendingCancel, false), None);
        assert_eq!(m.settle(OrderEventKind::CancelRejected, false), None);
        assert_eq!(
            registry(&commands).orders["O-1"].cancel.as_deref(),
            Some("c")
        );
        // A stop that is not converting still answers its client cancel.
        registry(&commands)
            .orders
            .get_mut("O-1")
            .unwrap()
            .converting = false;
        assert_eq!(
            m.settle(OrderEventKind::PendingCancel, false).as_deref(),
            Some("c")
        );
        assert_eq!(
            m.settle(OrderEventKind::Canceled, true).as_deref(),
            Some("c")
        );
    }

    #[test]
    fn a_cancel_first_stop_waits_for_its_terminal_event_and_aborts_on_anything_but_canceled() {
        let waiting = || {
            let m = OrderMeta::new(
                "cmd-O-1",
                "O-1",
                &Commands::default(),
                "SIM-001",
                "SYN",
                OrderType::Stop,
                StopInMarket::Market,
            );
            *m.conversion.borrow_mut() = Conversion::Waiting {
                cause: "mod".into(),
            };
            m
        };
        let ev = |kind, status, reason: Option<&str>| order_event(kind, status, None, reason);
        // Not terminal: still waiting.
        let m = waiting();
        for e in [
            ev(
                OrderEventKind::PendingCancel,
                WireStatus::PendingCancel,
                None,
            ),
            ev(
                OrderEventKind::PartiallyFilled,
                WireStatus::PartiallyFilled,
                None,
            ),
        ] {
            assert!(conversion_job(&e, &m).is_none());
        }
        assert!(matches!(
            conversion_job(&ev(OrderEventKind::Canceled, WireStatus::Canceled, None), &m),
            Some(Job::Canceled { leaves: Some(ref q), .. }) if q == "6"
        ));
        assert!(
            conversion_job(
                &ev(OrderEventKind::Canceled, WireStatus::Canceled, None),
                &m
            )
            .is_none(),
            "a step is queued once"
        );
        for (event, expected) in [
            (
                ev(OrderEventKind::Filled, WireStatus::Filled, None),
                "stop_filled".to_owned(),
            ),
            (
                ev(OrderEventKind::Expired, WireStatus::Expired, None),
                "stop_expired".to_owned(),
            ),
            (
                ev(
                    OrderEventKind::CancelRejected,
                    WireStatus::Accepted,
                    Some("too late"),
                ),
                "cancel_rejected: too late".to_owned(),
            ),
        ] {
            let m = waiting();
            match conversion_job(&event, &m) {
                Some(Job::Abort { reason, cause, .. }) => {
                    assert_eq!((reason, cause), (expected, "mod".to_owned()));
                }
                other => panic!("{event:?}: {other:?}"),
            }
        }
    }

    #[test]
    fn a_position_not_opened_by_tickbrew_is_not_owned_and_a_closed_one_is_invalid_state() {
        assert_eq!(close_refusal(Owner::Tickbrew, true, "P-1", false), None);
        for owner in [Owner::External, Owner::Unknown] {
            let refused = close_refusal(owner, true, "P-1", false).unwrap();
            assert_eq!(refused.0, ErrorCode::NotOwned);
            assert!(refused.1.contains("P-1"), "{}", refused.1);
            // A closed position is reported as closed first: there is nothing left to close.
            assert_eq!(
                close_refusal(owner, false, "P-1", false).unwrap().0,
                ErrorCode::InvalidState
            );
        }
        assert_eq!(
            close_refusal(Owner::Tickbrew, false, "P-1", false)
                .unwrap()
                .0,
            ErrorCode::InvalidState
        );
    }

    #[test]
    fn the_owner_comes_from_the_strategy_then_the_venue_label_then_the_start_and_never_changes() {
        let commands = Commands::default();
        let ours = StrategyId::from(STRATEGY_ID);
        let other = StrategyId::from("EXTERNAL");
        let owner = |id: &str, ts, strategy| position_owner(&commands, "CT-1", id, ts, strategy);
        assert_eq!(owner("1", 1, ours), Owner::Tickbrew);
        // No answer from the venue: open at startup is unknown, seen opening later is external.
        assert_eq!(owner("2", 1, other), Owner::Unknown);
        registry(&commands).ownership.started = true;
        assert_eq!(owner("3", 1, other), Owner::External);
        assert_eq!(owner("2", 1, other), Owner::Unknown);
        assert_eq!(owner("3", 1, ours), Owner::External);
        // The next cycle of an id is decided again.
        assert_eq!(owner("2", 2, other), Owner::External);
    }

    #[test]
    fn labelled_venue_does_not_freeze_an_owner_before_its_label_arrives() {
        let commands = Commands::default();
        registry(&commands)
            .ownership
            .labels
            .insert("CT-1".into(), Arc::new(SharedOwners::default()));
        let other = StrategyId::from("EXTERNAL");
        assert_eq!(
            position_owner(&commands, "CT-1", "701", 1, other),
            Owner::Unknown
        );
        assert!(registry(&commands).ownership.decided.is_empty());
        registry(&commands).ownership.started = true;
        assert_eq!(
            position_owner(&commands, "CT-1", "701", 1, other),
            Owner::Unknown
        );
        assert_eq!(
            position_owner(&commands, "CT-1", "702", 1, other),
            Owner::External
        );
        assert!(registry(&commands).ownership.decided.is_empty());
        let labels = Arc::clone(&registry(&commands).ownership.labels["CT-1"]);
        for (id, label, expected) in [
            ("701", Some("tickbrew"), Owner::Tickbrew),
            ("702", None, Owner::External),
        ] {
            labels.record_position(PositionId::from(id), label);
            assert_eq!(position_owner(&commands, "CT-1", id, 1, other), expected);
            labels.record_position(
                PositionId::from(id),
                if expected == Owner::Tickbrew {
                    None
                } else {
                    Some("tickbrew")
                },
            );
            assert_eq!(position_owner(&commands, "CT-1", id, 1, other), expected);
        }
    }

    #[test]
    fn authority_changes_are_refused_under_netting_only_with_positions_of_others() {
        use tickbrew_proto::settings::PositionMode;
        let (cache, _) = cache_with_position("EXTERNAL");
        let account = dev_account();
        let members = virtual_members(&cache.borrow(), &account, &Commands::default());
        let settings = |position_mode, authority| tickbrew_proto::AccountSettings {
            position_mode,
            authority,
            ..Default::default()
        };
        let check = |current, candidate, active: &[String]| {
            check_authority_change("SIM-001", current, candidate, &members, active)
                .map_err(|(code, _)| code)
        };
        let netting = settings(PositionMode::Netting, Authority::Full);
        let netting_own = settings(PositionMode::Netting, Authority::Own);
        let raw = settings(PositionMode::Raw, Authority::Full);
        let raw_own = settings(PositionMode::Raw, Authority::Own);
        assert_eq!(
            check(netting, netting_own, &[]),
            Err(ErrorCode::InvalidState)
        );
        assert_eq!(check(netting, netting, &[]), Ok(()));
        // Entering or leaving netting with the same patch is not this rule's case.
        assert_eq!(check(raw, netting_own, &[]), Ok(()));
        assert_eq!(check(netting, raw_own, &[]), Ok(()));
        let active = ["SIM-001".to_owned()];
        assert_eq!(check(raw, raw_own, &active), Err(ErrorCode::InvalidState));
        assert_eq!(check(raw, raw, &active), Ok(()));
        assert_eq!(check(raw, raw_own, &["SIM-002".to_owned()]), Ok(()));
    }

    #[test]
    fn an_unparseable_position_id_is_refused_by_the_node_without_panicking() {
        let commands = Commands::default();
        let spec = CloseSpec {
            expires_at: None,
            command_id: "close".into(),
            client_order_id: "O-1".into(),
            account: account_defs(&EngineConfig::dev()).remove(0),
            position_id: "   ".into(),
            commands: commands.clone(),
        };
        {
            let mut reserved = registry(&commands);
            reserved.commands.insert(
                command_key(&spec.command_id),
                CommandEntry {
                    kind: CommandKind::ClosePosition,
                    client_order_id: spec.client_order_id.clone(),
                },
            );
            reserved.orders.insert(
                spec.client_order_id.clone(),
                OrderRecord {
                    account: spec.account.name.clone(),
                    symbol: String::new(),
                    order_type: OrderType::Market,
                    closed: false,
                    cancel: None,
                    modify: None,
                    converting: false,
                    closes_position: Some(spec.position_id.clone()),
                    close_origin: CloseOrigin::Client,
                    command_id: spec.command_id.clone(),
                },
            );
        }
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        let meta = Meta::default();
        let (out, mut rx) = mpsc::unbounded_channel();
        let out = Output::Test(out);
        close_position(
            &spec,
            Authority::Full,
            &cache,
            TraderId::from("TICKBREW-001"),
            &meta,
            &out,
        );
        assert!(matches!(rx.try_recv().unwrap(), EngineMessage::Error {
            command_id: Some(id), code: ErrorCode::UnknownPosition, ..
        } if id == spec.command_id));
        assert!(rx.try_recv().is_err());
        assert!(meta.borrow().is_empty());
        assert!(
            registry(&commands).is_empty(),
            "the reservation is released"
        );
    }

    /// The panic close acts on everything the connector reports; a single close still refuses a foreign position.
    #[test]
    fn a_panic_close_is_not_refused_for_a_position_tickbrew_did_not_open() {
        assert_eq!(close_refusal(Owner::External, true, "P-1", true), None);
        assert_eq!(close_refusal(Owner::Unknown, true, "P-1", true), None);
        // An open position is all it needs: a closed one has nothing to close.
        assert_eq!(
            close_refusal(Owner::External, false, "P-1", true)
                .unwrap()
                .0,
            ErrorCode::InvalidState
        );
    }

    /// A cache holding one open long position of the SIM1 account opened by `strategy` (not TickBrew's).
    fn cache_with_position(strategy: &str) -> (Rc<RefCell<nautilus_common::cache::Cache>>, String) {
        let def = EngineConfig::dev().instruments[0].clone();
        let instrument = build_instrument(&def, "SIM1").unwrap();
        let fill = nautilus_model::events::OrderFilled::new(
            TraderId::from("TICKBREW-001"),
            StrategyId::from(strategy),
            instrument.id(),
            ClientOrderId::from("X-1"),
            nautilus_model::identifiers::VenueOrderId::from("V-1"),
            AccountId::from("SIM1-001"),
            nautilus_model::identifiers::TradeId::from("T-1"),
            OrderSide::Buy,
            nautilus_model::enums::OrderType::Market,
            Quantity::from("2"),
            Price::from("100.00"),
            currency("USD").unwrap(),
            nautilus_model::enums::LiquiditySide::Taker,
            UUID4::new(),
            UnixNanos::from(1u64),
            UnixNanos::from(1u64),
            false,
            Some(PositionId::from("SYN.SIM1-EXT-1")),
            None,
            None,
        );
        let position = nautilus_model::position::Position::new(&instrument, fill);
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        cache.borrow_mut().add_instrument(instrument).unwrap();
        cache
            .borrow_mut()
            .add_position(&position, OmsType::Hedging)
            .unwrap();
        (cache, "SYN.SIM1-EXT-1".into())
    }

    fn close_spec_for(position_id: &str) -> CloseSpec {
        CloseSpec {
            expires_at: None,
            command_id: "clx.1".into(),
            client_order_id: "O-1".into(),
            account: account_defs(&EngineConfig::dev()).remove(0),
            position_id: position_id.into(),
            commands: Commands::default(),
        }
    }

    #[test]
    fn a_position_opened_outside_tickbrew_is_refused_by_a_single_close_and_closed_by_a_panic_close()
    {
        let (cache, position_id) = cache_with_position("EXTERNAL");
        let spec = close_spec_for(&position_id);
        let meta = Meta::default();
        let (out, mut rx) = mpsc::unbounded_channel();
        let out = Output::Test(out);
        let trader = TraderId::from("TICKBREW-001");
        // A single close: `not_owned`, nothing created.
        let refused = start_close(&spec, &cache, trader, &meta, &out, false, false).unwrap_err();
        assert_eq!(refused.0, ErrorCode::NotOwned);
        assert!(meta.borrow().is_empty());
        assert!(cache.borrow().order(&ClientOrderId::from("O-1")).is_none());
        // A panic close: the reduce-only market order of the opposite side is created and handed over, with no
        // `command_received` of its own (the plan lists it).
        start_close(&spec, &cache, trader, &meta, &out, true, false).unwrap();
        let cache = cache.borrow();
        let order = cache.order(&ClientOrderId::from("O-1")).unwrap();
        assert_eq!(order.order_side(), OrderSide::Sell);
        assert_eq!(order.quantity(), Quantity::from("2"));
        assert!(order.is_reduce_only());
        assert_eq!(
            meta.borrow()
                .get(&ClientOrderId::from("O-1"))
                .unwrap()
                .command_id,
            "clx.1"
        );
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn a_close_in_flight_is_found_by_its_position_and_a_finished_one_is_not() {
        // The server reserved the close; the node thread has not started it, so there is no order meta yet.
        let commands = Commands::default();
        let record = |closed| OrderRecord {
            account: "SIM-001".into(),
            symbol: "SYN".into(),
            order_type: OrderType::Market,
            closed,
            cancel: None,
            modify: None,
            converting: false,
            closes_position: Some("P-1".into()),
            close_origin: CloseOrigin::Client,
            command_id: "close-cmd".into(),
        };
        registry(&commands)
            .orders
            .insert("O-9".into(), record(false));
        assert_eq!(
            close_in_flight(&commands, "SIM-001", "P-1"),
            Some((ClientOrderId::from("O-9"), "close-cmd".to_string()))
        );
        assert_eq!(close_in_flight(&commands, "SIM-002", "P-1"), None);
        assert_eq!(close_in_flight(&commands, "SIM-001", "P-2"), None);
        registry(&commands)
            .orders
            .insert("O-9".into(), record(true));
        assert_eq!(close_in_flight(&commands, "SIM-001", "P-1"), None);
    }

    /// The sandbox answers every cancel, so the deadline is covered here: an order that never answers is
    /// `unknown` in the summary, and the panic close sends nothing more for it.
    #[test]
    fn an_action_without_a_terminal_answer_by_the_deadline_is_unknown_and_nothing_is_resent() {
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        let order = new_order(&OrderParams {
            account: "SIM-001",
            command_id: "test",
            closes_position: None,
            stop_in_market: StopInMarket::Reject,
            trader_id: TraderId::from("TICKBREW-001"),
            strategy_id: StrategyId::from(STRATEGY_ID),
            instrument_id: instrument_id("SYN", "SIM1"),
            client_order_id: ClientOrderId::from("O-1"),
            side: OrderSide::Buy,
            quantity: Quantity::from("1"),
            order_type: OrderType::Limit,
            price: Some(Price::from("99.00")),
            trigger_price: None,
            emulation_trigger: None,
            reduce_only: false,
            init_id: UUID4::new(),
            ts_init: UnixNanos::from(1u64),
        })
        .unwrap_or_else(|_| panic!("order builds"));
        cache
            .borrow_mut()
            .add_order(order, None, Some(ClientId::new("SIM1")), false)
            .unwrap();
        let meta = Meta::default();
        let (out, mut rx) = mpsc::unbounded_channel();
        let out = Output::Test(out);
        let external = RefCell::new(HashMap::new());
        let env = ClxEnv {
            settings: None,
            cache: &cache,
            exec: None,
            trader_id: TraderId::from("TICKBREW-001"),
            meta: &meta,
            out: &out,
            deadline: Duration::ZERO,
            external_cancels: &external,
        };
        let action = ClxAction {
            account: "SIM-001".into(),
            target: ClxTarget::Order,
            target_id: "O-1".into(),
            symbol: "SYN".into(),
            child_command_id: "clx.1".into(),
            order_command_id: None,
        };
        let mut run = ClxRun {
            command_id: "clx".into(),
            commands: Commands::default(),
            accounts: vec![ClxAccount {
                recovery_seen: false,
                awaiting_catch_up: false,
                catch_up_seq: 0,
                planned: HashMap::new(),
                unchecked: None,
                authority: Authority::Full,
                def: account_defs(&EngineConfig::dev()).remove(0),
                phase: ClxPhase::Cancel,
                since: std::time::Instant::now(),
                acts: vec![ClxAct {
                    action: action.clone(),
                    watch: ClxWatch::Order {
                        id: ClientOrderId::from("O-1"),
                        rejects: 0,
                        sent: true,
                    },
                    result: None,
                    adopted: false,
                }],
            }],
            children: 1,
        };
        // The deadline of the cancel phase passes: the close phase (nothing to close) and the summary follow.
        let mut steps = 0;
        while !clx_step(&mut run, &env) {
            steps += 1;
            assert!(steps < 5, "the panic close never ended");
        }
        let EngineMessage::ClxSummary {
            command_id,
            results,
            ..
        } = rx.try_recv().unwrap()
        else {
            panic!("the summary comes first");
        };
        assert_eq!(command_id, "clx");
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].action, action);
        assert_eq!(results[0].outcome, ClxOutcome::Unknown);
        assert!(results[0].reason.as_deref().unwrap().contains("deadline"));
        assert!(rx.try_recv().is_err(), "nothing else is sent");
        // The order is untouched: no cancel was sent by the steps.
        assert!(
            !cache
                .borrow()
                .order(&ClientOrderId::from("O-1"))
                .unwrap()
                .is_closed()
        );
    }

    // ---- panic close (CLX): the correction batch of T3 ----------------------------------------------

    fn dev_account() -> AccountDef {
        account_defs(&EngineConfig::dev()).remove(0)
    }

    /// A resting limit buy of `strategy` in `cache`, still `Initialized`.
    fn add_limit(cache: &Rc<RefCell<nautilus_common::cache::Cache>>, id: &str, strategy: &str) {
        let order = new_order(&OrderParams {
            account: "SIM-001",
            command_id: "test",
            closes_position: None,
            stop_in_market: StopInMarket::Reject,
            trader_id: TraderId::from("TICKBREW-001"),
            strategy_id: StrategyId::from(strategy),
            instrument_id: instrument_id("SYN", "SIM1"),
            client_order_id: ClientOrderId::from(id),
            side: OrderSide::Buy,
            quantity: Quantity::from("1"),
            order_type: OrderType::Limit,
            price: Some(Price::from("99.00")),
            trigger_price: None,
            emulation_trigger: None,
            reduce_only: false,
            init_id: UUID4::new(),
            ts_init: UnixNanos::from(1u64),
        })
        .unwrap_or_else(|_| panic!("order builds"));
        let mut cache = cache.borrow_mut();
        let _ = cache
            .add_instrument(build_instrument(&EngineConfig::dev().instruments[0], "SIM1").unwrap());
        cache
            .add_order(order, None, Some(ClientId::new("SIM1")), false)
            .unwrap();
    }

    fn event_parts(
        cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
        id: &str,
    ) -> (StrategyId, InstrumentId) {
        let cache = cache.borrow();
        let order = cache.order(&ClientOrderId::from(id)).unwrap();
        (order.strategy_id(), order.instrument_id())
    }

    fn submitted(cache: &Rc<RefCell<nautilus_common::cache::Cache>>, id: &str) {
        let (strategy, instrument) = event_parts(cache, id);
        let event = nautilus_model::events::OrderSubmitted::new(
            TraderId::from("TICKBREW-001"),
            strategy,
            instrument,
            ClientOrderId::from(id),
            AccountId::from("SIM1-001"),
            UUID4::new(),
            UnixNanos::from(2u64),
            UnixNanos::from(2u64),
        );
        cache
            .borrow_mut()
            .update_order(&OrderEventAny::Submitted(event))
            .unwrap();
    }

    /// The venue acknowledges the order: it has a venue order id from now on.
    fn accepted(cache: &Rc<RefCell<nautilus_common::cache::Cache>>, id: &str) {
        let status = cache
            .borrow()
            .order(&ClientOrderId::from(id))
            .unwrap()
            .status();
        if status == OrderStatus::Initialized {
            submitted(cache, id);
        }
        let (strategy, instrument) = event_parts(cache, id);
        let event = nautilus_model::events::OrderAccepted::new(
            TraderId::from("TICKBREW-001"),
            strategy,
            instrument,
            ClientOrderId::from(id),
            nautilus_model::identifiers::VenueOrderId::from(format!("V-{id}").as_str()),
            AccountId::from("SIM1-001"),
            UUID4::new(),
            UnixNanos::from(3u64),
            UnixNanos::from(3u64),
            false,
        );
        cache
            .borrow_mut()
            .update_order(&OrderEventAny::Accepted(event))
            .unwrap();
    }

    fn cancel_denied(cache: &Rc<RefCell<nautilus_common::cache::Cache>>, id: &str, reason: &str) {
        let (strategy, instrument) = event_parts(cache, id);
        let event = nautilus_model::events::OrderCancelDenied::new(
            TraderId::from("TICKBREW-001"),
            strategy,
            instrument,
            ClientOrderId::from(id),
            ustr::Ustr::from(reason),
            UUID4::new(),
            UnixNanos::from(4u64),
            UnixNanos::from(4u64),
            None,
            None,
        );
        cache
            .borrow_mut()
            .update_order(&OrderEventAny::CancelDenied(event))
            .unwrap();
    }

    /// Every cancel handed to NautilusTrader on this thread, as `(client_order_id, strategy_id)`.
    fn capture_cancels() -> Rc<RefCell<Vec<(String, String)>>> {
        let seen: Rc<RefCell<Vec<(String, String)>>> = Rc::default();
        for endpoint in [
            MessagingSwitchboard::exec_engine_execute(),
            MessagingSwitchboard::order_emulator_execute(),
        ] {
            let seen = Rc::clone(&seen);
            msgbus::register_trading_command_endpoint(
                endpoint,
                nautilus_common::msgbus::TypedIntoHandler::from(move |cmd: TradingCommand| {
                    if let TradingCommand::CancelOrder(c) = cmd {
                        seen.borrow_mut()
                            .push((c.client_order_id.to_string(), c.strategy_id.to_string()));
                    }
                }),
            );
        }
        seen
    }

    struct Clx {
        cache: Rc<RefCell<nautilus_common::cache::Cache>>,
        meta: Meta,
        out: Output,
        rx: mpsc::UnboundedReceiver<EngineMessage>,
        external: RefCell<HashMap<ClientOrderId, usize>>,
        commands: Commands,
        /// NautilusTrader's execution engine, when a test registers a client in it.
        exec: Option<Rc<RefCell<nautilus_execution::engine::ExecutionEngine>>>,
    }

    impl Clx {
        fn new(cache: Rc<RefCell<nautilus_common::cache::Cache>>) -> Self {
            let (out, rx) = mpsc::unbounded_channel();
            let out = Output::Test(out);
            Self {
                cache,
                meta: Meta::default(),
                out,
                rx,
                external: RefCell::new(HashMap::new()),
                commands: Commands::default(),
                exec: None,
            }
        }

        fn env(&self, deadline: Duration) -> ClxEnv<'_> {
            ClxEnv {
                settings: None,
                cache: &self.cache,
                exec: self.exec.as_ref(),
                trader_id: TraderId::from("TICKBREW-001"),
                meta: &self.meta,
                out: &self.out,
                deadline,
                external_cancels: &self.external,
            }
        }

        fn start(&self, command_id: &str, deadline: Duration) -> ClxRun {
            clx_start(
                &PanicSpec {
                    expires_at: None,
                    command_id: command_id.into(),
                    accounts: vec![dev_account()],
                    commands: Arc::clone(&self.commands),
                },
                &self.env(deadline),
            )
        }

        /// The actions of every `clx_plan` line sent so far.
        fn plans(&mut self) -> Vec<ClxAction> {
            let mut actions = Vec::new();
            while let Ok(msg) = self.rx.try_recv() {
                if let EngineMessage::ClxPlan { actions: a, .. } = msg {
                    actions.extend(a);
                }
            }
            actions
        }
    }

    fn clx_test_position(clx: &Clx, id: &str, owner: Owner, account: &AccountDef) {
        let mut position = clx
            .cache
            .borrow()
            .positions_open(None, None, None, None, None)[0]
            .clone();
        position.id = PositionId::from(id);
        position.account_id = AccountId::from(account.nautilus_account().as_str());
        position.strategy_id = StrategyId::from(if owner == Owner::Tickbrew {
            STRATEGY_ID
        } else {
            "EXTERNAL"
        });
        registry(&clx.commands).ownership.decided.insert(
            (account.name.clone(), id.into(), position.ts_opened.as_u64()),
            owner,
        );
        clx.cache
            .borrow_mut()
            .add_position(&position, OmsType::Hedging)
            .unwrap();
    }

    #[test]
    fn clx_recovery_matrix_preserves_authority_volumes_deadlines_and_unique_sends() {
        use tickbrew_ctrader_adapter::AccountLinkState as State;
        for authority in [Authority::Full, Authority::Own] {
            for owner in [Owner::Tickbrew, Owner::External] {
                for phase in ["cancel", "close", "expired"] {
                    for change in ["new_position", "new_order", "grown", "shrunk", "closed"] {
                        let sent = capture_trading_commands();
                        let strategy = if owner == Owner::Tickbrew {
                            STRATEGY_ID
                        } else {
                            "EXTERNAL"
                        };
                        let (cache, target) = cache_with_position(strategy);
                        let mut clx = Clx::new(cache);
                        registry(&clx.commands)
                            .ownership
                            .decided
                            .insert(("SIM-001".into(), target.clone(), 1), owner);
                        registry(&clx.commands)
                            .recovery
                            .insert("SIM-001".into(), (State::CatchingUp, true));
                        let settings = [(
                            "SIM-001".into(),
                            tickbrew_proto::AccountSettings {
                                authority,
                                ..Default::default()
                            },
                        )]
                        .into();
                        let mut env = clx.env(LONG);
                        env.settings = Some(&settings);
                        let mut run = clx_start(
                            &PanicSpec {
                                expires_at: None,
                                command_id: "matrix".into(),
                                accounts: vec![dev_account()],
                                commands: Arc::clone(&clx.commands),
                            },
                            &env,
                        );
                        assert!(sent.borrow().is_empty());
                        assert!(!clx_step(&mut run, &env));
                        if phase != "cancel" {
                            run.accounts[0].since -= LONG;
                            assert!(!clx_step(&mut run, &env));
                            // Settle the old request without changing the position. A venue rejection is final.
                            let ids: Vec<_> = sent
                                .borrow()
                                .iter()
                                .filter_map(|c| match c {
                                    TradingCommand::SubmitOrder(c) => Some(c.client_order_id),
                                    _ => None,
                                })
                                .collect();
                            for id in ids {
                                deny_intent_close(&clx, id);
                                registry(&clx.commands)
                                    .orders
                                    .get_mut(id.as_str())
                                    .unwrap()
                                    .closed = true;
                            }
                        }
                        if change == "new_position" {
                            clx_test_position(&clx, "new", owner, &dev_account());
                        } else if change == "new_order" {
                            add_limit(&clx.cache, "new-order", strategy);
                            accepted(&clx.cache, "new-order");
                        } else {
                            let id = PositionId::from(target.as_str());
                            let mut position = clx.cache.borrow().position(&id).unwrap().clone();
                            let fill = nautilus_model::events::OrderFilled::new(
                                TraderId::from("TICKBREW-001"),
                                StrategyId::from(strategy),
                                position.instrument_id,
                                ClientOrderId::from("changed"),
                                nautilus_model::identifiers::VenueOrderId::from("changed"),
                                position.account_id,
                                nautilus_model::identifiers::TradeId::from("changed"),
                                if change == "grown" {
                                    OrderSide::Buy
                                } else {
                                    OrderSide::Sell
                                },
                                nautilus_model::enums::OrderType::Market,
                                Quantity::from(if change == "closed" { "2" } else { "1" }),
                                Price::from("100.00"),
                                currency("USD").unwrap(),
                                nautilus_model::enums::LiquiditySide::Taker,
                                UUID4::new(),
                                5u64.into(),
                                5u64.into(),
                                false,
                                Some(id),
                                None,
                                None,
                            );
                            position.apply(&fill);
                            clx.cache.borrow_mut().update_position(&position).unwrap();
                        }
                        if phase == "expired" {
                            run.accounts[0].since -= LONG;
                        }
                        let before = sent.borrow().len();
                        registry(&clx.commands)
                            .recovery
                            .insert("SIM-001".into(), (State::Current, true));
                        clx_step(&mut run, &env);
                        let actionable = authority == Authority::Full || owner == Owner::Tickbrew;
                        let delta = sent.borrow().len() - before;
                        let expected = if !actionable || phase == "expired" {
                            0
                        } else if phase == "cancel" && change == "new_position" {
                            2
                        } else if phase == "close" && matches!(change, "new_position" | "new_order")
                        {
                            // The close refused before the catch-up ended gets its one new close too.
                            2
                        } else if change == "closed" {
                            0
                        } else {
                            1
                        };
                        assert_eq!(delta, expected, "{authority:?}/{owner:?}/{phase}/{change}");
                        if actionable && phase != "expired" && matches!(change, "grown" | "shrunk")
                        {
                            let commands = sent.borrow();
                            let TradingCommand::SubmitOrder(close) = commands.last().unwrap()
                            else {
                                panic!("expected close")
                            };
                            assert_eq!(
                                clx.cache
                                    .borrow()
                                    .order(&close.client_order_id)
                                    .unwrap()
                                    .quantity(),
                                Quantity::from(if change == "grown" { "3" } else { "1" })
                            );
                            assert_eq!(close.position_id.unwrap().as_str(), target);
                        }
                        let count = sent.borrow().len();
                        clx_step(&mut run, &env);
                        assert_eq!(
                            sent.borrow().len(),
                            count,
                            "no repeated action: {authority:?}/{phase}/{change}"
                        );
                        let children: Vec<_> = run.accounts[0]
                            .acts
                            .iter()
                            .filter(|a| !a.action.child_command_id.is_empty())
                            .map(|a| a.action.child_command_id.as_str())
                            .collect();
                        let unique: std::collections::HashSet<_> = children.iter().collect();
                        assert_eq!(children.len(), unique.len());
                        let messages: Vec<_> =
                            std::iter::from_fn(|| clx.rx.try_recv().ok()).collect();
                        assert_eq!(
                            messages
                                .iter()
                                .filter(|m| matches!(m, EngineMessage::CommandReceived { .. }))
                                .count(),
                            1
                        );
                        assert!(
                            !messages
                                .iter()
                                .any(|m| matches!(m, EngineMessage::Error { .. }))
                        );
                    }
                }
            }
        }
    }

    /// What the server reserves for a submit before the node thread sees it.
    fn reserved_submit(clx: &Clx, kind: OrderType) -> SubmitSpec {
        let mut spec = intent_test_spec(clx, "submit");
        spec.order_type = kind;
        registry(&clx.commands).orders.insert(
            spec.client_order_id.clone(),
            OrderRecord {
                account: "SIM-001".into(),
                symbol: "SYN".into(),
                order_type: kind,
                closed: false,
                cancel: None,
                modify: None,
                converting: false,
                closes_position: None,
                close_origin: CloseOrigin::Client,
                command_id: spec.command_id.clone(),
            },
        );
        spec
    }

    /// What the server reserves for a `close`, or a `keep` of one side, of `target`.
    fn reserved_close(
        clx: &Clx,
        target: &str,
        keep: Option<tickbrew_proto::PositionSide>,
    ) -> CloseSpec {
        let mut spec = close_spec_for(target);
        spec.commands = Arc::clone(&clx.commands);
        let mut r = registry(&clx.commands);
        r.commands.insert(
            command_key(&spec.command_id),
            CommandEntry {
                kind: CommandKind::ClosePosition,
                client_order_id: spec.client_order_id.clone(),
            },
        );
        r.close_keys.insert(
            command_key(&spec.command_id),
            ("SIM-001".into(), target.into(), keep),
        );
        r.orders.insert(
            spec.client_order_id.clone(),
            OrderRecord {
                account: "SIM-001".into(),
                symbol: String::new(),
                order_type: OrderType::Market,
                closed: false,
                cancel: None,
                modify: None,
                converting: false,
                closes_position: Some(target.into()),
                close_origin: CloseOrigin::Client,
                command_id: spec.command_id.clone(),
            },
        );
        drop(r);
        spec
    }

    fn netting_settings() -> tickbrew_proto::AccountSettings {
        tickbrew_proto::AccountSettings {
            position_mode: tickbrew_proto::settings::PositionMode::Netting,
            ..Default::default()
        }
    }

    fn assert_refused_and_released(clx: &mut Clx) {
        assert!(
            matches!(clx.rx.try_recv().unwrap(), EngineMessage::Error { code: ErrorCode::InvalidState, message, .. } if message == CATCHING_UP)
        );
        assert!(clx.rx.try_recv().is_err());
        let r = registry(&clx.commands);
        assert!(r.commands.is_empty());
        assert!(r.orders.is_empty());
        assert!(r.close_keys.is_empty());
        assert!(clx.meta.borrow().is_empty());
    }

    #[test]
    fn catching_up_refuses_netting_orders_and_closes_and_releases_reservations() {
        use tickbrew_ctrader_adapter::AccountLinkState as State;
        let sent = capture_trading_commands();
        for kind in [
            OrderType::Market,
            OrderType::Limit,
            OrderType::Stop,
            OrderType::StopLimit,
        ] {
            let (cache, position) = cache_with_position(STRATEGY_ID);
            let mut clx = Clx::new(cache);
            set_link(&clx, "SIM-001", State::CatchingUp, true);
            let virtuals = intent_test_virtuals(&clx);
            let mut intents = vec![];
            handle_submit(
                &reserved_submit(&clx, kind),
                netting_settings(),
                &mut intents,
                &virtuals,
                &clx.cache,
                TraderId::from("TICKBREW-001"),
                &clx.meta,
                &Watch::default(),
                &clx.out,
                &|| 1,
                false,
                &|| 1,
            );
            assert_refused_and_released(&mut clx);
            // `close` on a netting and on a raw account, and `keep`.
            for (target, settings, keep) in [
                (position.as_str(), netting_settings(), None),
                ("virtual-SYN", netting_settings(), None),
                (position.as_str(), Default::default(), None),
                (
                    "virtual-SYN",
                    netting_settings(),
                    Some(tickbrew_proto::PositionSide::Long),
                ),
            ] {
                handle_close(
                    &reserved_close(&clx, target, keep),
                    settings,
                    &mut intents,
                    &virtuals,
                    &clx.cache,
                    TraderId::from("TICKBREW-001"),
                    &clx.meta,
                    &clx.out,
                    &|| 1,
                    &|| 1,
                );
                assert_refused_and_released(&mut clx);
            }
            assert!(intents.is_empty());
            assert_eq!(
                clx.cache
                    .borrow()
                    .orders(None, None, None, None, None)
                    .len(),
                0
            );
        }
        assert!(sent.borrow().is_empty());
    }

    #[test]
    fn incomplete_lets_netting_orders_and_closes_through() {
        use tickbrew_ctrader_adapter::AccountLinkState as State;
        for case in ["submit", "close virtual", "close raw"] {
            let sent = capture_trading_commands();
            let (cache, position) = cache_with_position(STRATEGY_ID);
            let mut clx = Clx::new(cache);
            set_link(&clx, "SIM-001", State::Incomplete, true);
            let virtuals = intent_test_virtuals(&clx);
            let mut intents = vec![];
            if case == "submit" {
                handle_submit(
                    &reserved_submit(&clx, OrderType::Market),
                    netting_settings(),
                    &mut intents,
                    &virtuals,
                    &clx.cache,
                    TraderId::from("TICKBREW-001"),
                    &clx.meta,
                    &Watch::default(),
                    &clx.out,
                    &|| 1,
                    false,
                    &|| 1,
                );
            } else {
                let (target, settings) = if case == "close raw" {
                    (position.as_str(), Default::default())
                } else {
                    ("virtual-SYN", netting_settings())
                };
                handle_close(
                    &reserved_close(&clx, target, None),
                    settings,
                    &mut intents,
                    &virtuals,
                    &clx.cache,
                    TraderId::from("TICKBREW-001"),
                    &clx.meta,
                    &clx.out,
                    &|| 1,
                    &|| 1,
                );
            }
            let lines: Vec<_> = std::iter::from_fn(|| clx.rx.try_recv().ok()).collect();
            assert!(
                !lines.is_empty()
                    && !lines
                        .iter()
                        .any(|m| matches!(m, EngineMessage::Error { .. })),
                "{case}: {lines:?}"
            );
            assert_eq!(sent.borrow().len(), 1, "{case}");
        }
    }

    #[test]
    fn recovery_reversal_waits_then_runs_its_original_flat_check() {
        use tickbrew_ctrader_adapter::AccountLinkState as State;
        for still_flat in [false, true] {
            let sent = capture_trading_commands();
            let (cache, target) = cache_with_position(STRATEGY_ID);
            let clx = Clx::new(cache);
            let virtuals = intent_test_virtuals(&clx);
            let mut intents = vec![];
            start_intent(
                &intent_test_spec(&clx, "reversal"),
                tickbrew_proto::AccountSettings {
                    reversal: tickbrew_proto::settings::Reversal::On,
                    ..Default::default()
                },
                &mut intents,
                &virtuals,
                &clx.cache,
                TraderId::from("TICKBREW-001"),
                &clx.meta,
                &clx.out,
                &|| 10,
                &|| 10,
            );
            let entry = intents[0].legs[1].order.client_order_id();
            fill_intent_test_close(&clx, intents[0].legs[0].order.client_order_id(), &target);
            if still_flat {
                feed_closed_intent_member(&clx, &virtuals);
            }
            registry(&clx.commands)
                .recovery
                .insert("SIM-001".into(), (State::CatchingUp, true));
            step_intent(
                &mut intents[0],
                &virtuals,
                &clx.cache,
                TraderId::from("TICKBREW-001"),
                &clx.meta,
                &clx.out,
                LONG,
                &|| 20,
                &|| 20,
            );
            assert_eq!(sent.borrow().len(), 1);
            assert!(clx.cache.borrow().order(&entry).is_none());
            registry(&clx.commands)
                .recovery
                .insert("SIM-001".into(), (State::Incomplete, true));
            step_intent(
                &mut intents[0],
                &virtuals,
                &clx.cache,
                TraderId::from("TICKBREW-001"),
                &clx.meta,
                &clx.out,
                LONG,
                &|| 30,
                &|| 30,
            );
            assert_eq!(sent.borrow().len(), if still_flat { 2 } else { 1 });
            assert_eq!(clx.cache.borrow().order(&entry).is_some(), still_flat);
            assert_eq!(intents[0].stopped, !still_flat);
        }
    }

    #[test]
    fn clx_recovery_is_per_account_and_incomplete_does_not_wait() {
        use tickbrew_ctrader_adapter::AccountLinkState as State;
        let clx = Clx::new(Rc::new(RefCell::new(
            nautilus_common::cache::Cache::default(),
        )));
        let other = AccountDef {
            name: "SIM-002".into(),
            venue: "SIM2".into(),
            ..dev_account()
        };
        registry(&clx.commands)
            .recovery
            .insert("SIM-001".into(), (State::CatchingUp, true));
        registry(&clx.commands)
            .recovery
            .insert("SIM-002".into(), (State::Incomplete, true));
        let mut run = clx_start(
            &PanicSpec {
                expires_at: None,
                command_id: "two".into(),
                accounts: vec![dev_account(), other],
                commands: Arc::clone(&clx.commands),
            },
            &clx.env(LONG),
        );
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert_eq!(run.accounts[0].phase, ClxPhase::Cancel);
        assert_eq!(run.accounts[1].phase, ClxPhase::Done);
        registry(&clx.commands)
            .recovery
            .insert("SIM-001".into(), (State::Current, true));
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert!(clx_step(&mut run, &clx.env(LONG)));
        let summary = serde_json::to_value(clx_summary(&run).pop().unwrap()).unwrap();
        assert_eq!(
            summary["incomplete_accounts"],
            serde_json::json!([{"account":"SIM-002", "reason":"reconciliation incomplete"}])
        );
    }

    #[test]
    fn recovery_leaves_raw_orders_and_modifies_and_cancels_available() {
        use tickbrew_ctrader_adapter::AccountLinkState as State;
        let sent = capture_trading_commands();
        for state in [State::CatchingUp, State::Incomplete] {
            let (cache, _) = cache_with_position(STRATEGY_ID);
            let mut clx = Clx::new(cache);
            registry(&clx.commands)
                .recovery
                .insert("SIM-001".into(), (state, true));
            let virtuals = intent_test_virtuals(&clx);
            let mut spec = intent_test_spec(&clx, "raw");
            spec.order_type = OrderType::Limit;
            spec.price = Some(Price::from("99.00"));
            let mut intents = vec![];
            handle_submit(
                &spec,
                Default::default(),
                &mut intents,
                &virtuals,
                &clx.cache,
                TraderId::from("TICKBREW-001"),
                &clx.meta,
                &Watch::default(),
                &clx.out,
                &|| 1,
                false,
                &|| 1,
            );
            assert!(
                matches!(clx.rx.try_recv().unwrap(), EngineMessage::CommandReceived { command_id, .. } if command_id == "raw")
            );
            assert!(clx.rx.try_recv().is_err());
            accepted(&clx.cache, &spec.client_order_id);
            let before = sent.borrow().len();
            modify(
                &ModifySpec {
                    expires_at: None,
                    command_id: "modify".into(),
                    client_order_id: spec.client_order_id.clone(),
                    account: dev_account(),
                    quantity: Some(Quantity::from("2")),
                    price: None,
                    trigger_price: None,
                    stop_in_market: StopInMarket::Reject,
                    commands: Arc::clone(&clx.commands),
                },
                &clx.cache,
                TraderId::from("TICKBREW-001"),
                &clx.meta,
                &clx.out,
            );
            assert!(
                matches!(clx.rx.try_recv().unwrap(), EngineMessage::CommandReceived { command_id, .. } if command_id == "modify")
            );
            cancel(
                &CancelSpec {
                    command_id: "cancel".into(),
                    client_order_id: spec.client_order_id.clone(),
                    account: dev_account(),
                    commands: Arc::clone(&clx.commands),
                },
                &clx.cache,
                TraderId::from("TICKBREW-001"),
                &clx.out,
            );
            assert!(
                matches!(clx.rx.try_recv().unwrap(), EngineMessage::CommandReceived { command_id, .. } if command_id == "cancel")
            );
            assert!(clx.rx.try_recv().is_err());
            assert_eq!(sent.borrow().len(), before + 2);
            assert!(matches!(
                sent.borrow()[before],
                TradingCommand::ModifyOrder(_)
            ));
            assert!(matches!(
                sent.borrow()[before + 1],
                TradingCommand::CancelOrder(_)
            ));
            assert!(intents.is_empty());
        }
    }

    #[test]
    fn clx_catching_up_waits_in_both_phases_and_reports_unchecked_accounts() {
        use tickbrew_ctrader_adapter::AccountLinkState as State;
        let sent = capture_trading_commands();
        let clx = Clx::new(Rc::new(RefCell::new(
            nautilus_common::cache::Cache::default(),
        )));
        registry(&clx.commands)
            .recovery
            .insert("SIM-001".into(), (State::CatchingUp, true));
        let mut run = clx.start("recover", LONG);
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert_eq!(run.accounts[0].phase, ClxPhase::Cancel);
        run.accounts[0].since -= LONG;
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert_eq!(run.accounts[0].phase, ClxPhase::Close);
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        run.accounts[0].since -= LONG;
        assert!(clx_step(&mut run, &clx.env(LONG)));
        let summary = clx_summary(&run).pop().unwrap();
        let wire = serde_json::to_value(summary).unwrap();
        assert_eq!(wire["incomplete_accounts"][0]["account"], "SIM-001");
        assert!(sent.borrow().is_empty());
    }

    #[test]
    fn clx_last_result_grown() {
        clx_last_result_case("grown");
    }
    #[test]
    fn clx_last_result_expired() {
        clx_last_result_case("expired");
    }
    #[test]
    fn clx_last_result_unanswered() {
        clx_last_result_case("unanswered");
    }
    #[test]
    fn clx_last_result_partial() {
        clx_last_result_case("partial");
    }

    #[test]
    fn clx_last_result_reopened_at_deadline() {
        clx_last_result_case("reopened");
    }

    fn clx_last_result_case(scenario: &str) {
        use tickbrew_ctrader_adapter::AccountLinkState as State;
        for authority in [Authority::Full, Authority::Own] {
            let sent = capture_trading_commands();
            let (cache, target) = cache_with_position(STRATEGY_ID);
            let mut clx = Clx::new(cache);
            registry(&clx.commands)
                .recovery
                .insert("SIM-001".into(), (State::CatchingUp, true));
            let mut run = clx.start("last", LONG);
            run.accounts[0].authority = authority;
            run.accounts[0].since -= LONG;
            assert!(!clx_step(&mut run, &clx.env(LONG)));
            let first = match &sent.borrow()[0] {
                TradingCommand::SubmitOrder(c) => c.client_order_id,
                other => panic!("expected close: {other:?}"),
            };
            let first_child = clx.plans().last().unwrap().child_command_id.clone();
            if scenario == "reopened" {
                fill_intent_test_close(&clx, first, &target);
                registry(&clx.commands)
                    .orders
                    .get_mut(first.as_str())
                    .unwrap()
                    .closed = true;
                assert!(!clx_step(&mut run, &clx.env(LONG)));
            }
            if scenario != "partial" {
                let mut cache = clx.cache.borrow_mut();
                let mut position = cache
                    .position(&PositionId::from(target.as_str()))
                    .unwrap()
                    .clone();
                let fill = nautilus_model::events::OrderFilled::new(
                    TraderId::from("TICKBREW-001"),
                    StrategyId::from(STRATEGY_ID),
                    position.instrument_id,
                    ClientOrderId::from("add"),
                    nautilus_model::identifiers::VenueOrderId::from("add"),
                    position.account_id,
                    nautilus_model::identifiers::TradeId::from("add"),
                    OrderSide::Buy,
                    nautilus_model::enums::OrderType::Market,
                    Quantity::from("2"),
                    Price::from("100.00"),
                    currency("USD").unwrap(),
                    nautilus_model::enums::LiquiditySide::Taker,
                    UUID4::new(),
                    (if scenario == "reopened" { 40u64 } else { 20u64 }).into(),
                    (if scenario == "reopened" { 40u64 } else { 20u64 }).into(),
                    false,
                    Some(position.id),
                    None,
                    None,
                );
                position.apply(&fill);
                cache.update_position(&position).unwrap();
            }
            registry(&clx.commands)
                .recovery
                .insert("SIM-001".into(), (State::Current, true));
            if scenario == "reopened" {
                run.accounts[0].since -= LONG;
                assert!(clx_step(&mut run, &clx.env(LONG)));
                assert_eq!(sent.borrow().len(), 1);
                let results: Vec<_> = std::iter::from_fn(|| clx.rx.try_recv().ok())
                    .filter_map(|m| match m {
                        EngineMessage::ClxSummary { results, .. } => Some(results),
                        _ => None,
                    })
                    .flatten()
                    .collect();
                assert!(results.iter().all(|r| r.outcome != ClxOutcome::Closed));
                continue;
            }
            // Recovery ends while the original close is still in flight.
            assert!(!clx_step(&mut run, &clx.env(LONG)));
            assert_eq!(sent.borrow().len(), 1);
            if scenario == "partial" {
                fill_intent_test_close_quantity(&clx, first, &target, Quantity::from("1"));
                // An IOC close may end canceled after a partial execution.
                clx.cache
                    .borrow_mut()
                    .update_order(&OrderEventAny::Canceled(
                        nautilus_model::events::OrderCanceled::new(
                            TraderId::from("TICKBREW-001"),
                            StrategyId::from(STRATEGY_ID),
                            instrument_id("SYN", "SIM1"),
                            first,
                            UUID4::new(),
                            31u64.into(),
                            31u64.into(),
                            false,
                            None,
                            None,
                            None,
                        ),
                    ))
                    .unwrap();
            } else if scenario != "unanswered" {
                fill_intent_test_close(&clx, first, &target);
            }
            if scenario != "unanswered" {
                registry(&clx.commands)
                    .orders
                    .get_mut(first.as_str())
                    .unwrap()
                    .closed = true;
            }
            if matches!(scenario, "expired" | "unanswered") {
                run.accounts[0].since -= LONG;
                assert!(clx_step(&mut run, &clx.env(LONG)));
                assert_eq!(sent.borrow().len(), 1);
                let results: Vec<_> = std::iter::from_fn(|| clx.rx.try_recv().ok())
                    .filter_map(|m| match m {
                        EngineMessage::ClxSummary { results, .. } => Some(results),
                        _ => None,
                    })
                    .flatten()
                    .collect();
                assert!(!results.is_empty());
                assert!(results.iter().all(|r| r.outcome != ClxOutcome::Closed));
                if scenario == "unanswered" {
                    assert_eq!(results[0].outcome, ClxOutcome::Unknown);
                }
                continue;
            }
            assert!(
                !clx_step(&mut run, &clx.env(LONG)),
                "{authority:?}/{scenario}: remaining volume needs a new action"
            );
            assert_eq!(sent.borrow().len(), 2, "{authority:?}/{scenario}");
            let plans = clx.plans();
            assert_eq!(plans.len(), 1);
            assert_ne!(plans[0].child_command_id, first_child);
            let second = match &sent.borrow()[1] {
                TradingCommand::SubmitOrder(c) => c.client_order_id,
                _ => panic!("expected remainder close"),
            };
            assert_eq!(
                clx.cache.borrow().order(&second).unwrap().quantity(),
                Quantity::from(if scenario == "partial" { "1" } else { "2" })
            );
            fill_intent_test_close(&clx, second, &target);
            registry(&clx.commands)
                .orders
                .get_mut(second.as_str())
                .unwrap()
                .closed = true;
            assert!(clx_step(&mut run, &clx.env(LONG)));
            let results: Vec<_> = std::iter::from_fn(|| clx.rx.try_recv().ok())
                .filter_map(|m| match m {
                    EngineMessage::ClxSummary { results, .. } => Some(results),
                    _ => None,
                })
                .flatten()
                .collect();
            assert_eq!(results.len(), 2);
            assert_eq!(results[0].outcome, ClxOutcome::Rejected);
            assert_eq!(results[1].outcome, ClxOutcome::Closed);
            assert_eq!(sent.borrow().len(), 2);
        }
    }

    // ---- panic close and catch-up: the correction batch of T11b -------------------------------------

    use tickbrew_ctrader_adapter::AccountLinkState as LinkState;

    fn set_link(clx: &Clx, account: &str, state: LinkState, online: bool) {
        registry(&clx.commands)
            .recovery
            .insert(account.into(), (state, online));
    }

    fn second_account() -> AccountDef {
        AccountDef {
            name: "SIM-002".into(),
            venue: "SIM2".into(),
            ..dev_account()
        }
    }

    /// Applies a venue fill to a position in the cache, as a catch-up does.
    fn venue_fill(clx: &Clx, target: &str, side: OrderSide, quantity: &str, ts: u64) {
        let id = PositionId::from(target);
        let mut position = clx.cache.borrow().position(&id).unwrap().clone();
        let fill = nautilus_model::events::OrderFilled::new(
            TraderId::from("TICKBREW-001"),
            position.strategy_id,
            position.instrument_id,
            ClientOrderId::from(format!("venue-{ts}").as_str()),
            nautilus_model::identifiers::VenueOrderId::from(format!("venue-{ts}").as_str()),
            position.account_id,
            nautilus_model::identifiers::TradeId::from(format!("venue-{ts}").as_str()),
            side,
            nautilus_model::enums::OrderType::Market,
            Quantity::from(quantity),
            Price::from("100.00"),
            currency("USD").unwrap(),
            nautilus_model::enums::LiquiditySide::Taker,
            UUID4::new(),
            ts.into(),
            ts.into(),
            false,
            Some(id),
            None,
            None,
        );
        position.apply(&fill);
        clx.cache.borrow_mut().update_position(&position).unwrap();
    }

    fn sent_closes(sent: &RefCell<Vec<TradingCommand>>) -> Vec<ClientOrderId> {
        sent.borrow()
            .iter()
            .filter_map(|c| match c {
                TradingCommand::SubmitOrder(c) => Some(c.client_order_id),
                _ => None,
            })
            .collect()
    }

    /// The venue refuses a close, and the registry learns that it ended.
    fn refuse_sent_close(clx: &Clx, id: ClientOrderId) {
        deny_intent_close(clx, id);
        registry(&clx.commands)
            .orders
            .get_mut(id.as_str())
            .unwrap()
            .closed = true;
    }

    fn own_settings(
        authority: Authority,
    ) -> std::collections::BTreeMap<String, tickbrew_proto::AccountSettings> {
        [(
            "SIM-001".into(),
            tickbrew_proto::AccountSettings {
                authority,
                ..Default::default()
            },
        )]
        .into()
    }

    /// Every result and the `incomplete_accounts` of the `clx_summary` lines sent.
    fn summary(clx: &mut Clx) -> (Vec<serde_json::Value>, serde_json::Value) {
        let mut results = Vec::new();
        let mut incomplete = serde_json::Value::Null;
        while let Ok(message) = clx.rx.try_recv() {
            if matches!(message, EngineMessage::ClxSummary { .. }) {
                let wire = serde_json::to_value(message).unwrap();
                results.extend(wire["results"].as_array().unwrap().clone());
                incomplete = wire["incomplete_accounts"].clone();
            }
        }
        (results, incomplete)
    }

    #[test]
    fn clx_lists_an_account_whose_own_part_ended_unchecked_though_current_at_the_end() {
        for (state, reason) in [
            (LinkState::Incomplete, "reconciliation incomplete"),
            (LinkState::CatchingUp, "catching up after a lost link"),
        ] {
            let mut clx = Clx::new(Rc::new(RefCell::new(
                nautilus_common::cache::Cache::default(),
            )));
            set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
            set_link(&clx, "SIM-002", state, true);
            let mut run = clx_start(
                &PanicSpec {
                    expires_at: None,
                    command_id: "two".into(),
                    accounts: vec![dev_account(), second_account()],
                    commands: Arc::clone(&clx.commands),
                },
                &clx.env(LONG),
            );
            // The second account's own part ends while it is unchecked (at once, or by its deadlines).
            assert!(!clx_step(&mut run, &clx.env(LONG)));
            run.accounts[1].since -= LONG;
            assert!(!clx_step(&mut run, &clx.env(LONG)));
            run.accounts[1].since -= LONG;
            assert!(!clx_step(&mut run, &clx.env(LONG)));
            assert_eq!(run.accounts[1].phase, ClxPhase::Done, "{state:?}");
            set_link(&clx, "SIM-001", LinkState::Current, true);
            set_link(&clx, "SIM-002", LinkState::Current, true);
            assert!(!clx_step(&mut run, &clx.env(LONG)));
            assert!(clx_step(&mut run, &clx.env(LONG)));
            assert_eq!(
                summary(&mut clx).1,
                serde_json::json!([{"account":"SIM-002", "reason":reason}])
            );
        }
    }

    #[test]
    fn clx_lists_an_account_with_its_link_down_whatever_its_state_says() {
        for (state, reason) in [
            (LinkState::Current, "catching up after a lost link"),
            (LinkState::CatchingUp, "catching up after a lost link"),
            (LinkState::Incomplete, "reconciliation incomplete"),
        ] {
            let mut clx = Clx::new(Rc::new(RefCell::new(
                nautilus_common::cache::Cache::default(),
            )));
            set_link(&clx, "SIM-001", state, false);
            // The second account has no link (simulated): it is never listed.
            let mut run = clx_start(
                &PanicSpec {
                    expires_at: None,
                    command_id: "down".into(),
                    accounts: vec![dev_account(), second_account()],
                    commands: Arc::clone(&clx.commands),
                },
                &clx.env(LONG),
            );
            assert!(!clx_step(&mut run, &clx.env(LONG)));
            assert!(clx_step(&mut run, &clx.env(LONG)));
            assert_eq!(
                summary(&mut clx).1,
                serde_json::json!([{"account":"SIM-001", "reason":reason}]),
                "{state:?}"
            );
        }
    }

    #[test]
    fn clx_reopened_after_settling_closed_gets_a_close_after_the_catch_up() {
        let sent = capture_trading_commands();
        let (cache, target) = cache_with_position(STRATEGY_ID);
        let clx = Clx::new(cache);
        set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
        let mut run = clx.start("reopen", LONG);
        venue_fill(&clx, &target, OrderSide::Sell, "2", 10);
        run.accounts[0].since -= LONG;
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert!(sent.borrow().is_empty());
        assert!(matches!(
            run.accounts[0].acts[0].result,
            Some((ClxOutcome::Closed, _))
        ));
        venue_fill(&clx, &target, OrderSide::Buy, "2", 20);
        set_link(&clx, "SIM-001", LinkState::Current, true);
        for _ in 0..5 {
            assert!(!clx_step(&mut run, &clx.env(LONG)));
        }
        assert_eq!(sent_closes(&sent).len(), 1);
    }

    #[test]
    fn clx_after_the_catch_up_one_new_close_then_only_a_change_asks_for_another() {
        let sent = capture_trading_commands();
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let clx = Clx::new(cache);
        set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
        let mut run = clx.start("again", LONG);
        run.accounts[0].since -= LONG;
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        refuse_sent_close(&clx, sent_closes(&sent)[0]);
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        set_link(&clx, "SIM-001", LinkState::Current, true);
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert_eq!(
            sent_closes(&sent).len(),
            2,
            "rejected before the catch-up ended"
        );
        // A close without an answer is never repeated, not even after another catch-up.
        for state in [LinkState::CatchingUp, LinkState::Current] {
            set_link(&clx, "SIM-001", state, true);
            clx_step(&mut run, &clx.env(LONG));
            assert_eq!(sent_closes(&sent).len(), 2);
        }
        // That catch-up ended with the close in flight: the position is still owed its close.
        refuse_sent_close(&clx, sent_closes(&sent)[1]);
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert_eq!(sent_closes(&sent).len(), 3);
        refuse_sent_close(&clx, sent_closes(&sent)[2]);
        assert!(clx_step(&mut run, &clx.env(LONG)));
        assert_eq!(sent_closes(&sent).len(), 3);
    }

    #[test]
    fn clx_a_venue_that_keeps_rejecting_is_asked_once_per_catch_up_or_change() {
        let sent = capture_trading_commands();
        let (cache, target) = cache_with_position(STRATEGY_ID);
        // Another position whose close stays unanswered keeps the close phase open.
        let clx = Clx::new(cache);
        clx_test_position(&clx, "unanswered", Owner::Tickbrew, &dev_account());
        set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
        let mut run = clx.start("reject", LONG);
        run.accounts[0].since -= LONG;
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        let close_of_target =
            |sent: &RefCell<Vec<TradingCommand>>| -> Vec<(ClientOrderId, OrderSide)> {
                sent.borrow()
                    .iter()
                    .filter_map(|c| match c {
                        TradingCommand::SubmitOrder(c)
                            if c.position_id.is_some_and(|p| p.as_str() == target) =>
                        {
                            Some((c.client_order_id, c.order_init.order_side))
                        }
                        _ => None,
                    })
                    .collect()
            };
        let settle = |run: &mut ClxRun, count: usize| {
            refuse_sent_close(&clx, close_of_target(&sent)[count - 1].0);
            for _ in 0..10 {
                assert!(!clx_step(run, &clx.env(LONG)));
            }
            assert_eq!(close_of_target(&sent).len(), count);
        };
        assert_eq!(close_of_target(&sent).len(), 1);
        refuse_sent_close(&clx, close_of_target(&sent)[0].0);
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        set_link(&clx, "SIM-001", LinkState::Current, true);
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert_eq!(close_of_target(&sent).len(), 2);
        settle(&mut run, 2);
        // A second catch-up during the same panic close counts again.
        set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        set_link(&clx, "SIM-001", LinkState::Current, true);
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert_eq!(close_of_target(&sent).len(), 3);
        settle(&mut run, 3);
        // The position flips its side with the same volume.
        venue_fill(&clx, &target, OrderSide::Sell, "4", 30);
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert_eq!(close_of_target(&sent).len(), 4);
        assert_eq!(close_of_target(&sent)[3].1, OrderSide::Buy);
        settle(&mut run, 4);
    }

    #[test]
    fn clx_a_flipped_position_gets_a_close_of_its_new_side_after_the_catch_up() {
        let sent = capture_trading_commands();
        let (cache, target) = cache_with_position(STRATEGY_ID);
        let clx = Clx::new(cache);
        set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
        let mut run = clx.start("flip", LONG);
        run.accounts[0].since -= LONG;
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        refuse_sent_close(&clx, sent_closes(&sent)[0]);
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        venue_fill(&clx, &target, OrderSide::Sell, "4", 30);
        set_link(&clx, "SIM-001", LinkState::Current, true);
        clx_step(&mut run, &clx.env(LONG));
        let closes = sent_closes(&sent);
        assert_eq!(closes.len(), 2);
        assert_eq!(
            clx.cache.borrow().order(&closes[1]).unwrap().order_side(),
            OrderSide::Buy
        );
        // That close fills in part and the venue adds as much: the same side and volume, asked once more.
        fill_intent_test_close_quantity(&clx, closes[1], &target, Quantity::from("1"));
        venue_fill(&clx, &target, OrderSide::Sell, "1", 40);
        let filled = clx.cache.borrow().order_owned(&closes[1]).unwrap();
        clx.cache
            .borrow_mut()
            .update_order(&OrderEventAny::Canceled(
                nautilus_model::events::OrderCanceled::new(
                    filled.trader_id(),
                    filled.strategy_id(),
                    filled.instrument_id(),
                    closes[1],
                    UUID4::new(),
                    41u64.into(),
                    41u64.into(),
                    false,
                    None,
                    None,
                    None,
                ),
            ))
            .unwrap();
        registry(&clx.commands)
            .orders
            .get_mut(closes[1].as_str())
            .unwrap()
            .closed = true;
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        let closes = sent_closes(&sent);
        assert_eq!(closes.len(), 3);
        assert_eq!(
            clx.cache.borrow().order(&closes[2]).unwrap().quantity(),
            Quantity::from("2")
        );
    }

    #[test]
    fn clx_a_recovered_label_makes_an_unknown_position_get_its_close() {
        for found in [Owner::Tickbrew, Owner::External, Owner::Unknown] {
            let sent = capture_trading_commands();
            let (cache, target) = cache_with_position("EXTERNAL");
            let mut clx = Clx::new(cache);
            let key = ("SIM-001".to_string(), target.clone(), 1u64);
            registry(&clx.commands)
                .ownership
                .decided
                .insert(key.clone(), Owner::Unknown);
            set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
            let settings = own_settings(Authority::Own);
            let mut env = clx.env(LONG);
            env.settings = Some(&settings);
            let mut run = clx_start(
                &PanicSpec {
                    expires_at: None,
                    command_id: "label".into(),
                    accounts: vec![dev_account()],
                    commands: Arc::clone(&clx.commands),
                },
                &env,
            );
            assert!(!clx_step(&mut run, &env));
            assert!(sent.borrow().is_empty());
            registry(&clx.commands).ownership.decided.insert(key, found);
            set_link(&clx, "SIM-001", LinkState::Current, true);
            for _ in 0..5 {
                if clx_step(&mut run, &env) {
                    break;
                }
            }
            let expected = usize::from(found == Owner::Tickbrew);
            assert_eq!(sent_closes(&sent).len(), expected, "{found:?}");
            assert_eq!(run.accounts[0].acts.len(), 1 + expected, "{found:?}");
            let _ = summary(&mut clx);
        }
    }

    #[test]
    fn clx_two_runs_join_the_new_close_after_catch_up() {
        for client in [false, true] {
            for filled in [true, false] {
                let sent = capture_trading_commands();
                let (cache, target) = cache_with_position(STRATEGY_ID);
                let mut clx = Clx::new(cache);
                if client {
                    registry(&clx.commands).orders.insert(
                        "client-close".into(),
                        open_close_record(&target, "client-command"),
                    );
                }
                set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
                let mut one = clx.start("one", LONG);
                let mut two = clx.start("two", LONG);
                one.accounts[0].since -= LONG;
                two.accounts[0].since -= LONG;
                assert!(!clx_step(&mut one, &clx.env(LONG)));
                assert!(!clx_step(&mut two, &clx.env(LONG)));
                assert_eq!(sent_closes(&sent).len(), usize::from(!client));
                if client {
                    registry(&clx.commands).orders.remove("client-close");
                } else {
                    refuse_sent_close(&clx, sent_closes(&sent)[0]);
                }
                assert!(!clx_step(&mut one, &clx.env(LONG)));
                assert!(!clx_step(&mut two, &clx.env(LONG)));
                clx.plans();
                set_link(&clx, "SIM-001", LinkState::Current, true);
                assert!(!clx_step(&mut one, &clx.env(LONG)));
                assert!(!clx_step(&mut two, &clx.env(LONG)), "the adopter must wait");
                let closes = sent_closes(&sent);
                assert_eq!(closes.len(), 1 + usize::from(!client));
                let c2 = *closes.last().unwrap();
                let command = registry(&clx.commands).orders[c2.as_str()]
                    .command_id
                    .clone();
                let plans = clx.plans();
                assert_eq!(plans.len(), 2);
                assert!(plans.iter().all(|a| a.child_command_id == command));
                assert_eq!(two.accounts[0].phase, ClxPhase::Close);
                if filled {
                    fill_intent_test_close(&clx, c2, &target);
                } else {
                    refuse_sent_close(&clx, c2);
                }
                let mut done = [false; 2];
                for _ in 0..10 {
                    for (i, run) in [&mut one, &mut two].into_iter().enumerate() {
                        if !done[i] {
                            done[i] = clx_step(run, &clx.env(LONG));
                        }
                        let open = registry(&clx.commands)
                            .orders
                            .values()
                            .filter(|o| !o.closed && o.closes_position.is_some())
                            .count();
                        assert!(open <= 1);
                    }
                    for id in sent_closes(&sent).into_iter().skip(closes.len()) {
                        if !registry(&clx.commands).orders[id.as_str()].closed {
                            refuse_sent_close(&clx, id);
                        }
                    }
                }
                assert_eq!(done, [true, true]);
                assert_eq!(sent_closes(&sent).len(), closes.len());
                let mut summaries = HashMap::new();
                while let Ok(message) = clx.rx.try_recv() {
                    if let EngineMessage::ClxSummary { .. } = message {
                        let wire = serde_json::to_value(message).unwrap();
                        assert!(wire["incomplete_accounts"].is_null());
                        let id = wire["command_id"].as_str().unwrap().to_string();
                        assert!(summaries.insert(id, wire).is_none());
                    }
                }
                assert_eq!(summaries.len(), 2);
                for run in ["one", "two"] {
                    let results = summaries[run]["results"].as_array().unwrap();
                    assert_eq!(results.len(), 2);
                    assert_eq!(results[0]["outcome"], "rejected");
                    let c2_result = results
                        .iter()
                        .find(|r| r["action"]["child_command_id"] == command)
                        .unwrap();
                    assert_eq!(
                        c2_result["outcome"],
                        if filled { "closed" } else { "rejected" }
                    );
                    assert_eq!(
                        results.last().unwrap()["outcome"],
                        if filled { "closed" } else { "rejected" }
                    );
                }
                assert_eq!(
                    clx.cache
                        .borrow()
                        .position(&PositionId::from(target.as_str()))
                        .unwrap()
                        .is_closed(),
                    filled
                );
            }
        }
    }

    #[test]
    fn clx_two_runs_after_catch_up_send_one_close_on_volume_change_after_refusal() {
        let sent = capture_trading_commands();
        let (cache, target) = cache_with_position(STRATEGY_ID);
        let clx = Clx::new(cache);
        // Another position whose close stays unanswered keeps both runs in the close phase.
        clx_test_position(&clx, "unanswered", Owner::Tickbrew, &dev_account());
        let closes_of_target =
            |sent: &RefCell<Vec<TradingCommand>>| -> Vec<(ClientOrderId, Quantity)> {
                sent.borrow()
                    .iter()
                    .filter_map(|c| match c {
                        TradingCommand::SubmitOrder(c)
                            if c.position_id.is_some_and(|p| p.as_str() == target) =>
                        {
                            Some((c.client_order_id, c.order_init.quantity))
                        }
                        _ => None,
                    })
                    .collect()
            };
        set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
        let mut one = clx.start("one", LONG);
        let mut two = clx.start("two", LONG);
        one.accounts[0].since -= LONG;
        two.accounts[0].since -= LONG;
        assert!(!clx_step(&mut one, &clx.env(LONG)));
        assert!(!clx_step(&mut two, &clx.env(LONG)));
        assert_eq!(closes_of_target(&sent).len(), 1);
        refuse_sent_close(&clx, closes_of_target(&sent)[0].0);
        assert!(!clx_step(&mut one, &clx.env(LONG)));
        assert!(!clx_step(&mut two, &clx.env(LONG)));
        set_link(&clx, "SIM-001", LinkState::Current, true);
        assert!(!clx_step(&mut one, &clx.env(LONG)));
        assert!(!clx_step(&mut two, &clx.env(LONG)));
        assert_eq!(closes_of_target(&sent).len(), 2);
        let c2 = closes_of_target(&sent)[1].0;
        refuse_sent_close(&clx, c2);
        for _ in 0..5 {
            assert!(!clx_step(&mut one, &clx.env(LONG)));
            assert!(!clx_step(&mut two, &clx.env(LONG)));
            assert_eq!(one.accounts[0].phase, ClxPhase::Close);
            assert_eq!(two.accounts[0].phase, ClxPhase::Close);
        }
        assert_eq!(closes_of_target(&sent).len(), 2);
        // The position grows while both runs are still in the close phase: one close in total, not two.
        venue_fill(&clx, &target, OrderSide::Buy, "1", 30);
        for _ in 0..5 {
            assert!(!clx_step(&mut one, &clx.env(LONG)));
            assert!(!clx_step(&mut two, &clx.env(LONG)));
            let open_for_target = registry(&clx.commands)
                .orders
                .values()
                .filter(|o| !o.closed && o.closes_position.as_deref() == Some(target.as_str()))
                .count();
            assert!(open_for_target <= 1);
        }
        let target_closes = closes_of_target(&sent);
        assert_eq!(target_closes.len(), 3);
        assert_eq!(target_closes[2].1, Quantity::from("3"));
        let c3_command = registry(&clx.commands).orders[target_closes[2].0.as_str()]
            .command_id
            .clone();
        assert_eq!(
            two.accounts[0]
                .acts
                .iter()
                .rev()
                .find(|a| a.action.target == ClxTarget::Position && a.action.target_id == target)
                .unwrap()
                .action
                .child_command_id,
            c3_command
        );
        // Refusing that third close also sends nothing more from either run.
        refuse_sent_close(&clx, target_closes[2].0);
        for _ in 0..5 {
            assert!(!clx_step(&mut one, &clx.env(LONG)));
            assert!(!clx_step(&mut two, &clx.env(LONG)));
        }
        assert_eq!(closes_of_target(&sent).len(), 3);
    }

    #[test]
    fn clx_adopted_client_close_refused_by_venue_after_catch_up_gets_exactly_one_close() {
        let sent = capture_trading_commands();
        let (cache, target) = cache_with_position(STRATEGY_ID);
        let mut clx = Clx::new(cache);
        set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
        let mut run = clx.start("client-after", LONG);
        run.accounts[0].since -= LONG;
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert_eq!(sent_closes(&sent).len(), 1);
        refuse_sent_close(&clx, sent_closes(&sent)[0]);
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        set_link(&clx, "SIM-001", LinkState::Current, true);
        // A client's close (even with a command_id shaped like a panic close's) is in flight after the catch-up.
        registry(&clx.commands).orders.insert(
            "client-after-close".into(),
            open_close_record(&target, "other.2"),
        );
        start_close(
            &CloseSpec {
                expires_at: None,
                command_id: "other.2".into(),
                client_order_id: "client-after-close".into(),
                account: dev_account(),
                position_id: target.clone(),
                commands: Arc::clone(&clx.commands),
            },
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            false,
            false,
        )
        .unwrap();
        assert_eq!(sent_closes(&sent).len(), 2);
        // The panic close adopts the client's close after the catch-up and sends nothing yet.
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert_eq!(sent_closes(&sent).len(), 2);
        // The venue refuses the client's close: the panic close sends exactly one close of its own.
        refuse_sent_close(&clx, ClientOrderId::from("client-after-close"));
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        let closes = sent_closes(&sent);
        assert_eq!(closes.len(), 3);
        // If the venue also refuses the panic close's own close, no second close is sent.
        refuse_sent_close(&clx, closes[2]);
        let mut done = false;
        for _ in 0..10 {
            if !done {
                done = clx_step(&mut run, &clx.env(LONG));
            }
        }
        assert!(done);
        assert_eq!(sent_closes(&sent).len(), 3);
        let (results, incomplete) = summary(&mut clx);
        assert!(incomplete.is_null());
        assert_eq!(results.len(), 3);
        assert_eq!(results[0]["outcome"], "rejected");
        assert_eq!(results[1]["action"]["child_command_id"], "other.2");
        assert_eq!(results[1]["outcome"], "rejected");
        assert_eq!(results[2]["outcome"], "rejected");
        assert_ne!(results[2]["action"]["child_command_id"], "other.2");
    }

    #[test]
    fn clx_two_runs_entering_close_after_catch_up_send_one_close_when_refused() {
        // Both runs wait in the cancel phase until the catch-up ends, then enter the close phase.
        let sent = capture_trading_commands();
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let mut clx = Clx::new(cache);
        set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
        let mut one = clx.start("one", LONG);
        let mut two = clx.start("two", LONG);
        assert!(!clx_step(&mut one, &clx.env(LONG)));
        assert!(!clx_step(&mut two, &clx.env(LONG)));
        assert!(sent_closes(&sent).is_empty());
        set_link(&clx, "SIM-001", LinkState::Current, true);
        assert!(!clx_step(&mut one, &clx.env(LONG)));
        assert!(!clx_step(&mut two, &clx.env(LONG)));
        let closes = sent_closes(&sent);
        assert_eq!(closes.len(), 1);
        refuse_sent_close(&clx, closes[0]);
        let mut done = [false; 2];
        for _ in 0..10 {
            for (i, run) in [&mut one, &mut two].into_iter().enumerate() {
                if !done[i] {
                    done[i] = clx_step(run, &clx.env(LONG));
                }
            }
            for id in sent_closes(&sent).into_iter().skip(closes.len()) {
                if !registry(&clx.commands).orders[id.as_str()].closed {
                    refuse_sent_close(&clx, id);
                }
            }
        }
        assert_eq!(done, [true, true]);
        assert_eq!(sent_closes(&sent).len(), 1);
        let _ = summary(&mut clx);

        // Contrast: a panic close sent before the catch-up and adopted when entering the close phase
        // after the catch-up still gets exactly one new close when refused.
        let sent = capture_trading_commands();
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let clx = Clx::new(cache);
        let mut first = clx.start("first", LONG);
        assert!(!clx_step(&mut first, &clx.env(LONG)));
        assert_eq!(sent_closes(&sent).len(), 1);
        set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
        let mut second = clx.start("second", LONG);
        assert!(!clx_step(&mut second, &clx.env(LONG)));
        set_link(&clx, "SIM-001", LinkState::Current, true);
        assert!(!clx_step(&mut second, &clx.env(LONG)));
        assert_eq!(sent_closes(&sent).len(), 1);
        refuse_sent_close(&clx, sent_closes(&sent)[0]);
        for _ in 0..5 {
            clx_step(&mut second, &clx.env(LONG));
        }
        assert_eq!(sent_closes(&sent).len(), 2);
    }

    #[test]
    fn clx_first_plan_after_catch_up_adopting_pre_catch_up_close_gets_new_close() {
        let sent = capture_trading_commands();
        let def = EngineConfig::dev().instruments[0].clone();
        let instrument = build_instrument(&def, "SIM1").unwrap();
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        cache
            .borrow_mut()
            .add_instrument(instrument.clone())
            .unwrap();
        let mut clx = Clx::new(cache);
        set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
        // Run B starts during the catch-up before P exists, so B plans P for the first time after catch-up.
        let mut b = clx.start("b", LONG);
        assert!(b.accounts[0].acts.is_empty());
        // Position P opens during the catch-up.
        let target = "SYN.SIM1-EXT-1".to_string();
        let fill = nautilus_model::events::OrderFilled::new(
            TraderId::from("TICKBREW-001"),
            StrategyId::from(STRATEGY_ID),
            instrument.id(),
            ClientOrderId::from("X-1"),
            nautilus_model::identifiers::VenueOrderId::from("V-1"),
            AccountId::from("SIM1-001"),
            nautilus_model::identifiers::TradeId::from("T-1"),
            OrderSide::Buy,
            nautilus_model::enums::OrderType::Market,
            Quantity::from("2"),
            Price::from("100.00"),
            currency("USD").unwrap(),
            nautilus_model::enums::LiquiditySide::Taker,
            UUID4::new(),
            UnixNanos::from(1u64),
            UnixNanos::from(1u64),
            false,
            Some(PositionId::from(target.as_str())),
            None,
            None,
        );
        let position = nautilus_model::position::Position::new(&instrument, fill);
        clx.cache
            .borrow_mut()
            .add_position(&position, OmsType::Hedging)
            .unwrap();
        // Run A sees P and sends C1 before the catch-up ends.
        let mut a = clx.start("a", LONG);
        a.accounts[0].since -= LONG;
        assert!(!clx_step(&mut a, &clx.env(LONG)));
        assert_eq!(sent_closes(&sent).len(), 1);
        let c1 = sent_closes(&sent)[0];
        // Catch-up ends; B enters the close phase, plans P for the first time, and adopts C1.
        set_link(&clx, "SIM-001", LinkState::Current, true);
        assert!(!clx_step(&mut b, &clx.env(LONG)));
        assert_eq!(sent_closes(&sent).len(), 1);
        assert_eq!(b.accounts[0].phase, ClxPhase::Close);
        // A passes its close deadline and finishes (`unknown`) before C1 is refused.
        a.accounts[0].since -= LONG;
        assert!(clx_step(&mut a, &clx.env(LONG)));
        // C1 is refused: B must send one new close (C2).
        refuse_sent_close(&clx, c1);
        assert!(!clx_step(&mut b, &clx.env(LONG)));
        let closes = sent_closes(&sent);
        assert_eq!(closes.len(), 2);
        let c2 = closes[1];
        // Refusing C2 sends no further close.
        refuse_sent_close(&clx, c2);
        let mut b_done = false;
        for _ in 0..5 {
            if !b_done {
                b_done = clx_step(&mut b, &clx.env(LONG));
            }
        }
        assert!(b_done);
        assert_eq!(sent_closes(&sent).len(), 2);
        let mut summaries = HashMap::new();
        while let Ok(message) = clx.rx.try_recv() {
            if let EngineMessage::ClxSummary { .. } = message {
                let wire = serde_json::to_value(message).unwrap();
                let id = wire["command_id"].as_str().unwrap().to_string();
                assert!(summaries.insert(id, wire).is_none());
            }
        }
        assert_eq!(summaries.len(), 2);
        let a_results = summaries["a"]["results"].as_array().unwrap();
        assert_eq!(a_results.last().unwrap()["outcome"], "unknown");
        let b_results = summaries["b"]["results"].as_array().unwrap();
        assert_eq!(b_results.len(), 2);
        assert_eq!(b_results[0]["outcome"], "rejected");
        assert_eq!(b_results.last().unwrap()["outcome"], "rejected");
        assert_ne!(
            b_results[0]["action"]["child_command_id"],
            b_results[1]["action"]["child_command_id"]
        );
        for results in [a_results, b_results] {
            assert!(results.iter().all(|r| r["outcome"] != "closed"));
        }
        assert!(
            !clx.cache
                .borrow()
                .position(&PositionId::from(target.as_str()))
                .unwrap()
                .is_closed()
        );
    }

    #[test]
    fn clx_adopted_post_catch_up_close_refused_after_volume_change_gets_new_close() {
        let sent = capture_trading_commands();
        let def = EngineConfig::dev().instruments[0].clone();
        let instrument = build_instrument(&def, "SIM1").unwrap();
        let target = "SYN.SIM1-EXT-1".to_string();
        let fill = nautilus_model::events::OrderFilled::new(
            TraderId::from("TICKBREW-001"),
            StrategyId::from(STRATEGY_ID),
            instrument.id(),
            ClientOrderId::from("X-1"),
            nautilus_model::identifiers::VenueOrderId::from("V-1"),
            AccountId::from("SIM1-001"),
            nautilus_model::identifiers::TradeId::from("T-1"),
            OrderSide::Buy,
            nautilus_model::enums::OrderType::Market,
            Quantity::from("1"),
            Price::from("100.00"),
            currency("USD").unwrap(),
            nautilus_model::enums::LiquiditySide::Taker,
            UUID4::new(),
            UnixNanos::from(1u64),
            UnixNanos::from(1u64),
            false,
            Some(PositionId::from(target.as_str())),
            None,
            None,
        );
        let position = nautilus_model::position::Position::new(&instrument, fill);
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        cache.borrow_mut().add_instrument(instrument).unwrap();
        cache
            .borrow_mut()
            .add_position(&position, OmsType::Hedging)
            .unwrap();
        add_limit(&cache, "resting", STRATEGY_ID);
        accepted(&cache, "resting");
        let mut clx = Clx::new(cache);
        let closes_of_target =
            |sent: &RefCell<Vec<TradingCommand>>| -> Vec<(ClientOrderId, Quantity)> {
                sent.borrow()
                    .iter()
                    .filter_map(|c| match c {
                        TradingCommand::SubmitOrder(c)
                            if c.position_id.is_some_and(|p| p.as_str() == target) =>
                        {
                            Some((c.client_order_id, c.order_init.quantity))
                        }
                        _ => None,
                    })
                    .collect()
            };
        set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
        let mut a = clx.start("a", LONG);
        let mut b = clx.start("b", LONG);
        set_link(&clx, "SIM-001", LinkState::Current, true);
        // A exits the cancel phase and sends C2 after the catch-up for volume 1; B stays in cancel.
        a.accounts[0].since -= LONG;
        assert!(!clx_step(&mut a, &clx.env(LONG)));
        assert!(!clx_step(&mut b, &clx.env(LONG)));
        assert_eq!(b.accounts[0].phase, ClxPhase::Cancel);
        let closes = closes_of_target(&sent);
        assert_eq!(closes.len(), 1);
        assert_eq!(closes[0].1, Quantity::from("1"));
        let c2 = closes[0].0;
        // P grows from 1 to 2 before B enters the close phase and adopts C2.
        venue_fill(&clx, &target, OrderSide::Buy, "1", 30);
        b.accounts[0].since -= LONG;
        assert!(!clx_step(&mut b, &clx.env(LONG)));
        assert_eq!(b.accounts[0].phase, ClxPhase::Close);
        assert_eq!(closes_of_target(&sent).len(), 1);
        // A passes its close deadline and finishes (`unknown`) before C2 is refused.
        a.accounts[0].since -= LONG;
        assert!(clx_step(&mut a, &clx.env(LONG)));
        // C2 (sent for volume 1) is refused while P has volume 2: B must send a close for volume 2.
        refuse_sent_close(&clx, c2);
        assert!(!clx_step(&mut b, &clx.env(LONG)));
        let closes = closes_of_target(&sent);
        assert_eq!(closes.len(), 2);
        assert_eq!(closes[1].1, Quantity::from("2"));
        let c3 = closes[1].0;
        // Refusing C3 sends nothing further.
        refuse_sent_close(&clx, c3);
        let mut b_done = false;
        for _ in 0..5 {
            if !b_done {
                b_done = clx_step(&mut b, &clx.env(LONG));
            }
        }
        assert!(b_done);
        assert_eq!(closes_of_target(&sent).len(), 2);
        let mut summaries = HashMap::new();
        while let Ok(message) = clx.rx.try_recv() {
            if let EngineMessage::ClxSummary { .. } = message {
                let wire = serde_json::to_value(message).unwrap();
                let id = wire["command_id"].as_str().unwrap().to_string();
                assert!(summaries.insert(id, wire).is_none());
            }
        }
        assert_eq!(summaries.len(), 2);
        let pos_results = |id: &str| -> Vec<serde_json::Value> {
            summaries[id]["results"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|r| r["action"]["target"] == "position")
                .cloned()
                .collect()
        };
        let a_pos = pos_results("a");
        assert_eq!(a_pos.last().unwrap()["outcome"], "unknown");
        let b_pos = pos_results("b");
        assert_eq!(b_pos.len(), 2);
        assert_eq!(b_pos[0]["outcome"], "rejected");
        assert_eq!(b_pos.last().unwrap()["outcome"], "rejected");
        for results in [&a_pos, &b_pos] {
            assert!(results.iter().all(|r| r["outcome"] != "closed"));
        }
        assert!(
            !clx.cache
                .borrow()
                .position(&PositionId::from(target.as_str()))
                .unwrap()
                .is_closed()
        );
    }

    #[test]
    fn clx_run_entering_close_after_post_catch_up_refusal_sends_no_second_close() {
        let sent = capture_trading_commands();
        let (cache, target) = cache_with_position(STRATEGY_ID);
        add_limit(&cache, "resting", STRATEGY_ID);
        accepted(&cache, "resting");
        let mut clx = Clx::new(cache);
        set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
        let mut a = clx.start("a", LONG);
        let mut b = clx.start("b", LONG);
        set_link(&clx, "SIM-001", LinkState::Current, true);
        // A's cancel deadline passes while B stays in the cancel phase (cancel without an answer).
        a.accounts[0].since -= LONG;
        assert!(!clx_step(&mut a, &clx.env(LONG)));
        assert!(!clx_step(&mut b, &clx.env(LONG)));
        assert_eq!(b.accounts[0].phase, ClxPhase::Cancel);
        let closes = sent_closes(&sent);
        assert_eq!(closes.len(), 1);
        let c2 = closes[0];
        let c2_command = registry(&clx.commands).orders[c2.as_str()]
            .command_id
            .clone();
        // C2 is refused and A finishes while B is still in the cancel phase.
        refuse_sent_close(&clx, c2);
        clx.plans();
        assert!(clx_step(&mut a, &clx.env(LONG)));
        let mut summaries = HashMap::new();
        while let Ok(message) = clx.rx.try_recv() {
            if let EngineMessage::ClxSummary { .. } = message {
                let wire = serde_json::to_value(message).unwrap();
                let id = wire["command_id"].as_str().unwrap().to_string();
                assert!(summaries.insert(id, wire).is_none());
            }
        }
        assert!(!clx_step(&mut b, &clx.env(LONG)));
        assert_eq!(b.accounts[0].phase, ClxPhase::Cancel);
        // B enters the close phase: nothing is in flight, yet C2 was already refused after catch-up
        // for the same side and volume, so B adopts C2 and sends no C3.
        b.accounts[0].since -= LONG;
        assert!(!clx_step(&mut b, &clx.env(LONG)));
        assert_eq!(b.accounts[0].phase, ClxPhase::Close);
        assert_eq!(sent_closes(&sent).len(), 1);
        let adopted_plan = clx.plans();
        assert!(
            adopted_plan
                .iter()
                .any(|act| act.target == ClxTarget::Position && act.child_command_id == c2_command)
        );
        let mut b_done = false;
        for _ in 0..5 {
            if !b_done {
                b_done = clx_step(&mut b, &clx.env(LONG));
            }
        }
        assert!(b_done);
        assert_eq!(sent_closes(&sent).len(), 1);
        while let Ok(message) = clx.rx.try_recv() {
            if let EngineMessage::ClxSummary { .. } = message {
                let wire = serde_json::to_value(message).unwrap();
                let id = wire["command_id"].as_str().unwrap().to_string();
                assert!(summaries.insert(id, wire).is_none());
            }
        }
        assert_eq!(summaries.len(), 2);
        for id in ["a", "b"] {
            let pos: Vec<_> = summaries[id]["results"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|r| r["action"]["target"] == "position")
                .collect();
            assert_eq!(pos.len(), 1, "{id}");
            assert_eq!(pos[0]["action"]["child_command_id"], c2_command, "{id}");
            assert_eq!(pos[0]["outcome"], "rejected", "{id}");
            assert_eq!(pos[0]["reason"], "venue refused", "{id}");
            assert!(pos.iter().all(|r| r["outcome"] != "closed"));
        }
        assert!(
            !clx.cache
                .borrow()
                .position(&PositionId::from(target.as_str()))
                .unwrap()
                .is_closed()
        );
    }

    #[test]
    fn clx_three_runs_send_one_close_after_refusal_and_volume_change() {
        let sent = capture_trading_commands();
        let (cache, target) = cache_with_position(STRATEGY_ID);
        let mut clx = Clx::new(cache);
        // Another position whose close stays unanswered keeps all three runs in the close phase.
        clx_test_position(&clx, "unanswered", Owner::Tickbrew, &dev_account());
        let closes_of_target =
            |sent: &RefCell<Vec<TradingCommand>>| -> Vec<(ClientOrderId, Quantity)> {
                sent.borrow()
                    .iter()
                    .filter_map(|c| match c {
                        TradingCommand::SubmitOrder(c)
                            if c.position_id.is_some_and(|p| p.as_str() == target) =>
                        {
                            Some((c.client_order_id, c.order_init.quantity))
                        }
                        _ => None,
                    })
                    .collect()
            };
        set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
        let mut one = clx.start("one", LONG);
        let mut two = clx.start("two", LONG);
        let mut three = clx.start("three", LONG);
        one.accounts[0].since -= LONG;
        two.accounts[0].since -= LONG;
        three.accounts[0].since -= LONG;
        assert!(!clx_step(&mut one, &clx.env(LONG)));
        assert!(!clx_step(&mut two, &clx.env(LONG)));
        assert!(!clx_step(&mut three, &clx.env(LONG)));
        assert_eq!(closes_of_target(&sent).len(), 1);
        refuse_sent_close(&clx, closes_of_target(&sent)[0].0);
        assert!(!clx_step(&mut one, &clx.env(LONG)));
        assert!(!clx_step(&mut two, &clx.env(LONG)));
        assert!(!clx_step(&mut three, &clx.env(LONG)));
        set_link(&clx, "SIM-001", LinkState::Current, true);
        assert!(!clx_step(&mut one, &clx.env(LONG)));
        assert!(!clx_step(&mut two, &clx.env(LONG)));
        assert!(!clx_step(&mut three, &clx.env(LONG)));
        assert_eq!(closes_of_target(&sent).len(), 2);
        let c2 = closes_of_target(&sent)[1].0;
        refuse_sent_close(&clx, c2);
        for _ in 0..5 {
            assert!(!clx_step(&mut one, &clx.env(LONG)));
            assert!(!clx_step(&mut two, &clx.env(LONG)));
            assert!(!clx_step(&mut three, &clx.env(LONG)));
        }
        assert_eq!(closes_of_target(&sent).len(), 2);
        // Volume changes after C2 was refused: exactly one more close (C3) across all three runs.
        venue_fill(&clx, &target, OrderSide::Buy, "1", 30);
        for _ in 0..5 {
            assert!(!clx_step(&mut one, &clx.env(LONG)));
            assert!(!clx_step(&mut two, &clx.env(LONG)));
            assert!(!clx_step(&mut three, &clx.env(LONG)));
            let open_for_target = registry(&clx.commands)
                .orders
                .values()
                .filter(|o| !o.closed && o.closes_position.as_deref() == Some(target.as_str()))
                .count();
            assert!(open_for_target <= 1);
        }
        let target_closes = closes_of_target(&sent);
        assert_eq!(target_closes.len(), 3);
        assert_eq!(target_closes[2].1, Quantity::from("3"));
        let c3 = target_closes[2].0;
        let c3_command = registry(&clx.commands).orders[c3.as_str()]
            .command_id
            .clone();
        refuse_sent_close(&clx, c3);
        for _ in 0..5 {
            assert!(!clx_step(&mut one, &clx.env(LONG)));
            assert!(!clx_step(&mut two, &clx.env(LONG)));
            assert!(!clx_step(&mut three, &clx.env(LONG)));
        }
        assert_eq!(closes_of_target(&sent).len(), 3);
        // Close the helper position so all three runs finish and emit summaries.
        venue_fill(&clx, "unanswered", OrderSide::Sell, "2", 40);
        assert!(clx_step(&mut one, &clx.env(LONG)));
        assert!(clx_step(&mut two, &clx.env(LONG)));
        assert!(clx_step(&mut three, &clx.env(LONG)));
        assert_eq!(closes_of_target(&sent).len(), 3);
        let mut summaries = HashMap::new();
        while let Ok(message) = clx.rx.try_recv() {
            if let EngineMessage::ClxSummary { .. } = message {
                let wire = serde_json::to_value(message).unwrap();
                let id = wire["command_id"].as_str().unwrap().to_string();
                assert!(summaries.insert(id, wire).is_none());
            }
        }
        assert_eq!(summaries.len(), 3);
        for id in ["one", "two", "three"] {
            let pos: Vec<_> = summaries[id]["results"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|r| r["action"]["target_id"] == target)
                .collect();
            assert_eq!(pos.len(), 3, "{id}");
            assert_eq!(
                pos.last().unwrap()["action"]["child_command_id"],
                c3_command,
                "{id}"
            );
            assert_eq!(pos.last().unwrap()["outcome"], "rejected", "{id}");
            assert!(pos.iter().all(|r| r["outcome"] != "closed"), "{id}");
        }
        assert!(
            !clx.cache
                .borrow()
                .position(&PositionId::from(target.as_str()))
                .unwrap()
                .is_closed()
        );
    }

    #[test]
    fn clx_follow_up_skipped_candidates_announce_nothing() {
        let sent = capture_trading_commands();
        let (cache, target) = cache_with_position(STRATEGY_ID);
        let mut clx = Clx::new(cache);
        registry(&clx.commands).orders.insert(
            "client-close".into(),
            open_close_record(&target, "client-command"),
        );
        set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
        let mut run = clx.start("skipped", LONG);
        run.accounts[0].since -= LONG;
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        registry(&clx.commands).orders.remove("client-close");
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        venue_fill(&clx, &target, OrderSide::Sell, "2", 10);
        clx.plans();
        let mut account = run.accounts.remove(0);
        clx_follow_up(&mut run, &mut account, &clx.env(LONG));
        assert!(clx.rx.try_recv().is_err(), "no empty clx_plan");
        assert!(sent.borrow().is_empty());
        assert_eq!(account.acts.len(), 1);
    }

    #[test]
    fn clx_offline_follow_up_after_catch_up_has_one_not_closed_action() {
        let sent = capture_trading_commands();
        let (cache, target) = cache_with_position(STRATEGY_ID);
        let mut clx = Clx::new(cache);
        registry(&clx.commands).orders.insert(
            "client-close".into(),
            open_close_record(&target, "client-command"),
        );
        set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
        let mut run = clx.start("offline", LONG);
        run.accounts[0].since -= LONG;
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        let clock: Rc<RefCell<dyn nautilus_common::clock::Clock>> =
            Rc::new(RefCell::new(nautilus_common::clock::VirtualClock::new()));
        let mut engine = nautilus_execution::engine::ExecutionEngine::new(
            Rc::clone(&clock),
            Rc::clone(&clx.cache),
            None,
        );
        engine
            .register_client(Box::new(
                nautilus_execution::engine::stubs::StubExecutionClient::new(
                    ClientId::new("SIM1"),
                    AccountId::from("SIM1-001"),
                    Venue::new("SIM1"),
                    OmsType::Hedging,
                    Some(clock),
                ),
            ))
            .unwrap();
        clx.exec = Some(Rc::new(RefCell::new(engine)));
        assert_eq!(clx_connected(&clx.env(LONG), &dev_account()), Some(false));
        registry(&clx.commands).orders.remove("client-close");
        set_link(&clx, "SIM-001", LinkState::Current, true);
        assert!(clx_step(&mut run, &clx.env(LONG)));
        assert!(sent.borrow().is_empty());
        let (results, incomplete) = summary(&mut clx);
        assert!(incomplete.is_null());
        assert_eq!(results.len(), 2);
        assert_eq!(results[0]["outcome"], "rejected");
        assert_eq!(results[1]["outcome"], "not_closed");
        assert_ne!(
            results[0]["action"]["child_command_id"],
            results[1]["action"]["child_command_id"]
        );
    }

    #[test]
    fn clx_adopted_refusal_during_catch_up_is_handed_to_the_final_plan() {
        for ending in [
            "filled",
            "refused",
            "refused_later",
            "submit_failed",
            "already_closed",
        ] {
            let sent = capture_trading_commands();
            let (cache, target) = cache_with_position(STRATEGY_ID);
            let mut clx = Clx::new(cache);
            registry(&clx.commands).orders.insert(
                "client-close".into(),
                open_close_record(&target, "client-command"),
            );
            set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
            let mut run = clx.start("handover", LONG);
            run.accounts[0].since -= LONG;
            assert!(!clx_step(&mut run, &clx.env(LONG)));
            if ending != "refused_later" {
                registry(&clx.commands).orders.remove("client-close");
            }
            assert!(!clx_step(&mut run, &clx.env(LONG)));
            assert!(sent.borrow().is_empty());
            if ending == "already_closed" {
                venue_fill(&clx, &target, OrderSide::Sell, "2", 10);
            }
            if ending == "submit_failed" {
                registry(&clx.commands).commands.insert(
                    command_key("handover.1"),
                    CommandEntry {
                        kind: CommandKind::ClosePosition,
                        client_order_id: "collision".into(),
                    },
                );
            }
            set_link(&clx, "SIM-001", LinkState::Current, true);
            let mut done = clx_step(&mut run, &clx.env(LONG));
            if ending == "refused_later" {
                assert!(!done);
                assert!(sent.borrow().is_empty());
                registry(&clx.commands).orders.remove("client-close");
                done = clx_step(&mut run, &clx.env(LONG));
            }
            let closes = sent_closes(&sent);
            assert_eq!(
                closes.len(),
                usize::from(matches!(ending, "filled" | "refused" | "refused_later")),
                "{ending}"
            );
            if ending == "filled" {
                fill_intent_test_close_quantity(&clx, closes[0], &target, Quantity::from("2"));
            } else if matches!(ending, "refused" | "refused_later") {
                refuse_sent_close(&clx, closes[0]);
            }
            for _ in 0..20 {
                if !done {
                    done = clx_step(&mut run, &clx.env(LONG));
                }
            }
            assert!(done, "{ending}");
            assert_eq!(sent_closes(&sent), closes, "{ending}");
            let (results, incomplete) = summary(&mut clx);
            assert!(incomplete.is_null());
            assert_eq!(
                results.len(),
                if ending == "already_closed" { 1 } else { 2 },
                "{ending}"
            );
            let ids: std::collections::HashSet<_> = results
                .iter()
                .map(|r| r["action"]["child_command_id"].as_str().unwrap())
                .collect();
            assert_eq!(ids.len(), results.len(), "{ending}");
            assert_eq!(results[0]["outcome"], "rejected");
            if ending != "already_closed" {
                assert_eq!(
                    results[1]["outcome"],
                    if ending == "filled" {
                        "closed"
                    } else {
                        "rejected"
                    }
                );
            }
        }
    }

    #[test]
    fn clx_unknown_order_is_replanned_once_when_its_owner_is_recovered() {
        for label in [Some("tickbrew"), Some("external"), None] {
            let sent = capture_trading_commands();
            let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
            add_limit(&cache, "unknown-order", "EXTERNAL");
            accepted(&cache, "unknown-order");
            let mut clx = Clx::new(cache);
            let labels = Arc::new(SharedOwners::default());
            registry(&clx.commands)
                .ownership
                .labels
                .insert("SIM-001".into(), Arc::clone(&labels));
            set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
            let settings = own_settings(Authority::Own);
            let mut env = clx.env(LONG);
            env.settings = Some(&settings);
            let mut run = clx_start(
                &PanicSpec {
                    expires_at: None,
                    command_id: "order-label".into(),
                    accounts: vec![dev_account()],
                    commands: Arc::clone(&clx.commands),
                },
                &env,
            );
            assert!(!clx_step(&mut run, &env));
            assert!(sent.borrow().is_empty());
            if label == Some("tickbrew") {
                let mut init = clx
                    .cache
                    .borrow()
                    .order(&ClientOrderId::from("unknown-order"))
                    .unwrap()
                    .init_event()
                    .clone();
                init.strategy_id = StrategyId::from(STRATEGY_ID);
                let order =
                    OrderAny::Limit(nautilus_model::orders::LimitOrder::try_from(init).unwrap());
                clx.cache
                    .borrow_mut()
                    .add_order(order, None, Some(ClientId::new("SIM1")), true)
                    .unwrap();
                accepted(&clx.cache, "unknown-order");
            } else if label == Some("external") {
                registry(&clx.commands).ownership.started = true;
            }
            set_link(&clx, "SIM-001", LinkState::Current, true);
            assert!(!clx_step(&mut run, &env));
            let expected = usize::from(label == Some("tickbrew"));
            assert_eq!(sent.borrow().len(), expected, "{label:?}");
            if expected == 1 {
                cancel_denied(&clx.cache, "unknown-order", "venue refusal");
            }
            let mut done = false;
            for _ in 0..20 {
                if !done {
                    done = clx_step(&mut run, &env);
                }
            }
            assert!(done, "{label:?}");
            assert_eq!(sent.borrow().len(), expected);
            let (results, incomplete) = summary(&mut clx);
            assert!(incomplete.is_null());
            assert_eq!(results.len(), 1 + expected);
            assert_eq!(results[0]["outcome"], "left_unknown_owner");
            if expected == 1 {
                assert_eq!(results[1]["outcome"], "rejected");
                assert_ne!(results[1]["action"]["child_command_id"], "");
            }
        }
    }

    #[test]
    fn clx_an_adopted_close_rejected_after_the_catch_up_gets_exactly_one_new_close() {
        let sent = capture_trading_commands();
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let clx = Clx::new(cache);
        let mut first = clx.start("one", LONG);
        assert!(!clx_step(&mut first, &clx.env(LONG)));
        assert_eq!(sent_closes(&sent).len(), 1);
        set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
        let mut run = clx.start("two", LONG);
        run.accounts[0].since -= LONG;
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        set_link(&clx, "SIM-001", LinkState::Current, true);
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        refuse_sent_close(&clx, sent_closes(&sent)[0]);
        for _ in 0..5 {
            clx_step(&mut run, &clx.env(LONG));
        }
        assert_eq!(sent_closes(&sent).len(), 2);
    }

    /// Quantities of the closes sent for `target`, with their closing orders.
    fn closes_for(
        sent: &RefCell<Vec<TradingCommand>>,
        target: &str,
    ) -> Vec<(ClientOrderId, Quantity)> {
        sent.borrow()
            .iter()
            .filter_map(|c| match c {
                TradingCommand::SubmitOrder(c)
                    if c.position_id.is_some_and(|p| p.as_str() == target) =>
                {
                    Some((c.client_order_id, c.order_init.quantity))
                }
                _ => None,
            })
            .collect()
    }

    #[test]
    fn clx_a_refusal_for_a_grown_volume_then_the_old_volume_again_gets_one_close() {
        let sent = capture_trading_commands();
        let (cache, target) = cache_with_position(STRATEGY_ID);
        let mut clx = Clx::new(cache);
        // Another position whose close stays unanswered keeps the second run in the close phase.
        clx_test_position(&clx, "unanswered", Owner::Tickbrew, &dev_account());
        set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
        let mut a = clx.start("a", LONG);
        let mut b = clx.start("b", LONG);
        set_link(&clx, "SIM-001", LinkState::Current, true);
        // B sends the close of P for volume 2 after the catch-up, and it is refused.
        b.accounts[0].since -= LONG;
        assert!(!clx_step(&mut b, &clx.env(LONG)));
        let c1 = closes_for(&sent, &target)[0].0;
        refuse_sent_close(&clx, c1);
        assert!(!clx_step(&mut b, &clx.env(LONG)));
        // P grows to 3; A sends C2 for 3, refused before B looks again, and A is done.
        venue_fill(&clx, &target, OrderSide::Buy, "1", 30);
        a.accounts[0].since -= LONG;
        assert!(!clx_step(&mut a, &clx.env(LONG)));
        let closes = closes_for(&sent, &target);
        assert_eq!(closes.len(), 2);
        assert_eq!(closes[1].1, Quantity::from("3"));
        let c2_command = registry(&clx.commands).orders[closes[1].0.as_str()]
            .command_id
            .clone();
        refuse_sent_close(&clx, closes[1].0);
        a.accounts[0].since -= LONG;
        assert!(clx_step(&mut a, &clx.env(LONG)));
        clx.plans();
        assert!(!clx_step(&mut b, &clx.env(LONG)));
        assert_eq!(closes_for(&sent, &target).len(), 2);
        assert!(clx.plans().iter().any(|a| a.child_command_id == c2_command));
        // A client's close fills in part: P is 2 again, which the last refusal was not for.
        venue_fill(&clx, &target, OrderSide::Sell, "1", 40);
        for _ in 0..5 {
            assert!(!clx_step(&mut b, &clx.env(LONG)));
        }
        let closes = closes_for(&sent, &target);
        assert_eq!(closes.len(), 3);
        assert_eq!(closes[2].1, Quantity::from("2"));
        refuse_sent_close(&clx, closes[2].0);
        for _ in 0..5 {
            assert!(!clx_step(&mut b, &clx.env(LONG)));
        }
        assert_eq!(closes_for(&sent, &target).len(), 3);
        b.accounts[0].since -= LONG;
        clx.plans();
        assert!(clx_step(&mut b, &clx.env(LONG)));
        let (results, incomplete) = summary(&mut clx);
        assert!(incomplete.is_null());
        let pos: Vec<_> = results
            .iter()
            .filter(|r| r["action"]["target_id"] == target)
            .collect();
        assert_eq!(pos.len(), 3);
        assert!(pos.iter().all(|r| r["outcome"] == "rejected"));
        assert_eq!(pos[1]["action"]["child_command_id"], c2_command);
    }

    #[test]
    fn clx_a_run_that_left_a_position_unknown_shows_the_refusal_another_one_got() {
        let sent = capture_trading_commands();
        let (cache, target) = cache_with_position("EXTERNAL");
        add_limit(&cache, "resting", STRATEGY_ID);
        accepted(&cache, "resting");
        let mut clx = Clx::new(cache);
        // Another position whose close stays unanswered keeps B in the close phase.
        clx_test_position(&clx, "unanswered", Owner::Tickbrew, &dev_account());
        let key = ("SIM-001".to_string(), target.clone(), 1u64);
        registry(&clx.commands)
            .ownership
            .decided
            .insert(key.clone(), Owner::Unknown);
        set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
        let settings = own_settings(Authority::Own);
        let spec = |id: &str| PanicSpec {
            expires_at: None,
            command_id: id.into(),
            accounts: vec![dev_account()],
            commands: Arc::clone(&clx.commands),
        };
        let (spec_a, spec_b) = (spec("a"), spec("b"));
        // The environment borrows the whole fixture, so it is built for each call.
        let start = |clx: &Clx, spec: &PanicSpec| {
            let mut env = clx.env(LONG);
            env.settings = Some(&settings);
            clx_start(spec, &env)
        };
        let step = |clx: &Clx, run: &mut ClxRun| {
            let mut env = clx.env(LONG);
            env.settings = Some(&settings);
            clx_step(run, &env)
        };
        let mut b = start(&clx, &spec_b);
        registry(&clx.commands)
            .ownership
            .decided
            .insert(key, Owner::Tickbrew);
        let mut a = start(&clx, &spec_a);
        set_link(&clx, "SIM-001", LinkState::Current, true);
        a.accounts[0].since -= LONG;
        assert!(!step(&clx, &mut a));
        assert!(!step(&clx, &mut b));
        assert_eq!(b.accounts[0].phase, ClxPhase::Cancel);
        let closes = closes_for(&sent, &target);
        assert_eq!(closes.len(), 1);
        let c2_command = registry(&clx.commands).orders[closes[0].0.as_str()]
            .command_id
            .clone();
        refuse_sent_close(&clx, closes[0].0);
        a.accounts[0].since -= LONG;
        assert!(step(&clx, &mut a));
        while clx.rx.try_recv().is_ok() {}
        b.accounts[0].since -= LONG;
        let mut announced = Vec::new();
        for _ in 0..5 {
            assert!(!step(&clx, &mut b));
            while let Ok(message) = clx.rx.try_recv() {
                if let EngineMessage::ClxPlan { actions, .. } = message {
                    announced.extend(actions);
                }
            }
        }
        assert_eq!(b.accounts[0].phase, ClxPhase::Close);
        assert_eq!(
            announced
                .iter()
                .filter(|a| a.target_id == target && a.child_command_id == c2_command)
                .count(),
            1
        );
        assert_eq!(closes_for(&sent, &target).len(), 1);
        b.accounts[0].since -= LONG;
        assert!(step(&clx, &mut b));
        let (results, incomplete) = summary(&mut clx);
        assert!(incomplete.is_null());
        let pos: Vec<_> = results
            .iter()
            .filter(|r| r["action"]["target_id"] == target)
            .collect();
        assert_eq!(pos.len(), 2);
        assert_eq!(pos[0]["outcome"], "left_unknown_owner");
        assert_eq!(pos[1]["action"]["child_command_id"], c2_command);
        assert_eq!(pos[1]["outcome"], "rejected");
        assert_eq!(pos[1]["reason"], "venue refused");
        assert_eq!(closes_for(&sent, &target).len(), 1);
    }

    #[test]
    fn clx_a_run_started_after_the_catch_up_retries_an_adopted_close_once() {
        let sent = capture_trading_commands();
        let (cache, target) = cache_with_position(STRATEGY_ID);
        let clx = Clx::new(cache);
        // Another position whose close stays unanswered keeps both runs in the close phase.
        clx_test_position(&clx, "unanswered", Owner::Tickbrew, &dev_account());
        set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
        let mut older = clx.start("older", LONG);
        set_link(&clx, "SIM-001", LinkState::Current, true);
        older.accounts[0].since -= LONG;
        assert!(!clx_step(&mut older, &clx.env(LONG)));
        assert_eq!(closes_for(&sent, &target).len(), 1);
        // A new request: it adopts the older one's close, sees it refused and sends its own.
        let mut newer = clx.start("newer", LONG);
        assert!(!clx_step(&mut newer, &clx.env(LONG)));
        assert_eq!(closes_for(&sent, &target).len(), 1);
        refuse_sent_close(&clx, closes_for(&sent, &target)[0].0);
        assert!(!clx_step(&mut newer, &clx.env(LONG)));
        assert!(!clx_step(&mut older, &clx.env(LONG)));
        let closes = closes_for(&sent, &target);
        assert_eq!(closes.len(), 2);
        let own = registry(&clx.commands).orders[closes[1].0.as_str()]
            .command_id
            .clone();
        assert!(own.starts_with("newer."), "{own}");
        refuse_sent_close(&clx, closes[1].0);
        for _ in 0..5 {
            assert!(!clx_step(&mut older, &clx.env(LONG)));
            assert!(!clx_step(&mut newer, &clx.env(LONG)));
        }
        assert_eq!(closes_for(&sent, &target).len(), 2);
    }

    /// The close fills `quantity` and the venue cancels the rest of it.
    fn end_close_partially(clx: &Clx, id: ClientOrderId, target: &str, quantity: &str) {
        fill_intent_test_close_quantity(clx, id, target, Quantity::from(quantity));
        clx.cache
            .borrow_mut()
            .update_order(&OrderEventAny::Canceled(
                nautilus_model::events::OrderCanceled::new(
                    TraderId::from("TICKBREW-001"),
                    StrategyId::from(STRATEGY_ID),
                    instrument_id("SYN", "SIM1"),
                    id,
                    UUID4::new(),
                    31u64.into(),
                    31u64.into(),
                    false,
                    None,
                    None,
                    None,
                ),
            ))
            .unwrap();
        registry(&clx.commands)
            .orders
            .get_mut(id.as_str())
            .unwrap()
            .closed = true;
    }

    /// Registers an execution client of the account that is not connected.
    fn go_offline(clx: &mut Clx) {
        let clock: Rc<RefCell<dyn nautilus_common::clock::Clock>> =
            Rc::new(RefCell::new(nautilus_common::clock::VirtualClock::new()));
        let mut engine = nautilus_execution::engine::ExecutionEngine::new(
            Rc::clone(&clock),
            Rc::clone(&clx.cache),
            None,
        );
        engine
            .register_client(Box::new(
                nautilus_execution::engine::stubs::StubExecutionClient::new(
                    ClientId::new("SIM1"),
                    AccountId::from("SIM1-001"),
                    Venue::new("SIM1"),
                    OmsType::Hedging,
                    Some(clock),
                ),
            ))
            .unwrap();
        clx.exec = Some(Rc::new(RefCell::new(engine)));
    }

    /// The results of `target` as `(child_command_id, outcome)`.
    fn results_of(results: &[serde_json::Value], target: &str) -> Vec<(String, String)> {
        results
            .iter()
            .filter(|r| r["action"]["target_id"] == target)
            .map(|r| {
                (
                    r["action"]["child_command_id"].as_str().unwrap().into(),
                    r["outcome"].as_str().unwrap().into(),
                )
            })
            .collect()
    }

    fn command_of(clx: &Clx, id: ClientOrderId) -> String {
        registry(&clx.commands).orders[id.as_str()]
            .command_id
            .clone()
    }

    #[test]
    fn clx_a_refusal_hidden_by_an_unanswered_close_is_shown_after_it() {
        let sent = capture_trading_commands();
        let (cache, target) = cache_with_position(STRATEGY_ID);
        let mut clx = Clx::new(cache);
        clx_test_position(&clx, "unanswered", Owner::Tickbrew, &dev_account());
        set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
        let mut a = clx.start("a", LONG);
        let mut b = clx.start("b", LONG);
        set_link(&clx, "SIM-001", LinkState::Current, true);
        b.accounts[0].since -= LONG;
        assert!(!clx_step(&mut b, &clx.env(LONG)));
        // Before B looks again: its close is refused, P grows, A sends another and it is refused too.
        let c1 = closes_for(&sent, &target)[0].0;
        refuse_sent_close(&clx, c1);
        venue_fill(&clx, &target, OrderSide::Buy, "1", 30);
        a.accounts[0].since -= LONG;
        assert!(!clx_step(&mut a, &clx.env(LONG)));
        let c2 = closes_for(&sent, &target)[1].0;
        refuse_sent_close(&clx, c2);
        clx.plans();
        for _ in 0..5 {
            assert!(!clx_step(&mut b, &clx.env(LONG)));
        }
        let c2_command = command_of(&clx, c2);
        assert_eq!(
            clx.plans()
                .iter()
                .filter(|a| a.child_command_id == c2_command)
                .count(),
            1
        );
        assert_eq!(closes_for(&sent, &target).len(), 2);
        b.accounts[0].since -= LONG;
        assert!(clx_step(&mut b, &clx.env(LONG)));
        let (results, _) = summary(&mut clx);
        assert_eq!(
            results_of(&results, &target),
            [
                (command_of(&clx, c1), "rejected".into()),
                (c2_command, "rejected".into())
            ]
        );
    }

    #[test]
    fn clx_a_refused_close_first_seen_late_or_offline_is_rejected() {
        for ending in ["late", "offline"] {
            let sent = capture_trading_commands();
            let (cache, target) = cache_with_position(STRATEGY_ID);
            let mut clx = Clx::new(cache);
            clx_test_position(&clx, "unanswered", Owner::Tickbrew, &dev_account());
            set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
            let mut a = clx.start("a", LONG);
            let mut b = clx.start("b", LONG);
            set_link(&clx, "SIM-001", LinkState::Current, true);
            b.accounts[0].since -= LONG;
            assert!(!clx_step(&mut b, &clx.env(LONG)));
            // B's close fills in part; A sends one for what remains and it is refused.
            let c1 = closes_for(&sent, &target)[0].0;
            end_close_partially(&clx, c1, &target, "1");
            a.accounts[0].since -= LONG;
            assert!(!clx_step(&mut a, &clx.env(LONG)));
            let c2 = closes_for(&sent, &target)[1].0;
            refuse_sent_close(&clx, c2);
            clx.plans();
            if ending == "offline" {
                go_offline(&mut clx);
                assert!(!clx_step(&mut b, &clx.env(LONG)));
            }
            b.accounts[0].since -= LONG;
            assert!(clx_step(&mut b, &clx.env(LONG)), "{ending}");
            let (results, _) = summary(&mut clx);
            assert_eq!(
                results_of(&results, &target),
                [
                    (command_of(&clx, c1), "rejected".into()),
                    (command_of(&clx, c2), "rejected".into())
                ],
                "{ending}"
            );
            assert_eq!(closes_for(&sent, &target).len(), 2, "{ending}");
        }
    }

    #[test]
    fn clx_a_refused_close_taken_entering_the_close_phase_is_settled_at_once() {
        for ending in ["closed", "offline", "newer"] {
            let sent = capture_trading_commands();
            let (cache, target) = cache_with_position(STRATEGY_ID);
            add_limit(&cache, "resting", STRATEGY_ID);
            accepted(&cache, "resting");
            let mut clx = Clx::new(cache);
            set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
            let mut a = clx.start("a", LONG);
            let mut b = clx.start("b", LONG);
            set_link(&clx, "SIM-001", LinkState::Current, true);
            assert!(!clx_step(&mut b, &clx.env(LONG)));
            a.accounts[0].since -= LONG;
            assert!(!clx_step(&mut a, &clx.env(LONG)));
            let c2 = closes_for(&sent, &target)[0].0;
            refuse_sent_close(&clx, c2);
            a.accounts[0].since -= LONG;
            assert!(clx_step(&mut a, &clx.env(LONG)));
            while clx.rx.try_recv().is_ok() {}
            if ending == "offline" {
                go_offline(&mut clx);
            }
            b.accounts[0].since -= LONG;
            assert!(!clx_step(&mut b, &clx.env(LONG)));
            // What happens next says nothing about the close that was already refused.
            if ending == "closed" {
                venue_fill(&clx, &target, OrderSide::Sell, "2", 40);
            } else if ending == "newer" {
                let mut newer = clx.start("newer", LONG);
                newer.accounts[0].since -= LONG;
                assert!(!clx_step(&mut newer, &clx.env(LONG)));
                assert_eq!(closes_for(&sent, &target).len(), 2);
            }
            assert!(clx_step(&mut b, &clx.env(LONG)), "{ending}");
            let (results, _) = summary(&mut clx);
            assert_eq!(
                results_of(&results, &target),
                [(command_of(&clx, c2), "rejected".into())],
                "{ending}"
            );
            assert_eq!(
                closes_for(&sent, &target).len(),
                1 + usize::from(ending == "newer"),
                "{ending}"
            );
        }
    }

    #[test]
    fn clx_a_run_that_saw_its_adopted_close_refused_does_not_take_a_newer_one() {
        let sent = capture_trading_commands();
        let (cache, target) = cache_with_position(STRATEGY_ID);
        add_limit(&cache, "resting", STRATEGY_ID);
        accepted(&cache, "resting");
        let mut clx = Clx::new(cache);
        clx_test_position(&clx, "unanswered", Owner::Tickbrew, &dev_account());
        set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
        let mut a = clx.start("a", LONG);
        let mut b = clx.start("b", LONG);
        set_link(&clx, "SIM-001", LinkState::Current, true);
        assert!(!clx_step(&mut b, &clx.env(LONG)));
        a.accounts[0].since -= LONG;
        assert!(!clx_step(&mut a, &clx.env(LONG)));
        // B adopts A's close while it is in flight.
        b.accounts[0].since -= LONG;
        assert!(!clx_step(&mut b, &clx.env(LONG)));
        assert_eq!(b.accounts[0].phase, ClxPhase::Close);
        assert_eq!(closes_for(&sent, &target).len(), 1);
        let c2 = closes_for(&sent, &target)[0].0;
        refuse_sent_close(&clx, c2);
        assert!(!clx_step(&mut b, &clx.env(LONG)));
        // A new request sends its own close; the older run has its answer and does not wait on this one.
        let mut newer = clx.start("newer", LONG);
        newer.accounts[0].since -= LONG;
        assert!(!clx_step(&mut newer, &clx.env(LONG)));
        assert_eq!(closes_for(&sent, &target).len(), 2);
        assert!(!clx_step(&mut b, &clx.env(LONG)));
        clx.plans();
        b.accounts[0].since -= LONG;
        assert!(clx_step(&mut b, &clx.env(LONG)));
        let (results, _) = summary(&mut clx);
        assert_eq!(
            results_of(&results, &target),
            [(command_of(&clx, c2), "rejected".into())]
        );
    }

    #[test]
    fn clx_a_position_of_unknown_owner_after_the_catch_up_gets_its_close_once_known() {
        let sent = capture_trading_commands();
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let clx = Clx::new(cache);
        set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
        let settings = own_settings(Authority::Own);
        let env = || {
            let mut env = clx.env(LONG);
            env.settings = Some(&settings);
            env
        };
        let mut run = clx_start(
            &PanicSpec {
                expires_at: None,
                command_id: "owner".into(),
                accounts: vec![dev_account()],
                commands: Arc::clone(&clx.commands),
            },
            &env(),
        );
        set_link(&clx, "SIM-001", LinkState::Current, true);
        run.accounts[0].since -= LONG;
        assert!(!clx_step(&mut run, &env()));
        // The position appears after the catch-up, its owner not yet known.
        clx_test_position(&clx, "late", Owner::Unknown, &dev_account());
        assert!(!clx_step(&mut run, &env()));
        assert!(closes_for(&sent, "late").is_empty());
        registry(&clx.commands)
            .ownership
            .decided
            .insert(("SIM-001".into(), "late".into(), 1), Owner::Tickbrew);
        for _ in 0..5 {
            assert!(!clx_step(&mut run, &env()));
        }
        assert_eq!(closes_for(&sent, "late").len(), 1);
    }

    #[test]
    fn clx_a_close_filled_in_part_after_the_refusal_asks_for_another() {
        let sent = capture_trading_commands();
        let (cache, target) = cache_with_position(STRATEGY_ID);
        add_limit(&cache, "resting", STRATEGY_ID);
        accepted(&cache, "resting");
        let clx = Clx::new(cache);
        set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
        let mut a = clx.start("a", LONG);
        let mut b = clx.start("b", LONG);
        set_link(&clx, "SIM-001", LinkState::Current, true);
        assert!(!clx_step(&mut b, &clx.env(LONG)));
        a.accounts[0].since -= LONG;
        assert!(!clx_step(&mut a, &clx.env(LONG)));
        refuse_sent_close(&clx, closes_for(&sent, &target)[0].0);
        a.accounts[0].since -= LONG;
        assert!(clx_step(&mut a, &clx.env(LONG)));
        // P grows to 3 and a client's close fills 1: it has the refused volume again.
        venue_fill(&clx, &target, OrderSide::Buy, "1", 30);
        registry(&clx.commands).orders.insert(
            "client-close".into(),
            open_close_record(&target, "client-command"),
        );
        start_close(
            &CloseSpec {
                expires_at: None,
                command_id: "client-command".into(),
                client_order_id: "client-close".into(),
                account: dev_account(),
                position_id: target.clone(),
                commands: Arc::clone(&clx.commands),
            },
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            false,
            false,
        )
        .unwrap();
        end_close_partially(&clx, ClientOrderId::from("client-close"), &target, "1");
        b.accounts[0].since -= LONG;
        assert!(!clx_step(&mut b, &clx.env(LONG)));
        let closes = closes_for(&sent, &target);
        assert_eq!(closes.len(), 3);
        assert_eq!(closes[2].1, Quantity::from("2"));
        refuse_sent_close(&clx, closes[2].0);
        for _ in 0..5 {
            clx_step(&mut b, &clx.env(LONG));
        }
        assert_eq!(closes_for(&sent, &target).len(), 3);
    }

    #[test]
    fn clx_a_link_that_drops_again_ends_no_catch_up() {
        for authority in [Authority::Full, Authority::Own] {
            for state in [LinkState::CatchingUp, LinkState::Current] {
                let sent = capture_trading_commands();
                let (cache, target) = cache_with_position(STRATEGY_ID);
                add_limit(&cache, "resting", STRATEGY_ID);
                accepted(&cache, "resting");
                add_limit(&cache, "unsent", STRATEGY_ID);
                let mut clx = Clx::new(cache);
                set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
                let settings = own_settings(authority);
                let mut env = clx.env(LONG);
                env.settings = Some(&settings);
                let mut run = clx_start(
                    &PanicSpec {
                        expires_at: None,
                        command_id: "drop".into(),
                        accounts: vec![dev_account()],
                        commands: Arc::clone(&clx.commands),
                    },
                    &env,
                );
                assert_eq!(sent.borrow().len(), 1);
                assert!(!clx_step(&mut run, &env));
                set_link(&clx, "SIM-001", state, false);
                add_limit(&clx.cache, "late", STRATEGY_ID);
                accepted(&clx.cache, "late");
                accepted(&clx.cache, "unsent");
                clx_test_position(&clx, "late-position", Owner::Tickbrew, &dev_account());
                let _ = clx.plans();
                let mut env = clx.env(LONG);
                env.settings = Some(&settings);
                assert!(!clx_step(&mut run, &env));
                run.accounts[0].since -= LONG;
                assert!(!clx_step(&mut run, &env));
                assert!(!clx_step(&mut run, &env));
                assert_eq!(sent.borrow().len(), 1, "{authority:?}/{state:?}");
                run.accounts[0].since -= LONG;
                assert!(clx_step(&mut run, &env));
                assert_eq!(sent.borrow().len(), 1, "{authority:?}/{state:?}");
                let mut messages = Vec::new();
                while let Ok(message) = clx.rx.try_recv() {
                    messages.push(serde_json::to_value(message).unwrap());
                }
                assert!(
                    !messages.iter().any(|m| m["type"] == "clx_plan"),
                    "{messages:?}"
                );
                let results: Vec<_> = messages
                    .iter()
                    .filter(|m| m["type"] == "clx_summary")
                    .flat_map(|m| m["results"].as_array().unwrap().clone())
                    .collect();
                assert_eq!(results.len(), 3, "{results:?}");
                for result in &results {
                    let id = result["action"]["target_id"].as_str().unwrap();
                    if id == "resting" {
                        assert_eq!(result["outcome"], "unknown");
                    } else {
                        assert!(id == "unsent" || id == target, "{result}");
                        assert_eq!(result["outcome"], "not_closed", "{result}");
                        assert_eq!(
                            result["reason"],
                            "the account's execution client is not connected"
                        );
                    }
                }
                let last = messages.last().unwrap();
                assert_eq!(
                    last["incomplete_accounts"],
                    serde_json::json!([{"account":"SIM-001", "reason":"catching up after a lost link"}])
                );
            }
        }
    }

    #[test]
    fn clx_runs_the_plan_when_a_dropped_link_returns_and_the_catch_up_ends() {
        for past_cancel_deadline in [false, true] {
            let sent = capture_trading_commands();
            let (cache, _) = cache_with_position(STRATEGY_ID);
            let clx = Clx::new(cache);
            set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
            let mut run = clx.start("back", LONG);
            assert!(!clx_step(&mut run, &clx.env(LONG)));
            set_link(&clx, "SIM-001", LinkState::CatchingUp, false);
            add_limit(&clx.cache, "late", STRATEGY_ID);
            accepted(&clx.cache, "late");
            if past_cancel_deadline {
                run.accounts[0].since -= LONG;
            }
            assert!(!clx_step(&mut run, &clx.env(LONG)));
            assert!(sent.borrow().is_empty());
            set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
            assert!(!clx_step(&mut run, &clx.env(LONG)));
            // Past the cancel deadline the closes go out with what is known, link up.
            assert_eq!(sent_closes(&sent).len(), usize::from(past_cancel_deadline));
            set_link(&clx, "SIM-001", LinkState::Current, true);
            assert!(!clx_step(&mut run, &clx.env(LONG)));
            assert_eq!(
                sent.borrow()
                    .iter()
                    .filter(|c| matches!(c, TradingCommand::CancelOrder(_)))
                    .count(),
                1
            );
            run.accounts[0].since -= LONG;
            assert!(!clx_step(&mut run, &clx.env(LONG)) || past_cancel_deadline);
            assert_eq!(sent_closes(&sent).len(), 1);
        }
    }

    #[test]
    fn clx_pending_catch_up_plans_nothing_new_in_either_phase() {
        for authority in [Authority::Full, Authority::Own] {
            for dropped in [false, true] {
                let sent = capture_trading_commands();
                let (cache, target) = cache_with_position(STRATEGY_ID);
                add_limit(&cache, "unsent", STRATEGY_ID);
                let mut clx = Clx::new(cache);
                set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
                let settings = own_settings(authority);
                let mut run = clx_start(
                    &PanicSpec {
                        expires_at: None,
                        command_id: "pending".into(),
                        accounts: vec![dev_account()],
                        commands: Arc::clone(&clx.commands),
                    },
                    &{
                        let mut env = clx.env(LONG);
                        env.settings = Some(&settings);
                        env
                    },
                );
                let mut initial = clx.plans();
                add_limit(&clx.cache, "late-order", STRATEGY_ID);
                accepted(&clx.cache, "late-order");
                clx_test_position(&clx, "at-deadline", Owner::Tickbrew, &dev_account());
                assert!(!clx_step(&mut run, &{
                    let mut env = clx.env(LONG);
                    env.settings = Some(&settings);
                    env
                }));
                assert!(sent.borrow().is_empty());
                assert!(clx.plans().is_empty());
                if dropped {
                    set_link(&clx, "SIM-001", LinkState::CatchingUp, false);
                }
                // The deadline gets its one fresh position plan, only with the link up.
                run.accounts[0].since -= LONG;
                assert!(!clx_step(&mut run, &{
                    let mut env = clx.env(LONG);
                    env.settings = Some(&settings);
                    env
                }));
                if dropped {
                    assert!(sent.borrow().is_empty());
                    set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
                    assert!(!clx_step(&mut run, &{
                        let mut env = clx.env(LONG);
                        env.settings = Some(&settings);
                        env
                    }));
                }
                assert_eq!(sent_closes(&sent).len(), if dropped { 1 } else { 2 });
                initial.extend(clx.plans());
                assert_eq!(initial.len(), if dropped { 2 } else { 3 });
                let first = sent
                    .borrow()
                    .iter()
                    .find_map(|c| match c {
                        TradingCommand::SubmitOrder(c)
                            if c.position_id.is_some_and(|id| id.as_str() == target) =>
                        {
                            Some(c.client_order_id)
                        }
                        _ => None,
                    })
                    .unwrap();
                refuse_sent_close(&clx, first);
                clx_test_position(&clx, "late-position", Owner::Tickbrew, &dev_account());
                clx_test_position(&clx, "transient", Owner::Tickbrew, &dev_account());
                for change in 0..3 {
                    if change == 1 {
                        venue_fill(&clx, &target, OrderSide::Buy, "1", 30);
                        venue_fill(&clx, "transient", OrderSide::Buy, "1", 31);
                    } else if change == 2 {
                        venue_fill(&clx, "transient", OrderSide::Sell, "3", 40);
                    }
                    let mut env = clx.env(LONG);
                    env.settings = Some(&settings);
                    assert!(!clx_step(&mut run, &env));
                    assert_eq!(sent_closes(&sent).len(), if dropped { 1 } else { 2 });
                    assert_eq!(sent.borrow().len(), if dropped { 1 } else { 2 });
                    assert!(clx.plans().is_empty(), "{authority:?}/{dropped}/{change}");
                }
                set_link(&clx, "SIM-001", LinkState::Current, true);
                let mut env = clx.env(LONG);
                env.settings = Some(&settings);
                assert!(!clx_step(&mut run, &env));
                let plans = clx.plans();
                let mut targets: Vec<_> = plans.iter().map(|a| a.target_id.as_str()).collect();
                targets.sort_unstable();
                let mut expected = vec![
                    "at-deadline",
                    "late-order",
                    "late-position",
                    target.as_str(),
                ];
                if !dropped {
                    expected.retain(|id| *id != "at-deadline");
                }
                expected.sort_unstable();
                assert_eq!(targets, expected);
                assert_eq!(sent.borrow().len(), 5);
                let cancels: Vec<_> = sent
                    .borrow()
                    .iter()
                    .filter_map(|c| match c {
                        TradingCommand::CancelOrder(c) => Some(c.client_order_id.to_string()),
                        _ => None,
                    })
                    .collect();
                assert_eq!(cancels, vec!["late-order"]);
                let closes = sent_closes(&sent);
                assert_eq!(closes.len(), 4);
                let latest = clx
                    .cache
                    .borrow()
                    .order_owned(closes.last().unwrap())
                    .unwrap();
                assert!(latest.is_reduce_only());
                let mut children: Vec<_> = initial
                    .iter()
                    .chain(&plans)
                    .map(|a| a.child_command_id.as_str())
                    .collect();
                children.sort_unstable();
                children.dedup();
                assert_eq!(children.len(), initial.len() + plans.len());
                let before = sent.borrow().len();
                let mut env = clx.env(LONG);
                env.settings = Some(&settings);
                for _ in 0..3 {
                    assert!(!clx_step(&mut run, &env));
                }
                assert_eq!(sent.borrow().len(), before);
                run.accounts[0].since -= LONG;
                assert!(clx_step(&mut run, &env));
                let (results, incomplete) = summary(&mut clx);
                assert_eq!(results.len(), initial.len() + expected.len());
                assert!(incomplete.is_null());
                assert!(
                    !results
                        .iter()
                        .any(|r| r["action"]["target_id"] == "transient")
                );
            }
        }
    }

    #[test]
    fn clx_unacknowledged_order_waits_for_id_only_during_catch_up() {
        for authority in [Authority::Full, Authority::Own] {
            for catching_up in [false, true] {
                for gets_id in [false, true] {
                    let sent = capture_trading_commands();
                    let (cache, _) = cache_with_position(STRATEGY_ID);
                    add_limit(&cache, "waiting-id", STRATEGY_ID);
                    let mut clx = Clx::new(cache);
                    if catching_up {
                        set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
                    }
                    let settings = own_settings(authority);
                    let mut env = clx.env(LONG);
                    env.settings = Some(&settings);
                    let mut run = clx_start(
                        &PanicSpec {
                            expires_at: None,
                            command_id: "waiting".into(),
                            accounts: vec![dev_account()],
                            commands: Arc::clone(&clx.commands),
                        },
                        &env,
                    );
                    assert!(!clx_step(&mut run, &env));
                    assert!(sent.borrow().is_empty());
                    run.accounts[0].since -= LONG;
                    assert!(!clx_step(&mut run, &env));
                    assert_eq!(sent_closes(&sent).len(), 1);
                    assert_eq!(run.accounts[0].phase, ClxPhase::Close);
                    if gets_id {
                        accepted(&clx.cache, "waiting-id");
                    }
                    for _ in 0..3 {
                        assert!(!clx_step(&mut run, &env));
                    }
                    let cancels: Vec<_> = sent
                        .borrow()
                        .iter()
                        .filter_map(|c| match c {
                            TradingCommand::CancelOrder(c) => Some(c.client_order_id.to_string()),
                            _ => None,
                        })
                        .collect();
                    assert_eq!(
                        cancels,
                        if catching_up && gets_id {
                            vec!["waiting-id"]
                        } else {
                            vec![]
                        }
                    );
                    run.accounts[0].since -= LONG;
                    assert!(clx_step(&mut run, &env));
                    assert_eq!(sent.borrow().len(), 1 + usize::from(catching_up && gets_id));
                    let (results, incomplete) = summary(&mut clx);
                    assert_eq!(results.len(), 2);
                    let order = results
                        .iter()
                        .find(|r| r["action"]["target_id"] == "waiting-id")
                        .unwrap();
                    assert_eq!(order["outcome"], "unknown");
                    assert_eq!(
                        order["reason"],
                        if catching_up && gets_id {
                            "no terminal answer by the deadline; nothing is resent"
                        } else {
                            "the venue had not acknowledged the order by the deadline, so no cancel was sent"
                        }
                    );
                    assert_eq!(!incomplete.is_null(), catching_up);
                }
            }
        }
    }

    #[test]
    fn clx_an_order_found_at_the_cancel_deadline_is_canceled_in_the_close_phase() {
        for authority in [Authority::Full, Authority::Own] {
            let sent = capture_trading_commands();
            let (cache, _) = cache_with_position(STRATEGY_ID);
            let mut clx = Clx::new(cache);
            if authority == Authority::Full {
                set_link(&clx, "SIM-001", LinkState::CatchingUp, true);
            }
            let settings = own_settings(authority);
            let mut env = clx.env(LONG);
            env.settings = Some(&settings);
            let mut run = clx_start(
                &PanicSpec {
                    expires_at: None,
                    command_id: "found".into(),
                    accounts: vec![dev_account()],
                    commands: Arc::clone(&clx.commands),
                },
                &env,
            );
            add_limit(&clx.cache, "found-order", STRATEGY_ID);
            accepted(&clx.cache, "found-order");
            add_limit(&clx.cache, "no-venue-id", STRATEGY_ID);
            if authority == Authority::Full {
                set_link(&clx, "SIM-001", LinkState::Current, true);
            }
            run.accounts[0].since -= LONG;
            assert!(!clx_step(&mut run, &env));
            assert_eq!(run.accounts[0].phase, ClxPhase::Close);
            assert!(
                matches!(sent.borrow()[0], TradingCommand::CancelOrder(_)),
                "{authority:?}: the cancel goes before the closes"
            );
            assert_eq!(sent.borrow().len(), 2, "{authority:?}");
            let act = |run: &ClxRun, id: &str| {
                run.accounts[0]
                    .acts
                    .iter()
                    .find(|a| a.action.target_id == id)
                    .unwrap()
                    .result
                    .clone()
            };
            assert!(act(&run, "found-order").is_none(), "{authority:?}");
            assert!(
                act(&run, "no-venue-id")
                    .unwrap()
                    .1
                    .unwrap()
                    .contains("had not acknowledged"),
                "{authority:?}"
            );
            // It is waited for under the close phase's deadline.
            assert!(!clx_step(&mut run, &env));
            run.accounts[0].since -= LONG;
            assert!(clx_step(&mut run, &env));
            assert_eq!(sent.borrow().len(), 2);
            let results = summary(&mut clx).0;
            let found = results
                .iter()
                .find(|r| r["action"]["target_id"] == "found-order")
                .unwrap();
            assert_eq!(found["outcome"], "unknown");
            assert_eq!(
                found["reason"],
                "no terminal answer by the deadline; nothing is resent"
            );
        }
    }

    #[test]
    fn clx_mixed_owners_full_and_own_and_arrivals() {
        for authority in [Authority::Full, Authority::Own] {
            let sent = capture_trading_commands();
            let (cache, original) = cache_with_position(STRATEGY_ID);
            let mut clx = Clx::new(cache);
            clx_test_position(&clx, "external", Owner::External, &dev_account());
            clx_test_position(&clx, "unknown", Owner::Unknown, &dev_account());
            for (id, strategy) in [
                ("own-order", STRATEGY_ID),
                ("external-order", "EXTERNAL"),
                ("unknown-order", "EXTERNAL"),
            ] {
                add_limit(&clx.cache, id, strategy);
                accepted(&clx.cache, id);
            }
            {
                let mut r = registry(&clx.commands);
                r.ownership.started = true;
                r.ownership
                    .startup_orders
                    .insert(ClientOrderId::from("unknown-order"));
            }
            let settings = [(
                "SIM-001".into(),
                tickbrew_proto::AccountSettings {
                    authority,
                    ..Default::default()
                },
            )]
            .into_iter()
            .collect();
            let mut env = clx.env(LONG);
            env.settings = Some(&settings);
            let mut run = clx_start(
                &PanicSpec {
                    expires_at: None,
                    command_id: "mixed".into(),
                    accounts: vec![dev_account()],
                    commands: Arc::clone(&clx.commands),
                },
                &env,
            );
            let canceled: Vec<_> = sent
                .borrow()
                .iter()
                .filter_map(|c| match c {
                    TradingCommand::CancelOrder(c) => Some(c.client_order_id.to_string()),
                    _ => None,
                })
                .collect();
            assert_eq!(
                canceled.len(),
                if authority == Authority::Full { 3 } else { 1 }
            );
            for id in &canceled {
                cancel_denied(&clx.cache, id, "refused cancel");
            }
            clx_test_position(&clx, "arrived", Owner::External, &dev_account());
            if authority == Authority::Own {
                add_limit(&clx.cache, "arrived-order", "EXTERNAL");
                accepted(&clx.cache, "arrived-order");
            }
            assert!(!clx_step(&mut run, &env));
            let closes: Vec<_> = sent
                .borrow()
                .iter()
                .filter_map(|c| match c {
                    TradingCommand::SubmitOrder(c) => {
                        Some((c.client_order_id, c.position_id.unwrap().to_string()))
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(
                closes.len(),
                if authority == Authority::Full { 4 } else { 1 }
            );
            if authority == Authority::Own {
                assert_eq!(closes[0].1, original);
            }
            if authority == Authority::Own {
                clx_test_position(
                    &clx,
                    "arrived-during-close",
                    Owner::External,
                    &dev_account(),
                );
                add_limit(&clx.cache, "order-during-close", "EXTERNAL");
                accepted(&clx.cache, "order-during-close");
            }
            for (id, _) in closes {
                deny_intent_close(&clx, id);
            }
            assert!(
                clx_step(&mut run, &env),
                "left items never delay completion"
            );
            assert_eq!(
                sent.borrow().len(),
                if authority == Authority::Full { 7 } else { 2 }
            );
            let messages: Vec<_> = std::iter::from_fn(|| clx.rx.try_recv().ok()).collect();
            let results: Vec<_> = messages
                .iter()
                .filter_map(|m| match m {
                    EngineMessage::ClxSummary { results, .. } => Some(results),
                    _ => None,
                })
                .flatten()
                .collect();
            assert_eq!(
                results.len(),
                if authority == Authority::Full { 7 } else { 10 }
            );
            if authority == Authority::Own {
                assert!(
                    results[..2]
                        .iter()
                        .all(|r| r.outcome == ClxOutcome::LeftUnknownOwner)
                );
                assert_eq!(
                    results
                        .iter()
                        .filter(|r| r.outcome == ClxOutcome::LeftExternal)
                        .count(),
                    6
                );
                assert!(
                    results
                        .iter()
                        .filter(|r| matches!(
                            r.outcome,
                            ClxOutcome::LeftExternal | ClxOutcome::LeftUnknownOwner
                        ))
                        .all(|r| r.action.child_command_id.is_empty())
                );
            } else {
                assert!(results.iter().all(|r| r.outcome == ClxOutcome::Rejected));
            }
            assert!(
                results
                    .iter()
                    .filter(|r| r.outcome == ClxOutcome::Rejected)
                    .all(|r| !r.action.child_command_id.is_empty() && r.reason.is_some())
            );
        }
    }

    #[test]
    fn clx_accounts_snapshot_authority_and_unknowns_precede_all_chunks() {
        let sent = capture_trading_commands();
        let (cache, _) = cache_with_position("EXTERNAL");
        let mut clx = Clx::new(cache);
        let second = AccountDef {
            name: "SIM-002".into(),
            venue: "SIM2".into(),
            ..dev_account()
        };
        for n in 0..700 {
            clx_test_position(&clx, &format!("unknown-{n:04}"), Owner::Unknown, &second);
        }
        clx_test_position(&clx, "outside", Owner::External, &second);
        let mut settings = [
            ("SIM-001".into(), tickbrew_proto::AccountSettings::default()),
            (
                second.name.clone(),
                tickbrew_proto::AccountSettings {
                    authority: Authority::Own,
                    ..Default::default()
                },
            ),
        ]
        .into_iter()
        .collect::<std::collections::BTreeMap<_, _>>();
        let mut env = clx.env(Duration::ZERO);
        env.settings = Some(&settings);
        let mut run = clx_start(
            &PanicSpec {
                expires_at: None,
                command_id: "accounts".into(),
                accounts: vec![dev_account(), second],
                commands: Arc::clone(&clx.commands),
            },
            &env,
        );
        // Subsequent environment settings cannot change the run's accepted authority.
        settings.get_mut("SIM-002").unwrap().authority = Authority::Full;
        let mut env = clx.env(Duration::ZERO);
        env.settings = Some(&settings);
        assert!(!clx_step(&mut run, &env));
        assert!(clx_step(&mut run, &env));
        assert_eq!(
            sent.borrow()
                .iter()
                .filter(|c| matches!(c, TradingCommand::SubmitOrder(_)))
                .count(),
            1
        );
        let messages: Vec<_> = std::iter::from_fn(|| clx.rx.try_recv().ok()).collect();
        let chunks: Vec<_> = messages
            .iter()
            .filter(|m| matches!(m, EngineMessage::ClxSummary { .. }))
            .collect();
        assert!(chunks.len() > 1);
        for (index, chunk) in chunks.iter().enumerate() {
            assert!(
                tickbrew_proto::encode_engine(chunk).unwrap().len()
                    <= tickbrew_proto::MAX_LINE_BYTES
            );
            assert!(
                matches!(chunk, EngineMessage::ClxSummary {last, ..} if *last == (index + 1 == chunks.len()))
            );
        }
        let results: Vec<_> = chunks
            .iter()
            .flat_map(|m| match m {
                EngineMessage::ClxSummary { results, .. } => results.iter(),
                _ => unreachable!(),
            })
            .collect();
        assert_eq!(results.len(), 702);
        assert!(
            results[..700]
                .iter()
                .all(|r| r.outcome == ClxOutcome::LeftUnknownOwner)
        );
        assert_eq!(results[700].outcome, ClxOutcome::Unknown);
        assert_eq!(results[701].outcome, ClxOutcome::LeftExternal);
    }

    #[test]
    fn clx_own_leaves_unowned_without_waiting_or_sending() {
        let cancels = capture_cancels();
        let (cache, _) = cache_with_position("EXTERNAL");
        add_limit(&cache, "outside", "EXTERNAL");
        accepted(&cache, "outside");
        let mut clx = Clx::new(cache);
        let settings = [(
            "SIM-001".into(),
            tickbrew_proto::AccountSettings {
                authority: Authority::Own,
                ..Default::default()
            },
        )]
        .into_iter()
        .collect();
        let mut env = clx.env(LONG);
        env.settings = Some(&settings);
        let mut run = clx_start(
            &PanicSpec {
                expires_at: None,
                command_id: "own".into(),
                accounts: vec![dev_account()],
                commands: Arc::clone(&clx.commands),
            },
            &env,
        );
        assert!(
            cancels.borrow().is_empty(),
            "unowned orders must never be canceled"
        );
        for _ in 0..3 {
            if clx_step(&mut run, &env) {
                break;
            }
        }
        let messages: Vec<_> = std::iter::from_fn(|| clx.rx.try_recv().ok()).collect();
        let results: Vec<_> = messages
            .iter()
            .filter_map(|m| match m {
                EngineMessage::ClxSummary { results, .. } => Some(results),
                _ => None,
            })
            .flatten()
            .collect();
        assert_eq!(results.len(), 2);
        for result in results {
            assert_eq!(
                serde_json::to_value(result.outcome).unwrap(),
                "left_unknown_owner"
            );
            assert!(result.action.child_command_id.is_empty());
        }
    }

    #[test]
    fn panic_close_cancels_restored_reported_and_untagged_orders() {
        let seen = capture_cancels();
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        for id in ["reported", "untagged"] {
            let mut order = new_order(&test_order_params(id)).unwrap_or_else(|_| panic!("build"));
            if id == "untagged"
                && let OrderAny::Limit(ref mut o) = order
            {
                o.tags = None;
            }
            cache
                .borrow_mut()
                .add_order(order, None, None, false)
                .unwrap();
            accepted(&cache, id);
        }
        let mut clx = Clx::new(cache);
        let snapshots = rebuild_orders(
            &clx.cache.borrow(),
            &account_defs(&EngineConfig::dev()),
            &clx.commands,
            &clx.meta,
            &Watch::default(),
        )
        .unwrap();
        assert_eq!(snapshots.len(), 1);
        let _run = clx.start("clx-restored", Duration::from_secs(60));
        let plans = clx.plans();
        assert_eq!(plans.len(), 2);
        for id in ["reported", "untagged"] {
            let action = plans.iter().find(|a| a.target_id == id).unwrap();
            assert_eq!(
                action.order_command_id.as_deref(),
                if id == "reported" { Some("cmd") } else { None }
            );
        }
        let mut actual = seen.borrow().clone();
        actual.sort();
        assert_eq!(
            actual,
            vec![
                ("reported".into(), STRATEGY_ID.into()),
                ("untagged".into(), STRATEGY_ID.into())
            ]
        );
    }

    #[test]
    fn clx_cancel_timeout_starts_fresh_close_deadline() {
        for authority in [Authority::Own, Authority::Full] {
            let sent = capture_trading_commands();
            let (cache, position) = cache_with_position(STRATEGY_ID);
            add_limit(&cache, "unanswered", STRATEGY_ID);
            accepted(&cache, "unanswered");
            let mut clx = Clx::new(cache);
            let mut run = clx.start("panic", LONG);
            run.accounts[0].authority = authority;
            let deadline = Duration::from_secs(10);
            assert_eq!(sent.borrow().len(), 1);
            assert!(matches!(sent.borrow()[0], TradingCommand::CancelOrder(_)));
            run.accounts[0].since = std::time::Instant::now() - deadline;
            assert!(!clx_step(&mut run, &clx.env(deadline)));
            let closes: Vec<_> = sent
                .borrow()
                .iter()
                .filter_map(|c| match c {
                    TradingCommand::SubmitOrder(c) => Some((c.client_order_id, c.position_id)),
                    _ => None,
                })
                .collect();
            assert_eq!(closes.len(), 1, "{authority:?}");
            assert_eq!(closes[0].1, Some(PositionId::from(position.as_str())));
            assert!(!clx_step(&mut run, &clx.env(deadline)));
            fill_intent_test_close(&clx, closes[0].0, &position);
            assert!(clx_step(&mut run, &clx.env(deadline)));
            assert_eq!(sent.borrow().len(), 2);
            let results: Vec<_> = std::iter::from_fn(|| clx.rx.try_recv().ok())
                .filter_map(|m| match m {
                    EngineMessage::ClxSummary { results, .. } => Some(results),
                    _ => None,
                })
                .flatten()
                .collect();
            assert_eq!(results.len(), 2);
            assert!(results.iter().any(|r| r.action.target_id == "unanswered" && r.outcome == ClxOutcome::Unknown));
            assert!(
                results
                    .iter()
                    .any(|r| r.action.target_id == position && r.outcome == ClxOutcome::Closed)
            );
        }
    }

    #[test]
    fn clx_adopts_external_pending_cancel_after_acknowledgment() {
        let sent = capture_cancels();
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        add_limit(&cache, "external", "EXTERNAL");
        let mut clx = Clx::new(cache);
        let mut run = clx.start("panic", LONG);
        assert!(sent.borrow().is_empty());
        accepted(&clx.cache, "external");
        cancel_external(
            &CancelSpec {
                command_id: "single".into(),
                client_order_id: "external".into(),
                account: dev_account(),
                commands: clx.commands.clone(),
            },
            Authority::Full,
            &clx.env(LONG),
        );
        let id = ClientOrderId::from("external");
        clx.cache
            .borrow_mut()
            .update_order(&OrderEventAny::PendingCancel(
                nautilus_model::events::OrderPendingCancel::new(
                    TraderId::from("TICKBREW-001"),
                    StrategyId::from("EXTERNAL"),
                    instrument_id("SYN", "SIM1"),
                    id,
                    Some(AccountId::from("SIM1-001")),
                    UUID4::new(),
                    4u64.into(),
                    4u64.into(),
                    false,
                    Some(nautilus_model::identifiers::VenueOrderId::from(
                        "V-external",
                    )),
                ),
            ))
            .unwrap();
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert_eq!(sent.borrow().len(), 1);
        let plans = clx.plans();
        assert_eq!(plans.len(), 2);
        assert_eq!(plans[1].child_command_id, "single");
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert_eq!(sent.borrow().len(), 1);
        assert!(clx.rx.try_recv().is_err());
    }

    #[test]
    fn clx_own_expired_replanning_lists_without_sending() {
        for close_phase in [false, true] {
            let sent = capture_trading_commands();
            let (cache, _) = cache_with_position(STRATEGY_ID);
            let mut clx = Clx::new(cache);
            let mut run = clx.start("panic", LONG);
            run.accounts[0].authority = Authority::Own;
            run.accounts[0].phase = if close_phase {
                ClxPhase::Close
            } else {
                ClxPhase::Cancel
            };
            sent.borrow_mut().clear();
            add_limit(&clx.cache, "late-order", STRATEGY_ID);
            accepted(&clx.cache, "late-order");
            clx_test_position(&clx, "late-position", Owner::Tickbrew, &dev_account());
            let deadline = Duration::from_secs(10);
            run.accounts[0].since = std::time::Instant::now() - deadline;
            clx_step(&mut run, &clx.env(deadline));
            // At the cancel deadline the late order is canceled first, then both closes go out. Past the
            // close deadline nothing is sent.
            assert_eq!(sent.borrow().len(), if close_phase { 0 } else { 3 });
            assert!(sent.borrow().iter().enumerate().all(|(i, c)| if i == 0 {
                matches!(c, TradingCommand::CancelOrder(_))
            } else {
                matches!(c, TradingCommand::SubmitOrder(_))
            }));
            let plans = clx.plans();
            assert!(plans.iter().any(|a| a.target_id == "late-order"));
            for a in &run.accounts[0].acts {
                if !close_phase && a.action.target_id == "late-order" {
                    assert!(a.result.is_none());
                }
                if close_phase
                    && (a.action.target_id == "late-order" || a.action.target_id == "late-position")
                {
                    assert!(
                        a.result
                            .as_ref()
                            .unwrap()
                            .1
                            .as_ref()
                            .unwrap()
                            .contains("no ")
                    );
                }
            }
        }
    }

    #[test]
    fn clx_own_replanning_cancels_before_closes() {
        let sent = capture_trading_commands();
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let clx = Clx::new(cache);
        let mut run = clx.start("panic", LONG);
        run.accounts[0].authority = Authority::Own;
        run.accounts[0].phase = ClxPhase::Close;
        sent.borrow_mut().clear();
        add_limit(&clx.cache, "new-order", STRATEGY_ID);
        accepted(&clx.cache, "new-order");
        clx_test_position(&clx, "new-position", Owner::Tickbrew, &dev_account());
        clx_step(&mut run, &clx.env(LONG));
        assert!(matches!(
            sent.borrow().first(),
            Some(TradingCommand::CancelOrder(_))
        ));
        assert!(
            sent.borrow()
                .iter()
                .any(|c| matches!(c, TradingCommand::SubmitOrder(_)))
        );
    }

    #[test]
    fn clx_own_close_unacknowledged_reason_says_no_cancel_sent() {
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let clx = Clx::new(cache);
        let mut run = clx.start("panic", LONG);
        run.accounts[0].authority = Authority::Own;
        run.accounts[0].phase = ClxPhase::Close;
        add_limit(&clx.cache, "unacknowledged", STRATEGY_ID);
        clx_step(&mut run, &clx.env(Duration::ZERO));
        let act = run.accounts[0]
            .acts
            .iter()
            .find(|a| a.action.target_id == "unacknowledged")
            .unwrap();
        assert!(
            act.result
                .as_ref()
                .unwrap()
                .1
                .as_ref()
                .unwrap()
                .contains("no cancel was sent")
        );
    }

    #[test]
    fn external_order_cache_projection_and_cancel_rejection() {
        let seen = capture_cancels();
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        add_limit(&cache, "external", "EXTERNAL");
        accepted(&cache, "external");
        let mut clx = Clx::new(cache);
        let order = clx
            .cache
            .borrow()
            .order(&ClientOrderId::from("external"))
            .unwrap()
            .clone();
        let value = serde_json::to_value(external_order_message(
            &order,
            &dev_account(),
            &clx.commands,
        ))
        .unwrap();
        assert_eq!(value["state"], "working");
        assert_eq!(value["quantity"], order.quantity().to_string());
        assert_eq!(value["reduce_only"], order.is_reduce_only());
        assert!(value["cancel"].is_null());
        let spec = CancelSpec {
            command_id: "one".into(),
            client_order_id: "external".into(),
            account: dev_account(),
            commands: clx.commands.clone(),
        };
        cancel_external(&spec, Authority::Full, &clx.env(LONG));
        assert!(matches!(
            clx.rx.try_recv().unwrap(),
            EngineMessage::CommandReceived {
                duplicate: false,
                ..
            }
        ));
        let pending = serde_json::to_value(clx.rx.try_recv().unwrap()).unwrap();
        assert_eq!(pending["cancel"]["state"], "pending");
        assert_eq!(seen.borrow().len(), 1);
        cancel_external(
            &CancelSpec {
                command_id: "two".into(),
                ..spec.clone()
            },
            Authority::Full,
            &clx.env(LONG),
        );
        assert!(matches!(
            clx.rx.try_recv().unwrap(),
            EngineMessage::Error {
                code: ErrorCode::InvalidState,
                ..
            }
        ));
        cancel_denied(&clx.cache, "external", "venue verbatim");
        let order = clx
            .cache
            .borrow()
            .order(&ClientOrderId::from("external"))
            .unwrap()
            .clone();
        let rejected = serde_json::to_value(external_order_message(
            &order,
            &dev_account(),
            &clx.commands,
        ))
        .unwrap();
        assert_eq!(rejected["cancel"]["state"], "rejected");
        assert_eq!(rejected["cancel"]["reason"], "venue verbatim");
        assert_eq!(seen.borrow().len(), 1);
    }

    #[test]
    fn external_cancel_and_panic_share_one_dispatch_in_either_order() {
        for panic_first in [true, false] {
            let seen = capture_cancels();
            let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
            add_limit(&cache, "external", "EXTERNAL");
            accepted(&cache, "external");
            let mut clx = Clx::new(cache);
            let spec = CancelSpec {
                command_id: "single".into(),
                client_order_id: "external".into(),
                account: dev_account(),
                commands: clx.commands.clone(),
            };
            if panic_first {
                clx.start("panic", LONG);
            }
            cancel_external(&spec, Authority::Full, &clx.env(LONG));
            if !panic_first {
                clx.start("panic", LONG);
            }
            assert_eq!(seen.borrow().len(), 1);
            if panic_first {
                assert!(clx.rx.try_recv().is_ok());
                assert!(
                    std::iter::from_fn(|| clx.rx.try_recv().ok()).any(|m| matches!(
                        m,
                        EngineMessage::Error {
                            code: ErrorCode::InvalidState,
                            ..
                        }
                    ))
                );
            }
        }
    }

    #[test]
    fn external_reports_stop_cleanly_on_borrow_conflicts_and_fatal() {
        let _node_guard = REPORT_NODE.blocking_lock();
        for conflict in ["meta", "cache", "fatal"] {
            let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
            add_limit(&cache, "external", "EXTERNAL");
            accepted(&cache, "external");
            let mut clx = Clx::new(cache);
            let node = LiveNode::builder(TraderId::from("TICKBREW-001"), Environment::Sandbox)
                .unwrap()
                .build()
                .unwrap();
            let fatal = Fatal {
                message: Rc::default(),
                handle: node.handle(),
            };
            subscribe_external_reports(
                clx.meta.clone(),
                clx.cache.clone(),
                vec![dev_account()],
                clx.commands.clone(),
                clx.out.clone(),
                fatal.clone(),
            );
            let event = clx
                .cache
                .borrow()
                .order(&ClientOrderId::from("external"))
                .unwrap()
                .last_event()
                .clone();
            let meta_guard = (conflict == "meta").then(|| clx.meta.borrow_mut());
            let cache_guard = (conflict == "cache").then(|| clx.cache.borrow_mut());
            if conflict == "fatal" {
                fatal.raise("already stopped".into());
            }
            msgbus::publish_order_event("events.order.external".into(), &event);
            drop(meta_guard);
            drop(cache_guard);
            assert!(fatal.raised());
            let reason = fatal.message.borrow().clone().unwrap();
            assert!(reason.contains(match conflict {
                "meta" => "order table",
                "cache" => "order cache",
                _ => "already stopped",
            }));
            assert!(clx.rx.try_recv().is_err());
            msgbus::publish_order_event("events.order.external".into(), &event);
            assert!(clx.rx.try_recv().is_err());
        }
    }

    #[test]
    fn external_order_events_publish_current_cache_changes_and_terminal_states_once() {
        let _node_guard = REPORT_NODE.blocking_lock();
        for fill in [false, true] {
            let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
            add_limit(&cache, "external", "EXTERNAL");
            accepted(&cache, "external");
            let mut clx = Clx::new(cache);
            let node = LiveNode::builder(TraderId::from("TICKBREW-001"), Environment::Sandbox)
                .unwrap()
                .build()
                .unwrap();
            subscribe_external_reports(
                clx.meta.clone(),
                clx.cache.clone(),
                vec![dev_account()],
                clx.commands.clone(),
                clx.out.clone(),
                Fatal {
                    message: Rc::default(),
                    handle: node.handle(),
                },
            );
            let publish_last = || {
                let e = clx
                    .cache
                    .borrow()
                    .order(&ClientOrderId::from("external"))
                    .unwrap()
                    .last_event()
                    .clone();
                msgbus::publish_order_event("events.order.external".into(), &e);
            };
            publish_last();
            publish_last();
            let first = serde_json::to_value(clx.rx.try_recv().unwrap()).unwrap();
            assert_eq!(first["state"], "working");
            assert_eq!(first["price"], "99.00");
            assert!(clx.rx.try_recv().is_err());
            let event = OrderEventAny::Updated(nautilus_model::events::OrderUpdated::new(
                TraderId::from("TICKBREW-001"),
                StrategyId::from("EXTERNAL"),
                instrument_id("SYN", "SIM1"),
                ClientOrderId::from("external"),
                Quantity::from("2"),
                UUID4::new(),
                11u64.into(),
                11u64.into(),
                false,
                None,
                None,
                Some(Price::from("51.00")),
                None,
                None,
                false,
            ));
            clx.cache.borrow_mut().update_order(&event).unwrap();
            publish_last();
            let update = serde_json::to_value(clx.rx.try_recv().unwrap()).unwrap();
            assert_eq!(update["quantity"], "2");
            assert_eq!(update["price"], "51.00");
            let event = if fill {
                OrderEventAny::Filled(nautilus_model::events::OrderFilled::new(
                    TraderId::from("TICKBREW-001"),
                    StrategyId::from("EXTERNAL"),
                    instrument_id("SYN", "SIM1"),
                    ClientOrderId::from("external"),
                    nautilus_model::identifiers::VenueOrderId::from("V-external"),
                    AccountId::from("SIM1-001"),
                    nautilus_model::identifiers::TradeId::from("fill-external"),
                    OrderSide::Buy,
                    nautilus_model::enums::OrderType::Limit,
                    Quantity::from("2"),
                    Price::from("51.00"),
                    currency("USD").unwrap(),
                    nautilus_model::enums::LiquiditySide::Maker,
                    UUID4::new(),
                    12u64.into(),
                    12u64.into(),
                    false,
                    None,
                    None,
                    None,
                ))
            } else {
                OrderEventAny::Canceled(nautilus_model::events::OrderCanceled::new(
                    TraderId::from("TICKBREW-001"),
                    StrategyId::from("EXTERNAL"),
                    instrument_id("SYN", "SIM1"),
                    ClientOrderId::from("external"),
                    UUID4::new(),
                    12u64.into(),
                    12u64.into(),
                    false,
                    None,
                    None,
                    None,
                ))
            };
            clx.cache.borrow_mut().update_order(&event).unwrap();
            publish_last();
            let end = serde_json::to_value(clx.rx.try_recv().unwrap()).unwrap();
            assert_eq!(end["state"], if fill { "filled" } else { "canceled" });
            assert_eq!(end["filled_qty"], if fill { "2" } else { "0" });
            assert_eq!(end["ts_event"], 12);
            assert!(clx.rx.try_recv().is_err());
        }
    }

    #[test]
    fn external_cancel_refusals_send_nothing_under_own_and_full() {
        for authority in [Authority::Own, Authority::Full] {
            let seen = capture_cancels();
            let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
            add_limit(&cache, "foreign", "EXTERNAL");
            accepted(&cache, "foreign");
            let mut clx = Clx::new(cache);
            for (id, account, code) in [
                ("missing", dev_account(), ErrorCode::UnknownOrder),
                (
                    "foreign",
                    AccountDef {
                        name: "OTHER".into(),
                        venue: "OTHER".into(),
                        ..dev_account()
                    },
                    ErrorCode::UnknownOrder,
                ),
            ] {
                cancel_external(
                    &CancelSpec {
                        command_id: "refuse".into(),
                        client_order_id: id.into(),
                        account,
                        commands: clx.commands.clone(),
                    },
                    authority,
                    &clx.env(LONG),
                );
                assert!(
                    matches!(clx.rx.try_recv().unwrap(), EngineMessage::Error {code:c,..} if c == code)
                );
                assert!(clx.rx.try_recv().is_err());
            }
            if authority == Authority::Own {
                for started in [false, true] {
                    registry(&clx.commands).ownership.started = started;
                    cancel_external(
                        &CancelSpec {
                            command_id: "own".into(),
                            client_order_id: "foreign".into(),
                            account: dev_account(),
                            commands: clx.commands.clone(),
                        },
                        authority,
                        &clx.env(LONG),
                    );
                    assert!(matches!(
                        clx.rx.try_recv().unwrap(),
                        EngineMessage::Error {
                            code: ErrorCode::NotOwned,
                            ..
                        }
                    ));
                }
            }
            let event = OrderEventAny::Canceled(nautilus_model::events::OrderCanceled::new(
                TraderId::from("TICKBREW-001"),
                StrategyId::from("EXTERNAL"),
                instrument_id("SYN", "SIM1"),
                ClientOrderId::from("foreign"),
                UUID4::new(),
                12u64.into(),
                12u64.into(),
                false,
                None,
                None,
                None,
            ));
            clx.cache.borrow_mut().update_order(&event).unwrap();
            cancel_external(
                &CancelSpec {
                    command_id: "ended".into(),
                    client_order_id: "foreign".into(),
                    account: dev_account(),
                    commands: clx.commands.clone(),
                },
                authority,
                &clx.env(LONG),
            );
            assert!(matches!(
                clx.rx.try_recv().unwrap(),
                EngineMessage::Error {
                    code: ErrorCode::InvalidState,
                    ..
                }
            ));
            assert!(clx.rx.try_recv().is_err());
            assert!(seen.borrow().is_empty());
        }
    }

    const LONG: Duration = Duration::from_secs(60);

    #[test]
    fn an_order_without_a_venue_order_id_is_planned_and_canceled_only_after_the_venue_acknowledged_it()
     {
        let cancels = capture_cancels();
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        add_limit(&cache, "O-1", STRATEGY_ID);
        let mut clx = Clx::new(cache);
        let mut run = clx.start("clx", LONG);
        // Planned (an `Initialized` order is a working order), but no cancel yet: it has no venue order id.
        assert_eq!(clx.plans().len(), 1);
        assert!(cancels.borrow().is_empty());
        submitted(&clx.cache, "O-1");
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert!(cancels.borrow().is_empty(), "submitted is not acknowledged");
        accepted(&clx.cache, "O-1");
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert_eq!(
            *cancels.borrow(),
            vec![("O-1".to_string(), STRATEGY_ID.to_string())]
        );
        // The same order is not canceled twice by the steps that follow.
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert_eq!(cancels.borrow().len(), 1);
    }

    #[test]
    fn an_unacknowledged_order_at_the_deadline_is_unknown_and_no_cancel_was_sent() {
        let cancels = capture_cancels();
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        add_limit(&cache, "O-1", STRATEGY_ID);
        let mut clx = Clx::new(cache);
        let mut run = clx.start("clx", Duration::ZERO);
        let mut steps = 0;
        while !clx_step(&mut run, &clx.env(Duration::ZERO)) {
            steps += 1;
            assert!(steps < 5);
        }
        let mut results = Vec::new();
        while let Ok(msg) = clx.rx.try_recv() {
            if let EngineMessage::ClxSummary { results: r, .. } = msg {
                results.extend(r);
            }
        }
        assert_eq!(results[0].outcome, ClxOutcome::Unknown);
        assert!(
            results[0]
                .reason
                .as_deref()
                .unwrap()
                .contains("no cancel was sent")
        );
        assert!(cancels.borrow().is_empty());
    }

    #[test]
    fn an_external_order_is_canceled_once_under_its_own_strategy_and_a_cancel_denied_is_its_answer()
    {
        let cancels = capture_cancels();
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        add_limit(&cache, "X-1", "EXTERNAL");
        accepted(&cache, "X-1");
        let mut clx = Clx::new(cache);
        let mut first = clx.start("clx1", LONG);
        assert_eq!(
            *cancels.borrow(),
            vec![("X-1".to_string(), "EXTERNAL".to_string())],
            "the cancel carries the order's own strategy id"
        );
        // A second panic close while that cancel is in flight does not send another.
        let mut second = clx.start("clx2", LONG);
        assert_eq!(cancels.borrow().len(), 1);
        // The venue refuses the cancel: both panic closes report it, with the venue's reason.
        cancel_denied(&clx.cache, "X-1", "ORDER_NOT_FOUND");
        for run in [&mut first, &mut second] {
            let mut steps = 0;
            while !clx_step(run, &clx.env(LONG)) {
                steps += 1;
                assert!(steps < 5, "never ended");
            }
        }
        let mut reasons = Vec::new();
        while let Ok(msg) = clx.rx.try_recv() {
            if let EngineMessage::ClxSummary { results, .. } = msg {
                reasons.extend(results.into_iter().map(|r| (r.outcome, r.reason)));
            }
        }
        assert_eq!(
            reasons,
            vec![
                (ClxOutcome::Rejected, Some("ORDER_NOT_FOUND".to_string())),
                (ClxOutcome::Rejected, Some("ORDER_NOT_FOUND".to_string())),
            ]
        );
        // After that answer a new panic close is a new decision: it cancels again.
        let _third = clx.start("clx3", LONG);
        assert_eq!(cancels.borrow().len(), 2);
    }

    #[test]
    fn a_cancel_in_flight_of_the_client_keeps_its_command_id_in_the_plan_and_is_not_sent_again() {
        let cancels = capture_cancels();
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        add_limit(&cache, "O-1", STRATEGY_ID);
        accepted(&cache, "O-1");
        let mut clx = Clx::new(cache);
        registry(&clx.commands).orders.insert(
            "O-1".into(),
            OrderRecord {
                account: "SIM-001".into(),
                symbol: "SYN".into(),
                order_type: OrderType::Limit,
                closed: false,
                cancel: Some("client-cancel".into()),
                modify: None,
                converting: false,
                closes_position: None,
                close_origin: CloseOrigin::Client,
                command_id: "client-submit".into(),
            },
        );
        let _run = clx.start("clx", LONG);
        let plan = clx.plans();
        assert_eq!(plan.len(), 1);
        assert_eq!(plan[0].child_command_id, "client-cancel");
        assert!(cancels.borrow().is_empty());
    }

    fn pending_cancel_between_plan_and_send(client_cancel: Option<&str>) {
        let cancels = capture_cancels();
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        add_limit(&cache, "O-1", STRATEGY_ID);
        accepted(&cache, "O-1");
        let mut clx = Clx::new(cache);
        let id = ClientOrderId::from("O-1");
        registry(&clx.commands).orders.insert(
            id.to_string(),
            OrderRecord {
                account: "SIM-001".into(),
                symbol: "SYN".into(),
                order_type: OrderType::Limit,
                closed: false,
                cancel: None,
                modify: None,
                converting: false,
                closes_position: None,
                close_origin: CloseOrigin::Client,
                command_id: "client-submit".into(),
            },
        );
        clx.meta.borrow_mut().insert(
            id,
            OrderMeta::new(
                "client-submit",
                id.as_str(),
                &clx.commands,
                "SIM-001",
                "SYN",
                OrderType::Limit,
                StopInMarket::Reject,
            ),
        );
        let mut run = ClxRun {
            command_id: "clx".into(),
            commands: Arc::clone(&clx.commands),
            accounts: Vec::new(),
            children: 0,
        };
        let mut account = ClxAccount {
            recovery_seen: false,
            awaiting_catch_up: false,
            catch_up_seq: 0,
            planned: HashMap::new(),
            unchecked: None,
            authority: Authority::Full,
            def: dev_account(),
            phase: ClxPhase::Cancel,
            since: std::time::Instant::now(),
            acts: Vec::new(),
        };
        clx_plan_orders(&mut run, &mut account, &clx.env(LONG));
        let mut action = ClxAction {
            account: "SIM-001".into(),
            target: ClxTarget::Order,
            target_id: id.to_string(),
            symbol: "SYN".into(),
            child_command_id: "clx.1".into(),
            order_command_id: Some("client-submit".into()),
        };
        assert_eq!(account.acts.len(), 1);
        assert_eq!(account.acts[0].action, action);
        assert!(!account.acts[0].adopted);
        clx_announce(
            &run.command_id,
            vec![account.acts[0].action.clone()],
            &clx.env(LONG),
        );
        assert_eq!(
            clx.rx.try_recv().unwrap(),
            EngineMessage::ClxPlan {
                command_id: "clx".into(),
                actions: vec![action.clone()]
            }
        );
        run.accounts.push(account);

        // A cancel reaches NautilusTrader after the plan, before the panic close sends its cancel.
        if let Some(command_id) = client_cancel {
            let mut registry = registry(&clx.commands);
            registry.orders.get_mut(id.as_str()).unwrap().cancel = Some(command_id.into());
            registry.commands.insert(
                command_key(command_id),
                CommandEntry {
                    kind: CommandKind::Cancel,
                    client_order_id: id.to_string(),
                },
            );
        }
        let (strategy, instrument) = event_parts(&clx.cache, id.as_str());
        clx.cache
            .borrow_mut()
            .update_order(&OrderEventAny::PendingCancel(
                nautilus_model::events::OrderPendingCancel::new(
                    TraderId::from("TICKBREW-001"),
                    strategy,
                    instrument,
                    id,
                    Some(AccountId::from("SIM1-001")),
                    UUID4::new(),
                    UnixNanos::from(4u64),
                    UnixNanos::from(4u64),
                    false,
                    Some(nautilus_model::identifiers::VenueOrderId::from("V-O-1")),
                ),
            ))
            .unwrap();
        assert_eq!(
            clx.cache.borrow().order(&id).unwrap().status(),
            OrderStatus::PendingCancel
        );
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert!(
            cancels.borrow().is_empty(),
            "the in-flight cancel is never sent again"
        );
        let act = &run.accounts[0].acts[0];
        assert_eq!(
            act.action.child_command_id,
            client_cancel.unwrap_or("clx.1"),
            "the planned action must carry the in-flight client's cancel id when known"
        );
        assert_eq!(act.adopted, client_cancel.is_some());
        assert!(act.result.is_none());
        if let Some(command_id) = client_cancel {
            action.child_command_id = command_id.into();
            assert_eq!(
                clx.rx.try_recv().unwrap(),
                EngineMessage::ClxPlan {
                    command_id: "clx".into(),
                    actions: vec![action.clone()]
                }
            );
        }
        assert!(clx.rx.try_recv().is_err());
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert!(cancels.borrow().is_empty());
        assert!(clx.rx.try_recv().is_err());
        {
            let registry = registry(&clx.commands);
            assert_eq!(
                registry.orders[id.as_str()].cancel.as_deref(),
                client_cancel
            );
            assert!(!registry.commands.contains_key(&command_key("clx.1")));
        }

        // Only the authoritative terminal event settles the action.
        clx.cache
            .borrow_mut()
            .update_order(&OrderEventAny::Canceled(
                nautilus_model::events::OrderCanceled::new(
                    TraderId::from("TICKBREW-001"),
                    strategy,
                    instrument,
                    id,
                    UUID4::new(),
                    UnixNanos::from(5u64),
                    UnixNanos::from(5u64),
                    false,
                    None,
                    None,
                    None,
                ),
            ))
            .unwrap();
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert!(clx_step(&mut run, &clx.env(LONG)));
        assert_eq!(
            clx.rx.try_recv().unwrap(),
            EngineMessage::ClxSummary {
                incomplete_accounts: Vec::new(),
                command_id: "clx".into(),
                results: vec![ClxResult {
                    action,
                    outcome: ClxOutcome::Canceled,
                    reason: None
                }],
                last: true,
            }
        );
        assert!(clx.rx.try_recv().is_err());
        assert!(cancels.borrow().is_empty());
    }

    #[test]
    fn pending_cancel_with_a_client_id_between_plan_and_send_is_adopted() {
        pending_cancel_between_plan_and_send(Some("client-cancel"));
    }

    #[test]
    fn pending_cancel_without_a_client_id_between_plan_and_send_keeps_its_child_id() {
        pending_cancel_between_plan_and_send(None);
    }

    #[test]
    fn a_position_is_not_settled_while_the_orders_are_canceled_and_is_read_again_when_the_closes_begin()
     {
        let _cancels = capture_cancels();
        let (cache, position_id) = cache_with_position("EXTERNAL");
        add_limit(&cache, "O-1", STRATEGY_ID);
        accepted(&cache, "O-1");
        let mut clx = Clx::new(cache);
        let mut run = clx.start("clx", LONG);
        assert_eq!(clx.plans().len(), 2);
        // The position closes (a resting order filled) while the cancel is still unanswered.
        {
            let id = PositionId::from(position_id.as_str());
            let mut cache = clx.cache.borrow_mut();
            let mut position = cache.position(&id).unwrap().clone();
            let fill = nautilus_model::events::OrderFilled::new(
                TraderId::from("TICKBREW-001"),
                StrategyId::from("EXTERNAL"),
                position.instrument_id,
                ClientOrderId::from("X-2"),
                nautilus_model::identifiers::VenueOrderId::from("V-2"),
                AccountId::from("SIM1-001"),
                nautilus_model::identifiers::TradeId::from("T-2"),
                OrderSide::Sell,
                nautilus_model::enums::OrderType::Market,
                Quantity::from("2"),
                Price::from("100.00"),
                currency("USD").unwrap(),
                nautilus_model::enums::LiquiditySide::Taker,
                UUID4::new(),
                UnixNanos::from(5u64),
                UnixNanos::from(5u64),
                false,
                Some(id),
                None,
                None,
            );
            position.apply(&fill);
            cache.update_position(&position).unwrap();
        }
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        let account = &run.accounts[0];
        assert_eq!(account.phase, ClxPhase::Cancel);
        let position_act = account
            .acts
            .iter()
            .find(|a| a.action.target == ClxTarget::Position)
            .unwrap();
        assert!(
            position_act.result.is_none(),
            "a position is judged when the closes begin, not while the orders are canceled"
        );
        // The order ends: the closes begin and read the position fresh.
        clx.cache
            .borrow_mut()
            .update_order(&OrderEventAny::Canceled(
                nautilus_model::events::OrderCanceled::new(
                    TraderId::from("TICKBREW-001"),
                    StrategyId::from(STRATEGY_ID),
                    instrument_id("SYN", "SIM1"),
                    ClientOrderId::from("O-1"),
                    UUID4::new(),
                    UnixNanos::from(6u64),
                    UnixNanos::from(6u64),
                    false,
                    None,
                    None,
                    None,
                ),
            ))
            .unwrap();
        let mut steps = 0;
        while !clx_step(&mut run, &clx.env(LONG)) {
            steps += 1;
            assert!(steps < 5);
        }
        let position_act = run.accounts[0]
            .acts
            .iter()
            .find(|a| a.action.target == ClxTarget::Position)
            .unwrap();
        let (outcome, reason) = position_act.result.clone().unwrap();
        assert_eq!(outcome, ClxOutcome::Closed);
        assert!(
            reason
                .unwrap()
                .contains("already closed when the closes began")
        );
    }

    #[test]
    fn a_close_reserved_but_not_started_yet_is_adopted_and_never_doubled() {
        let _cancels = capture_cancels();
        let (cache, position_id) = cache_with_position("EXTERNAL");
        let mut clx = Clx::new(cache);
        // The server reserved the single close; the node thread has not started it (no order meta, no order).
        registry(&clx.commands).orders.insert(
            "O-close".into(),
            OrderRecord {
                account: "SIM-001".into(),
                symbol: String::new(),
                order_type: OrderType::Market,
                closed: false,
                cancel: None,
                modify: None,
                converting: false,
                closes_position: Some(position_id.clone()),
                close_origin: CloseOrigin::Client,
                command_id: "client-close".into(),
            },
        );
        let mut run = clx.start("clx", LONG);
        let plan = clx.plans();
        assert_eq!(plan.len(), 1);
        assert_eq!(plan[0].child_command_id, "client-close");
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert!(
            clx.cache
                .borrow()
                .orders(None, None, None, None, None)
                .is_empty(),
            "the panic close sent no close of its own beside the client's"
        );
        let ClxWatch::Position { close, .. } = &run.accounts[0].acts[0].watch else {
            panic!("a position action");
        };
        assert_eq!(
            close.as_ref().map(ToString::to_string).as_deref(),
            Some("O-close")
        );
    }

    #[test]
    fn a_close_in_flight_that_ends_without_closing_the_position_is_followed_by_a_close_with_a_new_command_id()
     {
        let _cancels = capture_cancels();
        let (cache, position_id) = cache_with_position("EXTERNAL");
        let mut clx = Clx::new(cache);
        let record = || OrderRecord {
            account: "SIM-001".into(),
            symbol: String::new(),
            order_type: OrderType::Market,
            closed: false,
            cancel: None,
            modify: None,
            converting: false,
            closes_position: Some(position_id.clone()),
            close_origin: CloseOrigin::Client,
            command_id: "client-close".into(),
        };
        // 1. It ended before the closes began: the position gets a close under a fresh id, announced again.
        registry(&clx.commands)
            .orders
            .insert("O-close".into(), record());
        let mut run = clx.start("clx", LONG);
        assert_eq!(clx.plans()[0].child_command_id, "client-close");
        registry(&clx.commands)
            .orders
            .get_mut("O-close")
            .unwrap()
            .closed = true;
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        let replanned = clx.plans();
        assert_eq!(replanned.len(), 1, "{replanned:?}");
        assert_eq!(replanned[0].child_command_id, "clx.1");
        let own = clx
            .cache
            .borrow()
            .orders(None, None, None, None, None)
            .iter()
            .map(|o| o.client_order_id().to_string())
            .collect::<Vec<_>>();
        assert_eq!(own.len(), 1, "one close of the panic close's own");
        assert_eq!(
            clx.meta
                .borrow()
                .get(&ClientOrderId::from(own[0].as_str()))
                .unwrap()
                .command_id,
            "clx.1"
        );
        // 2. The client's close vanishes during the close phase (refused before NautilusTrader had it): its
        // action ends `rejected`, and the panic close closes the position under a new action.
        let (cache, position_id) = cache_with_position("EXTERNAL");
        let mut clx = Clx::new(cache);
        registry(&clx.commands).orders.insert("O-close".into(), {
            let mut r = record();
            r.closes_position = Some(position_id.clone());
            r
        });
        let mut run = clx.start("clx", LONG);
        let _ = clx.plans();
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert!(
            clx.cache
                .borrow()
                .orders(None, None, None, None, None)
                .is_empty()
        );
        registry(&clx.commands).orders.remove("O-close");
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        let acts = &run.accounts[0].acts;
        assert_eq!(acts.len(), 2);
        assert_eq!(acts[0].result.as_ref().unwrap().0, ClxOutcome::Rejected);
        assert_eq!(acts[0].action.child_command_id, "client-close");
        assert_eq!(acts[1].action.child_command_id, "clx.1");
        assert_eq!(clx.plans()[0].child_command_id, "clx.1");
        assert_eq!(
            clx.cache
                .borrow()
                .orders(None, None, None, None, None)
                .len(),
            1
        );
    }

    #[test]
    fn a_conversion_step_of_an_account_under_a_panic_close_submits_no_market_order() {
        let _cancels = capture_cancels();
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        add_limit(&cache, "O-1", STRATEGY_ID);
        let accounts = vec![dev_account()];
        let (out, mut rx) = mpsc::unbounded_channel();
        let out = Output::Test(out);
        let commands = Commands::default();
        let meta = Meta::default();
        meta.borrow_mut().insert(
            ClientOrderId::from("O-1"),
            OrderMeta::new(
                "stop-cmd",
                "O-1",
                &commands,
                "SIM-001",
                "SYN",
                OrderType::Stop,
                StopInMarket::Market,
            ),
        );
        let job = || Job::Start {
            order: ClientOrderId::from("O-1"),
            cause: "stop-cmd".into(),
            submit: true,
        };
        let under_clx = vec!["SIM-001".to_string()];
        let env = Env {
            cache: &cache,
            trader_id: TraderId::from("TICKBREW-001"),
            meta: &meta,
            accounts: &accounts,
            out: &out,
            panic_accounts: &under_clx,
        };
        convert(job(), &env).unwrap();
        let EngineMessage::Conversion { stage, reason, .. } = rx.try_recv().unwrap() else {
            panic!("a conversion line");
        };
        assert_eq!(stage, ConversionStage::Aborted);
        assert_eq!(reason.as_deref(), Some("panic_close"));
        assert_eq!(cache.borrow().orders(None, None, None, None, None).len(), 1);
        assert_eq!(
            *meta.borrow()[&ClientOrderId::from("O-1")]
                .conversion
                .borrow(),
            Conversion::PanicAborted
        );
        // Even once the panic close ends, a step already aborted by it cannot submit anything later.
        let env = Env {
            panic_accounts: &[],
            ..env
        };
        convert(job(), &env).unwrap();
        assert_eq!(cache.borrow().orders(None, None, None, None, None).len(), 1);
        assert!(rx.try_recv().is_err());
        // A fresh conversion outside a panic close still submits normally.
        add_limit(&cache, "O-2", STRATEGY_ID);
        meta.borrow_mut().insert(
            ClientOrderId::from("O-2"),
            OrderMeta::new(
                "stop-cmd-2",
                "O-2",
                &commands,
                "SIM-001",
                "SYN",
                OrderType::Stop,
                StopInMarket::Market,
            ),
        );
        convert(
            Job::Start {
                order: ClientOrderId::from("O-2"),
                cause: "stop-cmd-2".into(),
                submit: true,
            },
            &env,
        )
        .unwrap();
        assert_eq!(cache.borrow().orders(None, None, None, None, None).len(), 3);
    }

    fn open_close_record(position_id: &str, command_id: &str) -> OrderRecord {
        OrderRecord {
            account: "SIM-001".into(),
            symbol: String::new(),
            order_type: OrderType::Market,
            closed: false,
            cancel: None,
            modify: None,
            converting: false,
            closes_position: Some(position_id.into()),
            close_origin: CloseOrigin::Client,
            command_id: command_id.into(),
        }
    }

    /// Registers a stop of the account with the node (`meta`) and the server (`registry`) in `state`.
    fn track_stop(clx: &Clx, id: &str, command_id: &str, state: Conversion, converting: bool) {
        let meta = OrderMeta::new(
            command_id,
            id,
            &clx.commands,
            "SIM-001",
            "SYN",
            OrderType::Stop,
            StopInMarket::Market,
        );
        *meta.conversion.borrow_mut() = state;
        clx.meta.borrow_mut().insert(ClientOrderId::from(id), meta);
        registry(&clx.commands).orders.insert(
            id.into(),
            OrderRecord {
                account: "SIM-001".into(),
                symbol: "SYN".into(),
                order_type: OrderType::Stop,
                closed: false,
                cancel: None,
                modify: None,
                converting,
                closes_position: None,
                close_origin: CloseOrigin::Client,
                command_id: command_id.into(),
            },
        );
    }

    /// The `conversion` lines sent so far, as `(stage, cause_command_id, route, reason)`.
    fn conversion_lines(
        clx: &mut Clx,
    ) -> Vec<(ConversionStage, String, ConversionRoute, Option<String>)> {
        let mut lines = Vec::new();
        while let Ok(msg) = clx.rx.try_recv() {
            if let EngineMessage::Conversion {
                stage,
                cause_command_id,
                route,
                reason,
                ..
            } = msg
            {
                lines.push((stage, cause_command_id, route, reason));
            }
        }
        lines
    }

    fn conversion_of(clx: &Clx, id: &str) -> Conversion {
        clx.meta.borrow()[&ClientOrderId::from(id)]
            .conversion
            .borrow()
            .clone()
    }

    /// Runs `job` as the node thread does once the panic close is over (`panic_accounts` empty).
    fn convert_after_the_panic_close(clx: &Clx, job: Job) {
        let accounts = vec![dev_account()];
        let env = Env {
            cache: &clx.cache,
            trader_id: TraderId::from("TICKBREW-001"),
            meta: &clx.meta,
            accounts: &accounts,
            out: &clx.out,
            panic_accounts: &[],
        };
        convert(job, &env).unwrap();
    }

    /// Two working stops of `SIM-001`: `O-1` converting `cancel_first` (the engine's cancel is in flight) and
    /// `O-2` whose conversion job is still queued.
    fn clx_with_two_converting_stops() -> Clx {
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        for id in ["O-1", "O-2"] {
            add_limit(&cache, id, STRATEGY_ID);
            accepted(&cache, id);
        }
        let clx = Clx::new(cache);
        track_stop(
            &clx,
            "O-1",
            "stop-1",
            Conversion::Waiting {
                cause: "modify-1".into(),
            },
            true,
        );
        track_stop(
            &clx,
            "O-2",
            "stop-2",
            Conversion::Queued {
                cause: "modify-2".into(),
                submit: false,
            },
            true,
        );
        clx
    }

    #[test]
    fn a_panic_close_aborts_every_conversion_in_progress_and_no_queued_step_places_a_market_order()
    {
        let cancels = capture_cancels();
        let mut clx = clx_with_two_converting_stops();
        let _run = clx.start("clx", LONG);
        let mut lines = conversion_lines(&mut clx);
        lines.sort_by(|a, b| a.1.cmp(&b.1));
        assert_eq!(
            lines,
            vec![
                (
                    ConversionStage::Aborted,
                    "modify-1".to_string(),
                    ConversionRoute::CancelFirst,
                    Some("panic_close".to_string())
                ),
                (
                    ConversionStage::Aborted,
                    "modify-2".to_string(),
                    ConversionRoute::CancelFirst,
                    Some("panic_close".to_string())
                ),
            ]
        );
        assert_eq!(conversion_of(&clx, "O-1"), Conversion::PanicAborted);
        assert_eq!(conversion_of(&clx, "O-2"), Conversion::PanicAborted);
        // The engine's own cancel of O-1 is in flight and is awaited; O-2 had sent none, so the panic close
        // cancels it.
        assert_eq!(
            *cancels.borrow(),
            vec![("O-2".to_string(), STRATEGY_ID.to_string())]
        );
        // The steps still queued, during the panic close and after it, place nothing and say nothing more.
        for job in [
            Job::Canceled {
                order: ClientOrderId::from("O-1"),
                cause: "modify-1".into(),
                leaves: Some("1".into()),
            },
            Job::Start {
                order: ClientOrderId::from("O-2"),
                cause: "modify-2".into(),
                submit: false,
            },
            Job::Start {
                order: ClientOrderId::from("O-1"),
                cause: "modify-1".into(),
                submit: true,
            },
        ] {
            convert_after_the_panic_close(&clx, job);
        }
        assert_eq!(
            clx.cache
                .borrow()
                .orders(None, None, None, None, None)
                .len(),
            2,
            "no market order was placed"
        );
        assert!(conversion_lines(&mut clx).is_empty());
    }

    #[test]
    fn an_offline_account_aborts_its_conversions_at_once_too() {
        let _cancels = capture_cancels();
        let mut clx = clx_with_two_converting_stops();
        let clock: Rc<RefCell<dyn nautilus_common::clock::Clock>> =
            Rc::new(RefCell::new(nautilus_common::clock::VirtualClock::new()));
        let mut engine = nautilus_execution::engine::ExecutionEngine::new(
            Rc::clone(&clock),
            Rc::clone(&clx.cache),
            None,
        );
        engine
            .register_client(Box::new(
                nautilus_execution::engine::stubs::StubExecutionClient::new(
                    ClientId::new("SIM1"),
                    AccountId::from("SIM1-001"),
                    Venue::new("SIM1"),
                    OmsType::Hedging,
                    Some(clock),
                ),
            ))
            .unwrap();
        clx.exec = Some(Rc::new(RefCell::new(engine)));
        let mut run = clx.start("clx", LONG);
        // Offline: the run is over at once and nothing was sent, yet the conversions were aborted.
        assert_eq!(conversion_lines(&mut clx).len(), 2);
        assert_eq!(conversion_of(&clx, "O-1"), Conversion::PanicAborted);
        assert_eq!(conversion_of(&clx, "O-2"), Conversion::PanicAborted);
        assert!(clx_active_accounts(std::slice::from_ref(&run)).is_empty());
        convert_after_the_panic_close(
            &clx,
            Job::Canceled {
                order: ClientOrderId::from("O-1"),
                cause: "modify-1".into(),
                leaves: Some("1".into()),
            },
        );
        assert_eq!(
            clx.cache
                .borrow()
                .orders(None, None, None, None, None)
                .len(),
            2
        );
        // The summary reports both orders as not canceled (not_closed), with the reason.
        assert!(clx_step(&mut run, &clx.env(LONG)));
        let mut results = Vec::new();
        while let Ok(msg) = clx.rx.try_recv() {
            if let EngineMessage::ClxSummary { results: r, .. } = msg {
                results.extend(r);
            }
        }
        assert_eq!(results.len(), 2);
        assert!(results.iter().all(|r| r.outcome == ClxOutcome::NotClosed));
        assert!(
            results
                .iter()
                .all(|r| r.reason.as_deref().unwrap().contains("not connected"))
        );
    }

    /// The venue's cancel answer queues the market step before the driver handles the panic close.
    fn clx_with_a_queued_cancel_step() -> (Clx, mpsc::UnboundedReceiver<Job>) {
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        add_limit(&cache, "O-1", STRATEGY_ID);
        accepted(&cache, "O-1");
        let clx = Clx::new(cache);
        track_stop(
            &clx,
            "O-1",
            "stop-1",
            Conversion::Waiting {
                cause: "modify-1".into(),
            },
            true,
        );
        clx.cache
            .borrow_mut()
            .update_order(&OrderEventAny::Canceled(
                nautilus_model::events::OrderCanceled::new(
                    TraderId::from("TICKBREW-001"),
                    StrategyId::from(STRATEGY_ID),
                    instrument_id("SYN", "SIM1"),
                    ClientOrderId::from("O-1"),
                    UUID4::new(),
                    UnixNanos::from(4u64),
                    UnixNanos::from(4u64),
                    false,
                    None,
                    None,
                    None,
                ),
            ))
            .unwrap();
        let (jobs_tx, jobs_rx) = mpsc::unbounded_channel();
        {
            let cache = clx.cache.borrow();
            let order = cache.order(&ClientOrderId::from("O-1")).unwrap();
            let history = order.events();
            let meta = clx.meta.borrow();
            let m = &meta[&ClientOrderId::from("O-1")];
            let msg = report(&history, history.len() - 1, m).unwrap().unwrap();
            let job = conversion_job(&msg, m).unwrap();
            assert!(matches!(job, Job::Canceled { .. }));
            jobs_tx.send(job).unwrap();
        }
        (clx, jobs_rx)
    }

    fn capture_trading_commands() -> Rc<RefCell<Vec<TradingCommand>>> {
        let dispatched = Rc::new(RefCell::new(Vec::new()));
        for endpoint in [
            MessagingSwitchboard::risk_engine_execute(),
            MessagingSwitchboard::exec_engine_execute(),
            MessagingSwitchboard::order_emulator_execute(),
        ] {
            let dispatched = Rc::clone(&dispatched);
            msgbus::register_trading_command_endpoint(
                endpoint,
                nautilus_common::msgbus::TypedIntoHandler::from(move |cmd: TradingCommand| {
                    dispatched.borrow_mut().push(cmd);
                }),
            );
        }
        dispatched
    }

    fn assert_queued_cancel_aborted_by_panic_close(offline: bool, finish_before_drain: bool) {
        let dispatched = capture_trading_commands();
        let (mut clx, mut jobs_rx) = clx_with_a_queued_cancel_step();
        if offline {
            let clock: Rc<RefCell<dyn nautilus_common::clock::Clock>> =
                Rc::new(RefCell::new(nautilus_common::clock::VirtualClock::new()));
            let mut engine = nautilus_execution::engine::ExecutionEngine::new(
                Rc::clone(&clock),
                Rc::clone(&clx.cache),
                None,
            );
            engine
                .register_client(Box::new(
                    nautilus_execution::engine::stubs::StubExecutionClient::new(
                        ClientId::new("SIM1"),
                        AccountId::from("SIM1-001"),
                        Venue::new("SIM1"),
                        OmsType::Hedging,
                        Some(clock),
                    ),
                ))
                .unwrap();
            clx.exec = Some(Rc::new(RefCell::new(engine)));
        }
        let mut run = clx.start("clx", LONG);
        let aborted_at_start = conversion_lines(&mut clx);
        if finish_before_drain {
            for _ in 0..3 {
                if clx_step(&mut run, &clx.env(LONG)) {
                    break;
                }
            }
        }
        let under_clx = clx_active_accounts(std::slice::from_ref(&run));
        assert_eq!(under_clx.is_empty(), offline || finish_before_drain);
        run_queued_jobs(
            &mut jobs_rx,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &[dev_account()],
            &clx.out,
            &under_clx,
        )
        .unwrap();
        assert!(jobs_rx.try_recv().is_err());
        assert!(dispatched.borrow().is_empty(), "nothing was dispatched");
        assert_eq!(
            clx.cache
                .borrow()
                .orders(None, None, None, None, None)
                .len(),
            1,
            "no market order was placed"
        );
        assert_eq!(
            aborted_at_start,
            vec![(
                ConversionStage::Aborted,
                "modify-1".into(),
                ConversionRoute::CancelFirst,
                Some("panic_close".into()),
            )],
            "the queued market step must be aborted at the source by clx_start"
        );
        assert!(
            conversion_lines(&mut clx).is_empty(),
            "no further conversion line"
        );
        let registry = registry(&clx.commands);
        assert!(!registry.orders["O-1"].converting);
        assert_eq!(registry.orders.len(), 1, "no market order was registered");
    }

    #[test]
    fn a_queued_cancel_before_panic_close_on_an_offline_account_never_submits_a_market_order() {
        assert_queued_cancel_aborted_by_panic_close(true, false);
    }

    #[test]
    fn a_queued_cancel_before_panic_close_on_an_online_account_is_aborted_at_start() {
        assert_queued_cancel_aborted_by_panic_close(false, false);
    }

    #[test]
    fn a_queued_cancel_before_panic_close_that_finishes_before_the_drain_never_submits() {
        assert_queued_cancel_aborted_by_panic_close(false, true);
    }

    #[test]
    fn a_canceled_conversion_step_under_panic_close_stays_aborted_afterwards() {
        let dispatched = capture_trading_commands();
        let (mut clx, mut jobs_rx) = clx_with_a_queued_cancel_step();
        let accounts = [dev_account()];
        let under_clx = ["SIM-001".to_string()];
        let env = Env {
            cache: &clx.cache,
            trader_id: TraderId::from("TICKBREW-001"),
            meta: &clx.meta,
            accounts: &accounts,
            out: &clx.out,
            panic_accounts: &under_clx,
        };
        assert_ne!(conversion_of(&clx, "O-1"), Conversion::PanicAborted);
        convert(jobs_rx.try_recv().unwrap(), &env).unwrap();
        assert_eq!(
            conversion_lines(&mut clx),
            vec![(
                ConversionStage::Aborted,
                "modify-1".into(),
                ConversionRoute::CancelFirst,
                Some("panic_close".into()),
            )]
        );
        assert!(!registry(&clx.commands).orders["O-1"].converting);
        assert_eq!(
            clx.cache
                .borrow()
                .orders(None, None, None, None, None)
                .len(),
            1
        );
        convert_after_the_panic_close(
            &clx,
            Job::Canceled {
                order: ClientOrderId::from("O-1"),
                cause: "modify-1".into(),
                leaves: Some("1".into()),
            },
        );
        assert_eq!(
            clx.cache
                .borrow()
                .orders(None, None, None, None, None)
                .len(),
            1
        );
        assert!(conversion_lines(&mut clx).is_empty());
        assert!(dispatched.borrow().is_empty());
        assert_eq!(registry(&clx.commands).orders.len(), 1);
    }

    #[test]
    fn a_not_connected_client_reports_its_positions_and_orders_as_not_closed_and_sends_nothing() {
        let cancels = capture_cancels();
        let (cache, _position_id) = cache_with_position("EXTERNAL");
        add_limit(&cache, "O-1", STRATEGY_ID);
        accepted(&cache, "O-1");
        let mut clx = Clx::new(cache);
        let clock: Rc<RefCell<dyn nautilus_common::clock::Clock>> =
            Rc::new(RefCell::new(nautilus_common::clock::VirtualClock::new()));
        let mut engine = nautilus_execution::engine::ExecutionEngine::new(
            Rc::clone(&clock),
            Rc::clone(&clx.cache),
            None,
        );
        engine
            .register_client(Box::new(
                nautilus_execution::engine::stubs::StubExecutionClient::new(
                    ClientId::new("SIM1"),
                    AccountId::from("SIM1-001"),
                    Venue::new("SIM1"),
                    OmsType::Hedging,
                    Some(clock),
                ),
            ))
            .unwrap();
        clx.exec = Some(Rc::new(RefCell::new(engine)));
        let mut run = clx.start("clx", LONG);
        assert_eq!(clx.plans().len(), 2, "both are planned");
        assert!(clx_step(&mut run, &clx.env(LONG)), "over at once");
        let mut results = Vec::new();
        while let Ok(msg) = clx.rx.try_recv() {
            if let EngineMessage::ClxSummary { results: r, .. } = msg {
                results.extend(r);
            }
        }
        assert_eq!(results.len(), 2);
        assert!(results.iter().all(|r| r.outcome == ClxOutcome::NotClosed));
        assert!(
            results
                .iter()
                .all(|r| r.reason.as_deref().unwrap().contains("not connected"))
        );
        assert!(cancels.borrow().is_empty(), "no cancel was sent");
        assert!(
            clx.cache
                .borrow()
                .orders(None, None, None, None, None)
                .len()
                == 1,
            "no close was sent"
        );
    }

    #[test]
    fn the_cancel_a_panic_close_takes_over_from_a_queued_conversion_keeps_its_command_id_and_can_be_refused()
     {
        let _cancels = capture_cancels();
        let clx = clx_with_two_converting_stops();
        let mut clx = clx;
        let _run = clx.start("clx", LONG);
        let child = clx
            .plans()
            .into_iter()
            .find(|a| a.target_id == "O-2")
            .unwrap()
            .child_command_id;
        // The stop is no longer `converting`; the panic close's cancel is the one in flight.
        {
            let registry = registry(&clx.commands);
            let record = &registry.orders["O-2"];
            assert!(!record.converting);
            assert_eq!(record.cancel.as_deref(), Some(child.as_str()));
        }
        let meta = clx.meta.borrow();
        let o2 = &meta[&ClientOrderId::from("O-2")];
        // Its events answer the panic close's child command.
        assert_eq!(
            o2.settle(OrderEventKind::PendingCancel, false).as_deref(),
            Some(child.as_str())
        );
        // The venue refuses the cancel (the order stays open): the order is free for a client's cancel.
        assert_eq!(
            o2.settle(OrderEventKind::CancelRejected, false).as_deref(),
            Some(child.as_str())
        );
        let registry = registry(&clx.commands);
        assert_eq!(registry.orders["O-2"].cancel, None);
        assert!(!registry.orders["O-2"].converting);
    }

    #[test]
    fn a_conversion_step_of_an_account_under_a_panic_close_frees_the_order_it_aborts() {
        let _cancels = capture_cancels();
        let clx = clx_with_two_converting_stops();
        let accounts = vec![dev_account()];
        let under_clx = vec!["SIM-001".to_string()];
        let env = Env {
            cache: &clx.cache,
            trader_id: TraderId::from("TICKBREW-001"),
            meta: &clx.meta,
            accounts: &accounts,
            out: &clx.out,
            panic_accounts: &under_clx,
        };
        // A conversion that began after the panic close did (no abort at its start): both kinds of start.
        for (id, submit) in [("O-1", false), ("O-2", true)] {
            set_queued(&clx, id, submit);
            convert(
                Job::Start {
                    order: ClientOrderId::from(id),
                    cause: "cause".into(),
                    submit,
                },
                &env,
            )
            .unwrap();
            assert!(
                !registry(&clx.commands).orders[id].converting,
                "{id} can be canceled or modified again"
            );
            assert_eq!(conversion_of(&clx, id), Conversion::PanicAborted);
        }
        assert_eq!(
            clx.cache
                .borrow()
                .orders(None, None, None, None, None)
                .len(),
            2
        );
    }

    fn set_queued(clx: &Clx, id: &str, submit: bool) {
        *clx.meta.borrow()[&ClientOrderId::from(id)]
            .conversion
            .borrow_mut() = Conversion::Queued {
            cause: "cause".into(),
            submit,
        };
        registry(&clx.commands)
            .orders
            .get_mut(id)
            .unwrap()
            .converting = true;
    }

    #[test]
    fn a_close_reserved_between_the_check_and_the_send_is_adopted_and_no_second_close_is_sent() {
        let _cancels = capture_cancels();
        let (cache, position_id) = cache_with_position("EXTERNAL");
        let clx = Clx::new(cache);
        // The client's close is reserved by the server after the panic close looked: `clx_send_close` is the
        // one place that checks and reserves, under one lock.
        registry(&clx.commands).orders.insert(
            "O-client".into(),
            open_close_record(&position_id, "client-close"),
        );
        let run = ClxRun {
            command_id: "clx".into(),
            commands: Arc::clone(&clx.commands),
            accounts: Vec::new(),
            children: 0,
        };
        let sent = clx_send_close(
            &run,
            &dev_account(),
            &PositionId::from(position_id.as_str()),
            "clx.1",
            &clx.env(LONG),
        )
        .unwrap();
        let CloseSent::Adopted(id, command) = sent else {
            panic!("the open close of the client was adopted");
        };
        assert_eq!(id.as_str(), "O-client");
        assert_eq!(command, "client-close");
        assert!(
            clx.cache
                .borrow()
                .orders(None, None, None, None, None)
                .is_empty()
        );
        assert_eq!(registry(&clx.commands).orders.len(), 1);
    }

    #[test]
    fn two_panic_closes_that_adopted_one_rejected_client_close_send_exactly_one_close() {
        let _cancels = capture_cancels();
        let (cache, position_id) = cache_with_position("EXTERNAL");
        let mut clx = Clx::new(cache);
        registry(&clx.commands).orders.insert(
            "O-close".into(),
            open_close_record(&position_id, "client-close"),
        );
        let mut run1 = clx.start("clx1", LONG);
        let mut run2 = clx.start("clx2", LONG);
        assert_eq!(clx.plans().len(), 2);
        assert!(!clx_step(&mut run1, &clx.env(LONG)));
        assert!(!clx_step(&mut run2, &clx.env(LONG)));
        // The client's close is refused before NautilusTrader had it.
        registry(&clx.commands).orders.remove("O-close");
        assert!(!clx_step(&mut run1, &clx.env(LONG)));
        assert!(!clx_step(&mut run2, &clx.env(LONG)));
        let closes = clx
            .cache
            .borrow()
            .orders(None, None, None, None, None)
            .len();
        assert_eq!(closes, 1, "one close of the position, not one per run");
        let open: Vec<_> = registry(&clx.commands)
            .orders
            .values()
            .filter(|o| !o.closed && o.closes_position.is_some())
            .map(|o| o.command_id.clone())
            .collect();
        assert_eq!(open, vec!["clx1.1".to_string()]);
        // The second run says so: its action carries the first run's command id (the last announcement wins).
        let plans = clx.plans();
        let last_of_run2 = plans
            .iter()
            .rev()
            .find(|a| a.target == ClxTarget::Position && a.child_command_id != "client-close")
            .unwrap();
        assert!(
            ["clx1.1", "clx2.1"].contains(&last_of_run2.child_command_id.as_str()),
            "{last_of_run2:?}"
        );
        let second = run2.accounts[0]
            .acts
            .iter()
            .find(|a| a.action.child_command_id == "clx1.1")
            .expect("the second run adopted the close of the first");
        assert!(second.adopted);
    }

    #[test]
    fn no_follow_up_close_is_sent_once_the_phase_deadline_has_passed() {
        let _cancels = capture_cancels();
        let (cache, position_id) = cache_with_position("EXTERNAL");
        let mut clx = Clx::new(cache);
        registry(&clx.commands).orders.insert(
            "O-close".into(),
            open_close_record(&position_id, "client-close"),
        );
        let mut run = clx.start("clx", LONG);
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        registry(&clx.commands).orders.remove("O-close");
        // The close phase is already late: the follow-up would be marked unknown on the same tick.
        assert!(clx_step(&mut run, &clx.env(Duration::ZERO)));
        assert!(
            clx.cache
                .borrow()
                .orders(None, None, None, None, None)
                .is_empty()
        );
        let mut results = Vec::new();
        while let Ok(msg) = clx.rx.try_recv() {
            if let EngineMessage::ClxSummary { results: r, .. } = msg {
                results.extend(r);
            }
        }
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].outcome, ClxOutcome::Rejected);
        assert_eq!(results[0].action.child_command_id, "client-close");
    }

    #[test]
    fn a_netting_position_that_closes_and_reopens_while_the_orders_are_canceled_is_closed() {
        let _cancels = capture_cancels();
        let (cache, position_id) = cache_with_position("EXTERNAL");
        add_limit(&cache, "O-1", STRATEGY_ID);
        accepted(&cache, "O-1");
        let mut clx = Clx::new(cache);
        let mut run = clx.start("clx", LONG);
        assert_eq!(clx.plans().len(), 2);
        let id = PositionId::from(position_id.as_str());
        let fill = |side: OrderSide, trade: &str, order: &str, ts: u64| {
            let position = clx.cache.borrow().position(&id).unwrap().clone();
            nautilus_model::events::OrderFilled::new(
                TraderId::from("TICKBREW-001"),
                StrategyId::from("EXTERNAL"),
                position.instrument_id,
                ClientOrderId::from(order),
                nautilus_model::identifiers::VenueOrderId::from(order),
                AccountId::from("SIM1-001"),
                nautilus_model::identifiers::TradeId::from(trade),
                side,
                nautilus_model::enums::OrderType::Market,
                Quantity::from("2"),
                Price::from("100.00"),
                currency("USD").unwrap(),
                nautilus_model::enums::LiquiditySide::Taker,
                UUID4::new(),
                UnixNanos::from(ts),
                UnixNanos::from(ts),
                false,
                Some(id),
                None,
                None,
            )
        };
        // The position closes, then opens again under the same id (a netting account reuses it).
        let closing = fill(OrderSide::Sell, "T-2", "X-2", 5);
        {
            let mut cache = clx.cache.borrow_mut();
            let mut position = cache.position(&id).unwrap().clone();
            position.apply(&closing);
            cache.update_position(&position).unwrap();
        }
        assert!(clx.cache.borrow().position(&id).unwrap().is_closed());
        {
            let mut cache = clx.cache.borrow_mut();
            let instrument = cache
                .instrument(&instrument_id("SYN", "SIM1"))
                .unwrap()
                .clone();
            let reopened = nautilus_model::position::Position::new(
                &instrument,
                nautilus_model::events::OrderFilled::new(
                    TraderId::from("TICKBREW-001"),
                    StrategyId::from("EXTERNAL"),
                    instrument.id(),
                    ClientOrderId::from("X-3"),
                    nautilus_model::identifiers::VenueOrderId::from("V-3"),
                    AccountId::from("SIM1-001"),
                    nautilus_model::identifiers::TradeId::from("T-3"),
                    OrderSide::Buy,
                    nautilus_model::enums::OrderType::Market,
                    Quantity::from("3"),
                    Price::from("101.00"),
                    currency("USD").unwrap(),
                    nautilus_model::enums::LiquiditySide::Taker,
                    UUID4::new(),
                    UnixNanos::from(6u64),
                    UnixNanos::from(6u64),
                    false,
                    Some(id),
                    None,
                    None,
                ),
            );
            cache.add_position(&reopened, OmsType::Netting).unwrap();
        }
        assert!(clx.cache.borrow().position(&id).unwrap().is_open());
        clx.cache
            .borrow_mut()
            .update_order(&OrderEventAny::Canceled(
                nautilus_model::events::OrderCanceled::new(
                    TraderId::from("TICKBREW-001"),
                    StrategyId::from(STRATEGY_ID),
                    instrument_id("SYN", "SIM1"),
                    ClientOrderId::from("O-1"),
                    UUID4::new(),
                    UnixNanos::from(7u64),
                    UnixNanos::from(7u64),
                    false,
                    None,
                    None,
                    None,
                ),
            ))
            .unwrap();
        let mut steps = 0;
        while run.accounts[0].phase == ClxPhase::Cancel {
            assert!(!clx_step(&mut run, &clx.env(LONG)));
            steps += 1;
            assert!(steps < 5);
        }
        // The position that is open now was closed: a reduce-only market order tied to it, quantity 3.
        let orders: Vec<_> = clx
            .cache
            .borrow()
            .orders(None, None, None, None, None)
            .iter()
            .filter(|o| o.client_order_id().as_str() != "O-1")
            .map(|o| (o.order_side(), o.quantity().to_string(), o.is_reduce_only()))
            .collect();
        assert_eq!(orders, vec![(OrderSide::Sell, "3".to_string(), true)]);
    }

    #[test]
    fn a_conversion_queued_while_the_panic_close_waits_for_the_venue_is_ended_when_it_takes_the_stop_over()
     {
        let cancels = capture_cancels();
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        add_limit(&cache, "O-1", STRATEGY_ID);
        let mut clx = Clx::new(cache);
        let mut run = clx.start("clx", LONG);
        // The venue has not acknowledged the stop: no cancel yet. A conversion is queued for it meanwhile.
        track_stop(
            &clx,
            "O-1",
            "stop-1",
            Conversion::Queued {
                cause: "modify-1".into(),
                submit: true,
            },
            true,
        );
        assert!(cancels.borrow().is_empty());
        accepted(&clx.cache, "O-1");
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert_eq!(cancels.borrow().len(), 1);
        assert_eq!(conversion_of(&clx, "O-1"), Conversion::PanicAborted);
        assert_eq!(
            conversion_lines(&mut clx),
            vec![(
                ConversionStage::Aborted,
                "modify-1".to_string(),
                ConversionRoute::Direct,
                Some("panic_close".to_string())
            )]
        );
        let registry = registry(&clx.commands);
        assert!(!registry.orders["O-1"].converting);
        assert!(registry.orders["O-1"].cancel.is_some());
    }
    // Prerequisite proof: the real emulator and registered algorithm, driven outside the callback.
    async fn pending_algorithm_proof(kind: OrderType, mode: u8) {
        use nautilus_trading::algorithm::ExecutionAlgorithm;
        let _guard = REPORT_NODE.lock().await;
        let own_authority = mode == 26;
        let mode = if own_authority { 19 } else { mode };
        // Modes 31 to 33 are 21 to 23 with the stored order read back from Valkey.
        let valkey = mode >= 30;
        let mode = if valkey { mode - 10 } else { mode };
        LocalSet::new().run_until(async {
            let mut config = EngineConfig::dev();
            config.accounts[0].oms = Oms::Hedging;
            let account = account_defs(&config).remove(0);
            let trader = TraderId::from("TICKBREW-001");
            let mut node = LiveNode::builder(trader, Environment::Sandbox).unwrap()
                .with_reconciliation(false).with_delay_post_stop_secs(0)
                .add_simulated_exec_client(Some(account.venue.clone()),
                    Box::new(SandboxExecutionClientFactory::new()),
                    Box::new(sandbox_config(&account, &config.accounts[0]).unwrap()))
                .unwrap().build().unwrap();
            let released = Releases::default();
            node.add_exec_algorithm(NettingAlgorithm::new(Rc::clone(&released), Rc::new(tokio::sync::Notify::new()))).unwrap();
            let cache = node.kernel().cache();
            cache.borrow_mut().add_instrument(build_instrument(&config.instruments[0], &account.venue).unwrap()).unwrap();
            let meta = Meta::default();
            let commands = Commands::default();
            let id = ClientOrderId::from("O-pending-proof");
            if matches!(mode, 17..=19) {
                let mut params = test_order_params(id.as_str());
                params.order_type = OrderType::Stop;
                params.price = None;
                params.trigger_price = Some(Price::from(if mode == 17 {"51.00"} else {"1.00"}));
                params.emulation_trigger = Some(TriggerType::BidAsk);
                params.side = OrderSide::Sell;
                let order = new_order(&params).unwrap_or_else(|_| panic!("held stop"));
                let mut init = order.init_event().clone();
                init.exec_algorithm_id = Some(NETTING_ALGORITHM_ID.into());
                init.exec_spawn_id = Some(id);
                let mut held = OrderAny::try_from(init).unwrap();
                held.apply(OrderEventAny::Emulated(nautilus_model::events::OrderEmulated::new(
                    trader, StrategyId::from(STRATEGY_ID), params.instrument_id, id,
                    UUID4::new(), 2u64.into(), 2u64.into()))).unwrap();
                cache.borrow_mut().add_order(held, None, Some(ClientId::new(&account.venue)), false).unwrap();
                let snapshots = rebuild_orders(&cache.borrow(), std::slice::from_ref(&account), &commands, &meta, &Watch::default()).unwrap();
                assert_eq!(snapshots.len(), 1);
            }
            meta.borrow_mut().insert(id, OrderMeta::new("proof", id.as_str(), &commands,
                &account.name, "SYN", kind, StopInMarket::Reject).held_locally());
            let (tx, mut rx) = mpsc::unbounded_channel();
            let (jobs, mut jobs_rx) = mpsc::unbounded_channel();
            let fatal = Fatal { message: Rc::default(), handle: node.handle() };
            subscribe_order_reports(Rc::clone(&meta), Rc::clone(&cache), Output::Test(tx.clone()), fatal.clone(), Injected::None, jobs, None);
            let handle = node.handle();
            let stop = handle.clone();
            let task = tokio::task::spawn_local(async move {
                tokio::time::timeout(Duration::from_secs(15), async {
                    while handle.state() != NodeState::Running {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    let instrument = instrument_id("SYN", &account.venue);
                    let quote = |bid: &str, ask: &str| {
                        let ts = UnixNanos::from(now_ns());
                        get_data_event_sender().send(DataEvent::Data(Data::Quote(QuoteTick::new(
                            instrument, Price::from(bid), Price::from(ask), Quantity::from("100"), Quantity::from("100"), ts, ts)))).unwrap();
                    };
                    quote("50.00", "50.25");
                    while cache.borrow().quote(&instrument).is_none() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    let client = ClientId::new(&account.venue);
                    if mode == 18 || mode == 19 {
                        assert!(released.borrow().is_empty());
                        let out = Output::Test(tx.clone());
                        if mode == 18 {
                            modify(&ModifySpec { expires_at: None,command_id:"modify".into(), client_order_id:id.to_string(), account:account.clone(),
                                quantity:Some(Quantity::from("2")), price:None, trigger_price:Some(Price::from("2.00")),
                                stop_in_market:StopInMarket::Reject, commands:Arc::clone(&commands)}, &cache, trader, &meta, &out);
                            while cache.borrow().order(&id).unwrap().quantity() != Quantity::from("2") { tokio::time::sleep(Duration::from_millis(5)).await; }
                            cancel(&CancelSpec {command_id:"cancel".into(), client_order_id:id.to_string(), account:account.clone(), commands:Arc::clone(&commands)}, &cache, trader, &out);
                        } else {
                            let clx = Clx::new(Rc::clone(&cache));
                            rebuild_orders(&cache.borrow(), std::slice::from_ref(&account), &clx.commands, &clx.meta, &Watch::default()).unwrap();
                            let settings = [(account.name.clone(), tickbrew_proto::AccountSettings {
                                authority: if own_authority { Authority::Own } else { Authority::Full }, ..Default::default()
                            })].into_iter().collect();
                            let mut env = clx.env(Duration::from_secs(60));
                            env.settings = Some(&settings);
                            let mut run = clx_start(&PanicSpec { expires_at: None,command_id: "panic-restored-held".into(), accounts: vec![account.clone()], commands: Arc::clone(&clx.commands)}, &env);
                            while !clx_step(&mut run, &env) { tokio::time::sleep(Duration::from_millis(5)).await; }
                        }
                        while !cache.borrow().order(&id).unwrap().is_closed() { tokio::time::sleep(Duration::from_millis(5)).await; }
                        let lines: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
                        assert_eq!(lines.iter().filter(|m| matches!(m, EngineMessage::OrderEvent {event:OrderEventKind::Canceled,..})).count(), 1, "{lines:?}");
                        if mode == 18 { assert_eq!(lines.iter().filter(|m| matches!(m, EngineMessage::OrderEvent {event:OrderEventKind::Updated,..})).count(), 1, "{lines:?}"); }
                        assert!(released.borrow().is_empty());
                        assert!(!fatal.raised());
                        return;
                    }
                    if mode == 17 {
                        while released.borrow().is_empty() { tokio::time::sleep(Duration::from_millis(5)).await; }
                        let virtuals: VirtualTracker = Rc::default();
                        let mut intents = vec![];
                        let settings = tickbrew_proto::AccountSettings { position_mode: tickbrew_proto::settings::PositionMode::Netting, ..Default::default() };
                        drive_releases(&released, std::slice::from_ref(&account), &[(account.name.clone(), settings)].into(),
                            &mut intents, &virtuals, &cache, trader, &meta, &Output::Test(tx.clone()), &commands, &[], &now_ns, &|| 0);
                        while !cache.borrow().order(&id).unwrap().is_closed() { tokio::time::sleep(Duration::from_millis(5)).await; }
                        let lines: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
                        assert_eq!(lines.iter().filter(|m| matches!(m, EngineMessage::NettingPlan {..})).count(), 1, "{lines:?}");
                        assert_eq!(lines.iter().filter(|m| matches!(m, EngineMessage::OrderEvent {event:OrderEventKind::Filled,..})).count(), 1, "{lines:?}");
                        assert_eq!(lines.iter().filter(|m| matches!(m, EngineMessage::OrderEvent {event:OrderEventKind::Released,..})).count(), 1, "{lines:?}");
                        assert!(!fatal.raised());
                        return;
                    }
                    let position = if mode == 1 || mode >= 4 {
                        let mut params = test_order_params("proof-open");
                        params.order_type = OrderType::Market;
                        params.price = None;
                        params.quantity = Quantity::from("3");
                        let order = new_order(&params).unwrap_or_else(|_| panic!("build entry"));
                        meta.borrow_mut().insert(order.client_order_id(), OrderMeta::new("open", "proof-open", &commands,
                            &account.name, "SYN", OrderType::Market, StopInMarket::Reject));
                        cache.borrow_mut().add_order(order.clone(), None, Some(client), false).unwrap();
                        dispatch_submit(&order, trader, client);
                        while cache.borrow().order(&order.client_order_id()).unwrap().status() != OrderStatus::Filled {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                        Some(cache.borrow().positions_open(None, None, None, None, None)[0].id)
                    } else { None };
                    if mode == 8 {
                        let mut params = test_order_params("proof-opposite");
                        params.order_type = OrderType::Market;
                        params.price = None;
                        params.quantity = Quantity::from("1");
                        params.side = OrderSide::Sell;
                        let order = new_order(&params).unwrap_or_else(|_| panic!("build opposite"));
                        meta.borrow_mut().insert(order.client_order_id(), OrderMeta::new("opposite", "proof-opposite", &commands,
                            &account.name, "SYN", OrderType::Market, StopInMarket::Reject));
                        cache.borrow_mut().add_order(order.clone(), None, Some(client), false).unwrap();
                        dispatch_submit(&order, trader, client);
                        while cache.borrow().order(&order.client_order_id()).unwrap().status() != OrderStatus::Filled {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    }
                    let mut params = test_order_params(id.as_str());
                    params.order_type = kind;
                    params.quantity = Quantity::from(if matches!(mode, 21 | 23) { "2" } else if mode >= 4 { "4" } else { "3" });
                    if mode >= 4 && !matches!(mode, 24 | 25) { params.side = OrderSide::Sell; }
                    params.price = (kind == OrderType::Limit).then(|| Price::from("49.00"));
                    params.trigger_price = (kind == OrderType::Stop).then(|| Price::from(if mode >= 4 && !matches!(mode, 24 | 25) { "49.00" } else { "51.00" }));
                    params.emulation_trigger = Some(TriggerType::BidAsk);
                    let restored_limit = mode == 22 && kind == OrderType::Limit;
                    if restored_limit {
                        params.price = Some(Price::from("51.00"));
                    }
                    let mut order = new_order(&params).unwrap_or_else(|_| panic!("build proof order"));
                    // As `submit_order` does: the netting identity is part of the initial event.
                    let mut init = order.init_event().clone();
                    init.exec_algorithm_id = Some(NETTING_ALGORITHM_ID.into());
                    init.exec_spawn_id = Some(id);
                    order = OrderAny::try_from(init).unwrap();
                    let client = ClientId::new(&account.venue);
                    cache.borrow_mut().add_order(order.clone(), None, Some(client), false).unwrap();
                    dispatch_submit(&order, trader, client);
                    while cache.borrow().order(&id).unwrap().status() != OrderStatus::Emulated {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    if matches!(mode, 21..=23) {
                        // Modified before the trigger: the stored order must hold the last values.
                        let price = restored_limit.then(|| Price::from("51.10"));
                        let trigger_price = (!restored_limit).then(|| Price::from("49.10"));
                        modify(&ModifySpec { expires_at: None,command_id:"modify".into(), client_order_id:id.to_string(), account:account.clone(),
                            quantity:(mode == 22).then(|| Quantity::from("5")), price, trigger_price,
                            stop_in_market:StopInMarket::Reject, commands:Arc::clone(&commands)}, &cache, trader, &meta, &Output::Test(tx.clone()));
                        while {
                            let order = cache.borrow().order_owned(&id).unwrap();
                            (order.price(), order.trigger_price()) != (price, trigger_price)
                        } {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    }
                    if matches!(mode, 6 | 7 | 15) {
                        params.client_order_id = ClientOrderId::from("O-queued-proof");
                        let mut queued = new_order(&params).unwrap_or_else(|_| panic!("queued order"));
                        if let OrderAny::StopMarket(o) = &mut queued {
                            o.exec_algorithm_id = Some(NETTING_ALGORITHM_ID.into());
                            o.exec_spawn_id = Some(params.client_order_id);
                        }
                        meta.borrow_mut().insert(params.client_order_id, OrderMeta::new("queued", params.client_order_id.as_str(), &commands,
                            &account.name, "SYN", kind, StopInMarket::Reject).held_locally());
                        cache.borrow_mut().add_order(queued.clone(), None, Some(client), false).unwrap();
                        dispatch_submit(&queued, trader, client);
                        while cache.borrow().order(&params.client_order_id).unwrap().status() != OrderStatus::Emulated {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    }
                    if mode == 6 {
                        params.client_order_id = ClientOrderId::from("O-held-proof");
                        params.trigger_price = Some(Price::from("1.00"));
                        let mut held = new_order(&params).unwrap_or_else(|_| panic!("held order"));
                        if let OrderAny::StopMarket(o) = &mut held {
                            o.exec_algorithm_id = Some(NETTING_ALGORITHM_ID.into());
                            o.exec_spawn_id = Some(params.client_order_id);
                        }
                        meta.borrow_mut().insert(params.client_order_id, OrderMeta::new("held", params.client_order_id.as_str(), &commands,
                            &account.name, "SYN", kind, StopInMarket::Reject).held_locally());
                        cache.borrow_mut().add_order(held.clone(), None, Some(client), false).unwrap();
                        dispatch_submit(&held, trader, client);
                        while cache.borrow().order(&params.client_order_id).unwrap().status() != OrderStatus::Emulated {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    }
                    assert!(released.borrow().is_empty());
                    if restored_limit { quote("51.25", "51.50"); }
                    else if kind == OrderType::Limit || (mode >= 4 && !matches!(mode, 24 | 25)) { quote("48.75", "49.00"); } else { quote("51.00", "51.25"); }
                    while released.borrow().is_empty() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    assert_eq!(released.borrow().iter().copied().collect::<Vec<_>>(), if matches!(mode, 6 | 7 | 15) { vec![id, ClientOrderId::from("O-queued-proof")] } else { vec![id] });
                    let released_order = cache.borrow().order_owned(&id).unwrap();
                    assert_eq!(released_order.status(), OrderStatus::Released);
                    assert_eq!(released_order.order_type(), nautilus_model::enums::OrderType::Market);
                    assert_eq!(released_order.exec_algorithm_id().unwrap().as_str(), NETTING_ALGORITHM_ID);
                    assert_eq!(released_order.exec_spawn_id(), Some(id));
                    if mode >= 4 {
                        pending_driver_failure(mode, valkey, id, &account, &commands, &cache, &meta, &released, &tx, &mut rx, trader).await;
                        assert!(!fatal.raised(), "{:?}", fatal.message.borrow());
                        return;
                    }
                    let mut primary = cache.borrow().order_owned(&id).unwrap();
                    let mut algorithm = nautilus_common::actor::registry::get_actor_unchecked::<NettingAlgorithm>(&NETTING_ALGORITHM_ID.into());
                    let child = algorithm.spawn_market(&mut primary, Quantity::from("1"), TimeInForce::Gtc, true, None, true).unwrap();
                    assert!(child.is_reduce_only());
                    assert_eq!(primary.quantity(), Quantity::from("2"));
                    if mode == 0 {
                        algorithm.deny_order(&primary, "stopped: proof".into()).unwrap();
                        drop(algorithm);
                        assert_eq!(cache.borrow().order(&id).unwrap().status(), OrderStatus::Denied);
                    } else if mode == 3 {
                        let child = OrderAny::Market(child);
                        let child_id = child.client_order_id();
                        meta.borrow_mut().insert(child_id, OrderMeta::new("proof", child_id.as_str(), &commands,
                            &account.name, "SYN", OrderType::Market, StopInMarket::Reject));
                        // No open position: the sandbox must reject this reduce-only close.
                        algorithm.submit_order(child, None, Some(client)).unwrap();
                        drop(algorithm);
                        while !cache.borrow().order(&child_id).unwrap().is_closed() {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                        assert_eq!(cache.borrow().order(&child_id).unwrap().status(), OrderStatus::Rejected);
                        assert_eq!(cache.borrow().order(&id).unwrap().quantity(), Quantity::from("3"));
                        assert_eq!(cache.borrow().order(&id).unwrap().status(), OrderStatus::Released);
                    } else {
                        algorithm.submit_order(primary, position, Some(client)).unwrap();
                        drop(algorithm);
                        while !cache.borrow().order(&id).unwrap().is_closed() {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                        let cache = cache.borrow();
                        let order = cache.order(&id).unwrap();
                        assert_eq!(order.status(), OrderStatus::Filled);
                        assert_eq!(order.order_type(), nautilus_model::enums::OrderType::Market);
                        assert_eq!(order.filled_qty(), Quantity::from("2"));
                        let positions = cache.positions_open(None, None, None, None, None);
                        assert_eq!(positions.len(), 1);
                        assert_eq!(positions[0].quantity, Quantity::from(if mode == 1 { "5" } else { "2" }));
                        if let Some(position) = position { assert_eq!(positions[0].id, position); }
                    }
                    let mut events = Vec::new();
                    while let Ok(event) = rx.try_recv() { events.push(event); }
                    let changes: Vec<_> = events.iter().filter_map(|event| match event {
                        EngineMessage::OrderEvent { event: kind @ (OrderEventKind::Updated | OrderEventKind::Denied), cause_command_id, quantity, .. } => {
                            assert!(cause_command_id.is_none());
                            Some((*kind, quantity.clone()))
                        }
                        _ => None,
                    }).collect();
                    assert_eq!(changes, if mode == 0 {
                        vec![(OrderEventKind::Updated, Some("2".into())), (OrderEventKind::Denied, None)]
                    } else if mode == 3 {
                        vec![(OrderEventKind::Updated, Some("2".into())), (OrderEventKind::Updated, Some("3".into()))]
                    } else { vec![(OrderEventKind::Updated, Some("2".into()))] });
                    assert!(jobs_rx.try_recv().is_err());
                    assert!(!fatal.raised(), "{:?}", fatal.message.borrow());
                }).await.expect("pending algorithm proof timed out");
            });
            let watcher = tokio::task::spawn_local(async move { let result = task.await; stop.stop(); result });
            node.run_with_mode(NodeRunMode::Hosted).await.unwrap();
            watcher.await.unwrap().unwrap();
        }).await;
    }

    struct Restart {
        /// The process died after the send stored the order and before `submitted`.
        unsent: bool,
        valkey: bool,
        quantity: &'static str,
        closes: Option<String>,
    }

    /// What the cache database returns for a sent order: Redis `add_order` keeps only the initial event of the
    /// order it is given (the stored history is replaced); the later events are appended to it.
    fn stored_in_memory(sent: &OrderAny) -> OrderAny {
        OrderAny::from_events(vec![sent.events()[0].clone()]).unwrap()
    }

    /// The same through a real Valkey: written as the send path writes it, then loaded by a new cache.
    fn stored_in_valkey(sent: OrderAny, position: Option<PositionId>, unsent: bool) -> OrderAny {
        std::thread::spawn(move || {
            use nautilus_common::cache::{Cache, CacheConfig};
            use nautilus_infrastructure::redis::cache::{
                RedisCacheConfig, RedisCacheDatabase, RedisCacheDatabaseAdapter,
            };
            let addr =
                std::env::var("TICKBREW_TEST_VALKEY").expect("set TICKBREW_TEST_VALKEY=host:port");
            let (host, port) = addr.rsplit_once(':').unwrap();
            let config = RedisCacheConfig {
                host: Some(host.into()),
                port: Some(port.parse().unwrap()),
                ..Default::default()
            };
            let runtime = nautilus_common::live::get_runtime();
            let open = || {
                let config = config.clone();
                runtime.block_on(async move {
                    RedisCacheDatabase::new(
                        TraderId::from("TICKBREW-001"),
                        UUID4::new(),
                        CacheConfig::default(),
                        config,
                    )
                    .await
                    .unwrap()
                })
            };
            let cache =
                |database| Cache::new(None, Some(Box::new(RedisCacheDatabaseAdapter { database })));
            let mut database = open();
            assert!(
                runtime.block_on(database.keys("*")).unwrap().is_empty(),
                "use an empty database"
            );
            struct Flush<F: Fn()>(F);
            impl<F: Fn()> Drop for Flush<F> {
                fn drop(&mut self) {
                    (self.0)();
                }
            }
            let _flush = Flush(|| runtime.block_on(open().flushdb()));
            let shared = Rc::new(RefCell::new(cache(database)));
            let id = sent.client_order_id();
            shared
                .borrow_mut()
                .add_order(sent, position, None, false)
                .unwrap();
            if !unsent {
                submitted(&shared, id.as_str());
                accepted(&shared, id.as_str());
            }
            shared.borrow_mut().dispose();
            let mut loaded = cache(open());
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(loaded.cache_orders())
                .unwrap();
            loaded.build_index();
            let order = loaded.order_owned(&id).unwrap();
            assert_eq!(loaded.position_id(&id).copied(), position);
            loaded.dispose();
            order.events().into_iter().cloned().collect::<Vec<_>>()
        })
        .join()
        .map(|events| OrderAny::from_events(events).unwrap())
        .unwrap()
    }

    /// Restarts over the database's view of a released primary that was just handed to the send path.
    #[allow(clippy::too_many_arguments)]
    async fn assert_restarted_primary(
        restart: Restart,
        id: ClientOrderId,
        account: &AccountDef,
        commands: &Commands,
        cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
        meta: &Meta,
        sent: &Rc<RefCell<Vec<TradingCommand>>>,
        rx: &mut mpsc::UnboundedReceiver<EngineMessage>,
        trader: TraderId,
    ) {
        let client = ClientId::new(&account.venue);
        let position = cache.borrow().position_id(&id).copied();
        let cached = cache.borrow().order_owned(&id).unwrap();
        let command_id = parse_order_tags(&cached).unwrap().command_id;
        let kind = restored_order_type(&cached).unwrap();
        let (expected_price, expected_trigger) = if kind == OrderType::Limit {
            (Some("51.10".to_owned()), None)
        } else {
            (
                None,
                Some(
                    if cached.order_side() == OrderSide::Buy {
                        "51.00"
                    } else {
                        "49.10"
                    }
                    .to_owned(),
                ),
            )
        };
        let stored = if restart.valkey {
            stored_in_valkey(cached, position, restart.unsent)
        } else {
            stored_in_memory(&cached)
        };
        cache
            .borrow_mut()
            .add_order(stored, position, Some(client), true)
            .unwrap();
        if !restart.valkey && !restart.unsent {
            // Before the venue acknowledges the order, the leg and its close reservation are already restored.
            submitted(cache, id.as_str());
            cache.borrow_mut().build_index();
            *registry(commands) = Registry::default();
            meta.borrow_mut().clear();
            rebuild_orders(
                &cache.borrow(),
                std::slice::from_ref(account),
                commands,
                meta,
                &Watch::default(),
            )
            .unwrap();
            let legs = restored_intents(
                &cache.borrow(),
                std::slice::from_ref(account),
                commands,
                &Rc::default(),
            );
            assert!(
                legs.iter()
                    .flat_map(|i| &i.legs)
                    .any(|l| l.order.client_order_id() == id)
            );
            if let Some(position) = &restart.closes {
                assert!(close_in_flight(commands, &account.name, position).is_some());
            }
            accepted(cache, id.as_str());
        }
        cache.borrow_mut().build_index();
        *registry(commands) = Registry::default();
        meta.borrow_mut().clear();
        while rx.try_recv().is_ok() {}
        let submitted_before = sent.borrow().len();
        let snapshots = rebuild_orders(
            &cache.borrow(),
            std::slice::from_ref(account),
            commands,
            meta,
            &Watch::default(),
        )
        .unwrap();
        // As at startup: the virtual positions are built before the intents are restored.
        let virtuals: VirtualTracker = Rc::default();
        virtuals.borrow_mut().apply(
            &account.name,
            tickbrew_proto::AccountSettings {
                position_mode: tickbrew_proto::settings::PositionMode::Netting,
                ..Default::default()
            },
            virtual_members(&cache.borrow(), account, &Commands::default()),
            now_ns(),
            &mut |_, _| None,
        );
        let unresolved = Cell::new(false);
        let (tx, mut lines) = mpsc::unbounded_channel();
        let intents = restore_startup_intents(
            &cache.borrow(),
            std::slice::from_ref(account),
            commands,
            &virtuals,
            &unresolved,
            &Output::Test(tx),
            now_ns(),
        );
        if restart.unsent {
            assert!(
                !cache.borrow().is_order_emulated(&id),
                "the emulator must not take a sent order back"
            );
            assert!(intents.is_empty());
            assert!(!unresolved.get());
            assert!(snapshots.iter().any(|m| matches!(m, EngineMessage::OrderSnapshot {client_order_id, ..} if client_order_id == id.as_str())), "{snapshots:?}");
            deny_restarted_primaries(cache);
            assert_eq!(
                cache.borrow().order(&id).unwrap().status(),
                OrderStatus::Denied
            );
            let lines: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
            assert!(
                matches!(&lines[..], [EngineMessage::OrderEvent {event:OrderEventKind::Denied, reason:Some(reason), ..}] if reason == "stopped: restart"),
                "{lines:?}"
            );
            assert_eq!(sent.borrow().len(), submitted_before);
            return;
        }
        let snapshot = snapshots
            .iter()
            .find(|m| matches!(m, EngineMessage::OrderSnapshot {client_order_id, ..} if client_order_id == id.as_str()))
            .expect("restored primary snapshot");
        assert!(
            matches!(snapshot, EngineMessage::OrderSnapshot {
                command_id: restored, order_type, quantity, price, trigger_price,
                closes_position, reduce_only, custody: Custody::Venue, stop_in_market: None, status: WireStatus::Accepted, ..
            } if *restored == command_id && *order_type == kind && quantity == restart.quantity
                && *price == expected_price && *trigger_price == expected_trigger
                && *closes_position == restart.closes && *reduce_only == restart.closes.is_some()),
            "{snapshot:?}"
        );
        assert!(unresolved.get());
        assert!(
            matches!(
                lines.try_recv(),
                Ok(EngineMessage::VirtualPosition { unknown: true, .. })
            ),
            "the unknown outcome is projected"
        );
        let leg = intents
            .iter()
            .flat_map(|i| &i.legs)
            .find(|l| l.order.client_order_id() == id)
            .expect("restored intent leg");
        assert_eq!(
            leg.wire.kind,
            if restart.closes.is_some() {
                tickbrew_proto::NettingLegKind::Close
            } else {
                tickbrew_proto::NettingLegKind::Entry
            }
        );
        assert_eq!(leg.wire.quantity, restart.quantity);
        assert!(matches!(leg.state, IntentLegState::Unknown));
        deny_restarted_primaries(cache);
        assert_eq!(
            cache.borrow().order(&id).unwrap().status(),
            OrderStatus::Accepted
        );
        let others = capture_trading_commands();
        let emulator = Rc::new(RefCell::new(Vec::new()));
        let captured = Rc::clone(&emulator);
        msgbus::register_trading_command_endpoint(
            MessagingSwitchboard::order_emulator_execute(),
            nautilus_common::msgbus::TypedIntoHandler::from(move |cmd: TradingCommand| {
                captured.borrow_mut().push(cmd);
            }),
        );
        if let Some(position) = &restart.closes {
            assert!(close_in_flight(commands, &account.name, position).is_some());
        }
        let mut clx = Clx::new(Rc::clone(cache));
        clx.commands = Arc::clone(commands);
        let mut run = clx.start("panic-restored-primary", Duration::from_secs(60));
        assert!(!clx_step(&mut run, &clx.env(Duration::from_secs(60))));
        assert!(emulator.borrow().is_empty(), "{:?}", emulator.borrow());
        assert_eq!(sent.borrow().len(), submitted_before);
        if restart.closes.is_some() {
            assert!(others.borrow().is_empty(), "{:?}", others.borrow());
        } else {
            assert!(
                others.borrow().iter().any(
                    |c| matches!(c, TradingCommand::CancelOrder(c) if c.client_order_id == id)
                ),
                "{:?}",
                others.borrow()
            );
        }
        if restart.closes.is_none()
            && let Some(target) = position
        {
            assert!(close_in_flight(commands, &account.name, target.as_str()).is_none());
            let order = cache.borrow().order_owned(&id).unwrap();
            cache
                .borrow_mut()
                .update_order(&OrderEventAny::Canceled(
                    nautilus_model::events::OrderCanceled::new(
                        trader,
                        order.strategy_id(),
                        order.instrument_id(),
                        id,
                        UUID4::new(),
                        now_ns().into(),
                        now_ns().into(),
                        false,
                        None,
                        None,
                        None,
                    ),
                ))
                .unwrap();
            meta.borrow()[&id].settle(OrderEventKind::Canceled, true);
            for _ in 0..5 {
                clx_step(&mut run, &clx.env(LONG));
                if cache
                    .borrow()
                    .orders(None, None, None, None, None)
                    .iter()
                    .any(|o| o.is_reduce_only())
                {
                    break;
                }
            }
            let close = cache
                .borrow()
                .orders(None, None, None, None, None)
                .iter()
                .find(|o| o.is_reduce_only())
                .unwrap()
                .client_order_id();
            assert_ne!(close, id);
            assert_eq!(others.borrow().iter().filter(|cmd| matches!(cmd,
                TradingCommand::SubmitOrder(cmd) if cmd.client_order_id == close && cmd.position_id == Some(target)
            )).count(), 1);
            assert_eq!(cache.borrow().position_id(&close).copied(), Some(target));
            assert_eq!(
                cache.borrow().order(&close).unwrap().quantity(),
                Quantity::from("3")
            );
            fill_intent_test_close(&clx, close, target.as_str());
            let mut done = false;
            for _ in 0..5 {
                if clx_step(&mut run, &clx.env(LONG)) {
                    done = true;
                    break;
                }
            }
            assert!(done);
            assert!(cache.borrow().position(&target).unwrap().is_closed());
            assert_eq!(
                cache.borrow().order(&id).unwrap().status(),
                OrderStatus::Canceled
            );
            let reports: Vec<_> = std::iter::from_fn(|| clx.rx.try_recv().ok()).collect();
            assert!(
                reports
                    .iter()
                    .any(|m| matches!(m, EngineMessage::ClxSummary {results, ..}
                if results.iter().any(|r| r.outcome == ClxOutcome::Canceled)
                    && results.iter().any(|r| r.outcome == ClxOutcome::Closed))),
                "{reports:?}"
            );
            return;
        }
        let order = cache.borrow().order_owned(&id).unwrap();
        assert!(!held_by_emulator(&order));
        let fill = nautilus_model::events::OrderFilled::new(
            trader,
            order.strategy_id(),
            order.instrument_id(),
            id,
            order.venue_order_id().unwrap(),
            order.account_id().unwrap(),
            nautilus_model::identifiers::TradeId::from("restored-fill"),
            order.order_side(),
            order.order_type(),
            Quantity::from(restart.quantity),
            Price::from("49.00"),
            currency("USD").unwrap(),
            nautilus_model::enums::LiquiditySide::Taker,
            UUID4::new(),
            UnixNanos::from(now_ns()),
            UnixNanos::from(now_ns()),
            false,
            position,
            None,
            None,
        );
        cache
            .borrow_mut()
            .update_order(&OrderEventAny::Filled(fill))
            .unwrap();
        assert_eq!(
            cache.borrow().order(&id).unwrap().status(),
            OrderStatus::Filled
        );
    }

    #[allow(clippy::too_many_arguments)]
    async fn pending_driver_failure(
        mode: u8,
        valkey: bool,
        id: ClientOrderId,
        account: &AccountDef,
        commands: &Commands,
        cache: &Rc<RefCell<nautilus_common::cache::Cache>>,
        meta: &Meta,
        releases: &Releases,
        tx: &mpsc::UnboundedSender<EngineMessage>,
        rx: &mut mpsc::UnboundedReceiver<EngineMessage>,
        trader: TraderId,
    ) {
        let settings = tickbrew_proto::AccountSettings {
            position_mode: tickbrew_proto::settings::PositionMode::Netting,
            reversal: tickbrew_proto::settings::Reversal::On,
            ..Default::default()
        };
        let virtuals: VirtualTracker = Rc::default();
        virtuals.borrow_mut().apply(
            &account.name,
            settings,
            virtual_members(&cache.borrow(), account, &Commands::default()),
            now_ns(),
            &mut |_, _| None,
        );
        registry(commands).commands.insert(
            command_key("proof"),
            CommandEntry {
                kind: CommandKind::Submit,
                client_order_id: id.to_string(),
            },
        );
        let sent = Rc::new(RefCell::new(Vec::new()));
        let captured = Rc::clone(&sent);
        // Intercept at the public risk queue boundary to make a venue failure deterministic.
        msgbus::register_trading_command_endpoint(
            MessagingSwitchboard::risk_engine_queue_execute(),
            nautilus_common::msgbus::TypedIntoHandler::from(move |cmd: TradingCommand| {
                captured.borrow_mut().push(cmd);
            }),
        );
        let out = Output::Test(tx.clone());
        if mode == 20 {
            let mut params = test_order_params("restored-leg");
            params.command_id = "unresolved";
            params.order_type = OrderType::Market;
            params.price = None;
            let order = new_order(&params).unwrap_or_else(|_| panic!("leg"));
            let mut init = order.init_event().clone();
            init.tags
                .as_mut()
                .unwrap()
                .push(ustr::Ustr::from("tickbrew.intent=submit"));
            cache
                .borrow_mut()
                .add_order(OrderAny::try_from(init).unwrap(), None, None, false)
                .unwrap();
            accepted(cache, "restored-leg");
            *registry(commands) = Registry::default();
            meta.borrow_mut().clear();
            rebuild_orders(
                &cache.borrow(),
                std::slice::from_ref(account),
                commands,
                meta,
                &Watch::default(),
            )
            .unwrap();
            let mut restored = restored_intents(
                &cache.borrow(),
                std::slice::from_ref(account),
                commands,
                &virtuals,
            );
            while rx.try_recv().is_ok() {}
            drive_releases(
                releases,
                std::slice::from_ref(account),
                &[(account.name.clone(), settings)].into(),
                &mut restored,
                &virtuals,
                cache,
                trader,
                meta,
                &out,
                commands,
                &[],
                &now_ns,
                &|| 0,
            );
            let lines: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
            assert_eq!(lines.len(), 1, "{lines:?}");
            assert!(
                matches!(&lines[0], EngineMessage::OrderEvent {event:OrderEventKind::Denied,reason:Some(reason),..} if reason == "intent_unknown: unresolved")
            );
            assert!(sent.borrow().is_empty());
            return;
        }
        if mode == 16 {
            *registry(commands) = Registry::default();
            meta.borrow_mut().clear();
            let snapshots = rebuild_orders(
                &cache.borrow(),
                std::slice::from_ref(account),
                commands,
                meta,
                &Watch::default(),
            )
            .unwrap();
            assert_eq!(snapshots.len(), 1);
            while rx.try_recv().is_ok() {}
            deny_restarted_primaries(cache);
            let lines: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
            assert_eq!(lines.len(), 1, "{lines:?}");
            assert!(
                matches!(&lines[0], EngineMessage::OrderEvent {event:OrderEventKind::Denied,reason:Some(reason),..} if reason == "stopped: restart")
            );
            assert!(sent.borrow().is_empty());
            let mut clx = Clx::new(Rc::clone(cache));
            let mut run = clx.start("panic-after-restart-denial", Duration::from_secs(60));
            for _ in 0..20 {
                if clx_step(&mut run, &clx.env(Duration::from_secs(60))) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let reports: Vec<_> = std::iter::from_fn(|| clx.rx.try_recv().ok()).collect();
            assert!(
                reports.iter().any(|m| matches!(
                    m,
                    EngineMessage::ClxSummary {results, ..} if results.iter().any(|r| r.outcome == ClxOutcome::Closed)
                )),
                "{reports:?}"
            );
            assert!(
                cache
                    .borrow()
                    .positions_open(None, None, None, None, None)
                    .is_empty()
            );
            return;
        }
        let mut intents = Vec::new();
        let settings_map = [(account.name.clone(), settings)].into();
        let drive = |intents: &mut Vec<MarketIntent>| {
            drive_releases(
                releases,
                std::slice::from_ref(account),
                &settings_map,
                intents,
                &virtuals,
                cache,
                trader,
                meta,
                &out,
                commands,
                &if mode == 14 {
                    vec![account.name.clone()]
                } else {
                    vec![]
                },
                &now_ns,
                &|| 0,
            )
        };
        if mode == 9 {
            let mut primary = cache.borrow().order_owned(&id).unwrap();
            netting_algorithm()
                .spawn_market(
                    &mut primary,
                    Quantity::from("1"),
                    TimeInForce::Gtc,
                    true,
                    None,
                    true,
                )
                .unwrap();
            let position = cache.borrow().positions_open(None, None, None, None, None)[0].id;
            let mut leg = IntentLeg {
                wire: tickbrew_proto::NettingLeg {
                    client_order_id: id.to_string(),
                    kind: tickbrew_proto::NettingLegKind::Close,
                    side: Side::Sell,
                    position_id: Some(position.to_string()),
                    quantity: "3".into(),
                    after_closes: false,
                },
                order: primary,
                state: IntentLegState::Waiting,
            };
            let fill = nautilus_model::events::OrderFilled::new(
                trader,
                StrategyId::from(STRATEGY_ID),
                instrument_id("SYN", &account.venue),
                ClientOrderId::from("external-close"),
                nautilus_model::identifiers::VenueOrderId::from("external-close"),
                AccountId::from(account.nautilus_account().as_str()),
                nautilus_model::identifiers::TradeId::from("external-close"),
                OrderSide::Sell,
                nautilus_model::enums::OrderType::Market,
                Quantity::from("3"),
                Price::from("49.00"),
                currency("USD").unwrap(),
                nautilus_model::enums::LiquiditySide::Taker,
                UUID4::new(),
                UnixNanos::from(now_ns()),
                UnixNanos::from(now_ns()),
                false,
                Some(position),
                None,
                None,
            );
            cache
                .borrow_mut()
                .update_position_from_fill(position, &fill)
                .unwrap();
            assert!(
                send_intent_leg(
                    &mut leg, account, "proof", 1, commands, cache, trader, meta, 0
                )
                .is_err()
            );
            assert!(sent.borrow().is_empty());
            let mut lines = Vec::new();
            while let Ok(line) = rx.try_recv() {
                lines.push(line);
            }
            assert!(lines.iter().any(|m| matches!(m,EngineMessage::OrderEvent{event:OrderEventKind::Denied,reason:Some(reason),..} if reason.starts_with("position_changed:"))), "{lines:?}");
            return;
        }
        if mode == 13 {
            FAIL_INTENT_SUBMIT.with(|flag| flag.set(true));
        }
        if mode == 28 {
            // A second released primary queues behind the first while the account is catching up.
            use tickbrew_ctrader_adapter::AccountLinkState as State;
            let second = ClientOrderId::from("O-pending-second");
            let mut params = test_order_params(second.as_str());
            params.order_type = OrderType::Stop;
            params.price = None;
            params.trigger_price = Some(Price::from("1.00"));
            params.emulation_trigger = Some(TriggerType::BidAsk);
            params.side = OrderSide::Sell;
            let mut init = new_order(&params)
                .unwrap_or_else(|_| panic!("held stop"))
                .init_event()
                .clone();
            init.exec_algorithm_id = Some(NETTING_ALGORITHM_ID.into());
            init.exec_spawn_id = Some(second);
            let mut order = OrderAny::try_from(init).unwrap();
            order
                .apply(OrderEventAny::Emulated(
                    nautilus_model::events::OrderEmulated::new(
                        trader,
                        StrategyId::from(STRATEGY_ID),
                        params.instrument_id,
                        second,
                        UUID4::new(),
                        2u64.into(),
                        2u64.into(),
                    ),
                ))
                .unwrap();
            order
                .apply(OrderEventAny::Released(
                    nautilus_model::events::OrderReleased::new(
                        trader,
                        StrategyId::from(STRATEGY_ID),
                        params.instrument_id,
                        second,
                        Price::from("1.00"),
                        UUID4::new(),
                        3u64.into(),
                        3u64.into(),
                    ),
                ))
                .unwrap();
            cache
                .borrow_mut()
                .add_order(order, None, Some(ClientId::new(&account.venue)), false)
                .unwrap();
            meta.borrow_mut().insert(
                second,
                OrderMeta::new(
                    "second",
                    second.as_str(),
                    commands,
                    &account.name,
                    "SYN",
                    OrderType::Stop,
                    StopInMarket::Reject,
                )
                .held_locally(),
            );
            releases.borrow_mut().push_back(second);
            registry(commands)
                .recovery
                .insert(account.name.clone(), (State::CatchingUp, true));
            for _ in 0..2 {
                drive(&mut intents);
                assert!(intents.is_empty());
                assert!(sent.borrow().is_empty());
                assert_eq!(
                    releases.borrow().iter().copied().collect::<Vec<_>>(),
                    [id, second]
                );
            }
            registry(commands)
                .recovery
                .insert(account.name.clone(), (State::Current, true));
            drive(&mut intents);
            assert_eq!(intents.len(), 1);
            assert_eq!(intents[0].command_id, "proof");
            assert_eq!(
                releases.borrow().iter().copied().collect::<Vec<_>>(),
                [second]
            );
            // The first intent is over, its close ended too: the second goes on.
            for record in registry(commands).orders.values_mut() {
                record.closed |= record.closes_position.is_some();
            }
            intents.clear();
            drive(&mut intents);
            assert_eq!(intents.len(), 1);
            assert_eq!(intents[0].command_id, "second");
            assert!(releases.borrow().is_empty());
            return;
        }
        if mode == 27 {
            use tickbrew_ctrader_adapter::AccountLinkState as State;
            registry(commands)
                .recovery
                .insert(account.name.clone(), (State::CatchingUp, true));
            drive(&mut intents);
            assert!(intents.is_empty());
            assert_eq!(releases.borrow().len(), 1);
            assert!(sent.borrow().is_empty());
            assert_eq!(
                cache.borrow().order(&id).unwrap().status(),
                OrderStatus::Released
            );
            registry(commands)
                .recovery
                .insert(account.name.clone(), (State::Current, true));
        }
        drive(&mut intents);
        if matches!(mode, 21 | 24 | 25) && !valkey {
            let leg = &intents[0].legs[0];
            let target = cache.borrow().positions_open(None, None, None, None, None)[0].id;
            assert_eq!(leg.wire.position_id.as_deref(), Some(target.as_str()));
            assert_eq!(cache.borrow().position_id(&id).copied(), Some(target));
            assert_eq!(sent.borrow().len(), 1);
            if mode != 25 {
                let closes = (mode == 21).then(|| target.to_string());
                let cached = cache.borrow().order_owned(&id).unwrap();
                assert_eq!(parse_order_tags(&cached).unwrap().closes_position, closes);
                if mode == 24 {
                    // Let the captured submission reach the real sandbox so its fill is reported too.
                    let command = sent.borrow()[0].clone();
                    msgbus::send_trading_command(
                        MessagingSwitchboard::risk_engine_execute(),
                        command,
                    );
                    while !cache.borrow().order(&id).unwrap().is_closed() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    assert_eq!(
                        cache.borrow().order(&id).unwrap().status(),
                        OrderStatus::Filled
                    );
                    assert_eq!(
                        cache.borrow().position(&target).unwrap().quantity,
                        Quantity::from("7")
                    );
                } else {
                    submitted(cache, id.as_str());
                    accepted(cache, id.as_str());
                    let cached = cache.borrow().order_owned(&id).unwrap();
                    for event in cached.events().iter().filter(|e| {
                        matches!(e, OrderEventAny::Submitted(_) | OrderEventAny::Accepted(_))
                    }) {
                        msgbus::publish_order_event(
                            format!("events.order.{STRATEGY_ID}").into(),
                            event,
                        );
                    }
                }
                let events: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok())
                    .filter(|m| matches!(m, EngineMessage::OrderEvent {client_order_id, ..} if client_order_id == id.as_str()))
                    .collect();
                assert!(events.iter().any(|m| matches!(
                    m,
                    EngineMessage::OrderEvent {
                        event: OrderEventKind::Submitted,
                        ..
                    }
                )));
                if mode == 21 {
                    assert!(events.iter().any(|m| matches!(
                        m,
                        EngineMessage::OrderEvent {
                            event: OrderEventKind::Accepted,
                            ..
                        }
                    )));
                }
                // A closing primary gets its role at planning; its earlier held/released events precede that decision.
                assert!(events.iter().filter(|m| mode == 24 || matches!(m,
                    EngineMessage::OrderEvent {event: OrderEventKind::Submitted | OrderEventKind::Accepted, ..}
                )).all(|m| matches!(m, EngineMessage::OrderEvent {closes_position, ..} if *closes_position == closes)), "{events:?}");
                if mode == 24 {
                    assert!(events.iter().any(|m| matches!(
                        m,
                        EngineMessage::OrderEvent {
                            event: OrderEventKind::Filled,
                            ..
                        }
                    )));
                    return;
                }
            } else {
                assert_restarted_primary(
                    Restart {
                        unsent: false,
                        valkey: false,
                        quantity: "4",
                        closes: None,
                    },
                    id,
                    account,
                    commands,
                    cache,
                    meta,
                    &sent,
                    rx,
                    trader,
                )
                .await;
                return;
            }
        }
        if matches!(mode, 21 | 23) {
            let position = intents[0].legs[0].wire.position_id.clone().unwrap();
            assert_eq!(
                cache.borrow().position_id(&id).map(ToString::to_string),
                Some(position.clone()),
                "caller persists the closing primary target before submission"
            );
            assert_eq!(sent.borrow().len(), 1);
            let restart = Restart {
                unsent: mode == 23,
                valkey,
                quantity: "2",
                closes: Some(position),
            };
            assert_restarted_primary(
                restart, id, account, commands, cache, meta, &sent, rx, trader,
            )
            .await;
            return;
        }
        if mode == 15 {
            assert_eq!(intents.len(), 1);
            assert_eq!(releases.borrow().len(), 1);
            for leg in &mut intents[0].legs {
                leg.state = IntentLegState::Done(OrderStatus::Filled);
            }
            for record in registry(commands).orders.values_mut() {
                record.closed = true;
            }
            while rx.try_recv().is_ok() {}
            let fixture = Clx::new(Rc::clone(cache));
            let mut submit = intent_test_spec(&fixture, "later");
            submit.commands = Arc::clone(commands);
            registry(commands).commands.insert(
                command_key("later"),
                CommandEntry {
                    kind: CommandKind::Submit,
                    client_order_id: submit.client_order_id.clone(),
                },
            );
            let command = NodeCommand::Submit(submit.clone());
            prepare_command_releases(
                &command,
                releases,
                std::slice::from_ref(account),
                &settings_map,
                &mut intents,
                &virtuals,
                cache,
                trader,
                meta,
                &out,
                commands,
                &[],
                &now_ns,
                &|| 0,
            );
            handle_submit(
                &submit,
                settings,
                &mut intents,
                &virtuals,
                cache,
                trader,
                meta,
                &Watch::default(),
                &out,
                &now_ns,
                false,
                &|| 0,
            );
            let lines: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
            assert!(
                matches!(lines.iter().find(|line| matches!(line, EngineMessage::NettingPlan{..})), Some(EngineMessage::NettingPlan{command_id,..}) if command_id=="queued"),
                "{lines:?}"
            );
            assert!(
                matches!(lines.last(), Some(EngineMessage::Error{command_id:Some(id),code:ErrorCode::InvalidState,..}) if id=="later"),
                "{lines:?}"
            );
            assert!(releases.borrow().is_empty());
            return;
        }
        if mode == 14 {
            assert!(intents.is_empty());
            assert!(sent.borrow().is_empty());
            assert_eq!(
                cache.borrow().order(&id).unwrap().status(),
                OrderStatus::Denied
            );
            let lines: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
            assert_eq!(lines.iter().filter(|m|matches!(m,EngineMessage::OrderEvent{event:OrderEventKind::Denied,reason:Some(reason),..} if reason == "stopped: panic close")).count(),1);
            return;
        }
        if mode == 13 {
            assert_eq!(intents.len(), 1);
            assert!(sent.borrow().is_empty());
            assert!(matches!(intents[0].legs[0].state, IntentLegState::NotSent));
            assert!(matches!(intents[0].legs[1].state, IntentLegState::NotSent));
            assert!(
                !meta
                    .borrow()
                    .contains_key(&intents[0].legs[0].order.client_order_id())
            );
            assert_eq!(
                cache.borrow().order(&id).unwrap().status(),
                OrderStatus::Denied
            );
            let lines: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
            assert_eq!(
                lines
                    .iter()
                    .filter(|m| matches!(
                        m,
                        EngineMessage::OrderEvent {
                            event: OrderEventKind::Denied,
                            ..
                        }
                    ))
                    .count(),
                1
            );
            return;
        }
        if mode == 8 {
            assert!(intents.is_empty());
            assert!(sent.borrow().is_empty());
            assert_eq!(
                cache.borrow().order(&id).unwrap().status(),
                OrderStatus::Denied
            );
            let mut lines = Vec::new();
            while let Ok(line) = rx.try_recv() {
                lines.push(line);
            }
            assert!(lines.iter().any(|m| matches!(m,EngineMessage::OrderEvent{event:OrderEventKind::Denied,reason:Some(reason),..} if reason.starts_with("mixed_position:"))));
            return;
        }
        assert_eq!(intents.len(), 1);
        assert_eq!(sent.borrow().len(), 1);
        assert_eq!(intents[0].legs.len(), 2);
        assert_eq!(intents[0].legs[1].order.client_order_id(), id);
        assert_eq!(
            cache.borrow().order(&id).unwrap().quantity(),
            Quantity::from(if mode == 22 { "2" } else { "1" })
        );
        let child = intents[0].legs[0].order.client_order_id();
        if matches!(mode, 10..=12 | 22) {
            intents[0].legs[0].state = IntentLegState::Done(OrderStatus::Filled);
            virtuals.borrow_mut().apply(
                &account.name,
                Default::default(),
                vec![],
                now_ns(),
                &mut |_, _| None,
            );
            if mode == 10 {
                let mut primary = cache.borrow().order_owned(&id).unwrap();
                netting_algorithm()
                    .spawn_market(
                        &mut primary,
                        Quantity::from("0.5"),
                        TimeInForce::Gtc,
                        true,
                        None,
                        true,
                    )
                    .unwrap();
            } else if mode == 11 {
                FAIL_INTENT_SUBMIT.with(|flag| flag.set(true));
            }
            let handled = meta.borrow()[&id].handled.get();
            let local = meta.borrow()[&id].local;
            step_intent(
                &mut intents[0],
                &virtuals,
                cache,
                trader,
                meta,
                &out,
                Duration::from_secs(60),
                &now_ns,
                &|| 0,
            );
            if mode == 22 {
                assert_eq!(sent.borrow().len(), 2);
                let restart = Restart {
                    unsent: false,
                    valkey,
                    quantity: "2",
                    closes: None,
                };
                assert_restarted_primary(
                    restart, id, account, commands, cache, meta, &sent, rx, trader,
                )
                .await;
                return;
            }
            if mode == 12 {
                assert_eq!(meta.borrow()[&id].handled.get(), handled);
                assert_eq!(meta.borrow()[&id].local, local);
                return;
            }
            let lines: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
            assert_eq!(
                lines
                    .iter()
                    .filter(|m| matches!(
                        m,
                        EngineMessage::OrderEvent {
                            event: OrderEventKind::Denied,
                            ..
                        }
                    ))
                    .count(),
                1,
                "{lines:?}"
            );
            assert_eq!(
                cache.borrow().order(&id).unwrap().status(),
                OrderStatus::Denied
            );
            if mode == 10 {
                assert!(matches!(
                    intents[0].legs[1].state,
                    IntentLegState::Done(OrderStatus::Denied)
                ));
                assert!(lines.iter().any(|m| matches!(m, EngineMessage::NettingStatus{stopped:Some(reason),..} if reason.contains("quantity differs"))), "{lines:?}");
            } else {
                assert!(matches!(intents[0].legs[1].state, IntentLegState::NotSent));
            }
            return;
        }
        if mode == 7 {
            for target in [id, ClientOrderId::from("O-queued-proof")] {
                cancel(
                    &CancelSpec {
                        command_id: format!("cancel-{target}"),
                        client_order_id: target.to_string(),
                        account: account.clone(),
                        commands: Arc::clone(commands),
                    },
                    cache,
                    trader,
                    &out,
                );
                modify(
                    &ModifySpec {
                        expires_at: None,
                        command_id: format!("modify-{target}"),
                        client_order_id: target.to_string(),
                        account: account.clone(),
                        quantity: Some(Quantity::from("1")),
                        price: None,
                        trigger_price: None,
                        stop_in_market: StopInMarket::Reject,
                        commands: Arc::clone(commands),
                    },
                    cache,
                    trader,
                    meta,
                    &out,
                );
            }
        }
        if mode == 4 {
            submitted(cache, child.as_str());
            let event = OrderEventAny::Rejected(nautilus_model::events::OrderRejected::new(
                trader,
                StrategyId::from(STRATEGY_ID),
                instrument_id("SYN", &account.venue),
                child,
                AccountId::from(account.nautilus_account().as_str()),
                "venue refused".into(),
                UUID4::new(),
                UnixNanos::from(now_ns()),
                UnixNanos::from(now_ns()),
                false,
                false,
            ));
            cache.borrow_mut().update_order(&event).unwrap();
            msgbus::publish_order_event(format!("events.order.{STRATEGY_ID}").into(), &event);
            assert_eq!(
                cache.borrow().order(&id).unwrap().quantity(),
                Quantity::from("4")
            );
        } else if mode == 5 {
            // An unfilled child restores the primary, so even a stale ready plan cannot send it.
            netting_algorithm()
                .deny_order(&intents[0].legs[0].order, "venue refused".into())
                .unwrap();
            assert_eq!(
                cache.borrow().order(&id).unwrap().quantity(),
                Quantity::from("4")
            );
            let plan_legs = intents[0].legs.len();
            assert!(
                send_intent_leg(
                    &mut intents[0].legs[1],
                    account,
                    "proof",
                    plan_legs,
                    commands,
                    cache,
                    trader,
                    meta,
                    0
                )
                .is_err()
            );
        } else if mode == 6 {
            deny_pending(std::slice::from_ref(account), cache);
            intents[0].stop("panic close", &out, now_ns());
            assert_eq!(
                cache
                    .borrow()
                    .order(&ClientOrderId::from("O-queued-proof"))
                    .unwrap()
                    .status(),
                OrderStatus::Denied
            );
            assert_eq!(
                cache
                    .borrow()
                    .order(&ClientOrderId::from("O-held-proof"))
                    .unwrap()
                    .status(),
                OrderStatus::Emulated
            );
            let external_cancels = RefCell::new(HashMap::new());
            let env = ClxEnv {
                settings: None,
                cache,
                exec: None,
                trader_id: trader,
                meta,
                out: &out,
                deadline: Duration::from_secs(1),
                external_cancels: &external_cancels,
            };
            let mut run = clx_start(
                &PanicSpec {
                    expires_at: None,
                    command_id: "panic".into(),
                    accounts: vec![account.clone()],
                    commands: Arc::clone(commands),
                },
                &env,
            );
            clx_step(&mut run, &env);
            assert_eq!(
                cache
                    .borrow()
                    .order(&ClientOrderId::from("O-held-proof"))
                    .unwrap()
                    .status(),
                OrderStatus::Canceled
            );
        }
        step_intent(
            &mut intents[0],
            &virtuals,
            cache,
            trader,
            meta,
            &out,
            Duration::ZERO,
            &now_ns,
            &|| 1,
        );
        if mode == 7 {
            assert_eq!(releases.borrow().len(), 1, "second release must wait");
            drive(&mut intents);
            assert!(releases.borrow().is_empty());
            assert_eq!(
                cache
                    .borrow()
                    .order(&ClientOrderId::from("O-queued-proof"))
                    .unwrap()
                    .status(),
                OrderStatus::Denied
            );
        }
        assert_eq!(
            cache.borrow().order(&id).unwrap().status(),
            OrderStatus::Denied
        );
        assert_eq!(sent.borrow().len(), 1, "primary must never be submitted");
        let mut lines = Vec::new();
        while let Ok(line) = rx.try_recv() {
            lines.push(line);
        }
        if mode == 7 {
            assert_eq!(
                lines
                    .iter()
                    .filter(|m| matches!(
                        m,
                        EngineMessage::Error {
                            code: ErrorCode::InvalidState,
                            ..
                        }
                    ))
                    .count(),
                4,
                "{lines:?}"
            );
        }
        if mode == 7 {
            assert!(lines.iter().any(|m| matches!(m,EngineMessage::OrderEvent{client_order_id,event:OrderEventKind::Denied,reason:Some(reason),..} if client_order_id == "O-queued-proof" && reason == "intent_unknown: proof")), "{lines:?}");
        }
        assert!(
            lines.iter().any(
                |m| matches!(m, EngineMessage::NettingPlan{origin, ..} if origin == "trigger")
            )
        );
        assert!(lines.iter().any(|m| matches!(m, EngineMessage::OrderEvent{client_order_id, event: OrderEventKind::Denied, reason: Some(reason), cause_command_id: None, ..} if client_order_id == id.as_str() && reason.starts_with("stopped:"))), "{lines:?}");
    }

    #[tokio::test]
    async fn pending_rejected_reversal_close_denies_primary_without_submission() {
        pending_algorithm_proof(OrderType::Stop, 4).await;
    }
    #[tokio::test]
    async fn pending_restored_primary_quantity_cannot_submit_stale_plan() {
        pending_algorithm_proof(OrderType::Stop, 5).await;
    }
    #[tokio::test]
    async fn pending_panic_denies_planned_reversal_without_submission() {
        pending_algorithm_proof(OrderType::Stop, 6).await;
    }

    #[tokio::test]
    async fn pending_queued_behind_unknown_is_denied_with_intent_id() {
        pending_algorithm_proof(OrderType::Stop, 7).await;
    }
    #[tokio::test]
    async fn pending_mixed_at_trigger_is_denied_without_submission() {
        pending_algorithm_proof(OrderType::Stop, 8).await;
    }

    #[tokio::test]
    async fn pending_member_closed_before_primary_submit_is_denied() {
        pending_algorithm_proof(OrderType::Stop, 9).await;
    }

    #[tokio::test]
    async fn pending_limit_algorithm_release_spawn_and_deny_proof() {
        pending_algorithm_proof(OrderType::Limit, 0).await;
    }

    #[tokio::test]
    async fn pending_stop_algorithm_release_spawn_and_deny_proof() {
        pending_algorithm_proof(OrderType::Stop, 0).await;
    }

    #[tokio::test]
    async fn pending_reduced_primary_tied_submission_proof() {
        pending_algorithm_proof(OrderType::Stop, 1).await;
    }

    #[tokio::test]
    async fn pending_reduced_primary_untied_submission_proof() {
        pending_algorithm_proof(OrderType::Limit, 2).await;
    }

    #[tokio::test]
    async fn pending_rejected_spawn_restores_held_primary_proof() {
        pending_algorithm_proof(OrderType::Stop, 3).await;
    }

    // T7d1 gate: measure the native hedging simulator before implementing reversals.
    async fn measure_tied_hedging_order(reduce: bool) {
        let _guard = REPORT_NODE.lock().await;
        LocalSet::new()
            .run_until(async {
                let mut config = EngineConfig::dev();
                config.accounts[0].oms = Oms::Hedging;
                let account = account_defs(&config).remove(0);
                let trader = TraderId::from("TICKBREW-001");
                let mut node = LiveNode::builder(trader, Environment::Sandbox)
                    .unwrap()
                    .with_reconciliation(false)
                    .with_delay_post_stop_secs(0)
                    .add_simulated_exec_client(
                        Some(account.venue.clone()),
                        Box::new(SandboxExecutionClientFactory::new()),
                        Box::new(sandbox_config(&account, &config.accounts[0]).unwrap()),
                    )
                    .unwrap()
                    .build()
                    .unwrap();
                let cache = node.kernel().cache();
                cache
                    .borrow_mut()
                    .add_instrument(
                        build_instrument(&config.instruments[0], &account.venue).unwrap(),
                    )
                    .unwrap();
                let handle = node.handle();
                let stop = handle.clone();
                let task = tokio::task::spawn_local(async move {
                    tokio::time::timeout(Duration::from_secs(15), async {
                        while handle.state() != NodeState::Running {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                        let instrument = instrument_id("SYN", &account.venue);
                        let quote = |bid: &str, ask: &str| {
                            let ts = UnixNanos::from(now_ns());
                            get_data_event_sender()
                                .send(DataEvent::Data(Data::Quote(QuoteTick::new(
                                    instrument,
                                    Price::from(bid),
                                    Price::from(ask),
                                    Quantity::from("100"),
                                    Quantity::from("100"),
                                    ts,
                                    ts,
                                ))))
                                .unwrap();
                        };
                        quote("50.00", "50.25");
                        while cache.borrow().quote(&instrument).is_none() {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                        for (id, tied) in [("gate-open", false), ("gate-tied", true)] {
                            let mut params = test_order_params(id);
                            params.order_type = OrderType::Market;
                            params.price = None;
                            params.quantity = Quantity::from(if tied { "1" } else { "3" });
                            params.reduce_only = tied && reduce;
                            params.side = if tied && reduce {
                                OrderSide::Sell
                            } else {
                                OrderSide::Buy
                            };
                            let position = if tied {
                                Some(
                                    cache.borrow().positions_open(None, None, None, None, None)[0]
                                        .id,
                                )
                            } else {
                                None
                            };
                            let before =
                                position.map(|p| cache.borrow().position(&p).unwrap().avg_px_open);
                            let order =
                                new_order(&params).unwrap_or_else(|_| panic!("build gate order"));
                            let client = ClientId::new(&account.venue);
                            cache
                                .borrow_mut()
                                .add_order(order.clone(), position, Some(client), false)
                                .unwrap();
                            dispatch_submit_for(&order, trader, client, position);
                            loop {
                                let status = cache
                                    .borrow()
                                    .order(&ClientOrderId::from(id))
                                    .unwrap()
                                    .status();
                                if status == OrderStatus::Filled {
                                    break;
                                }
                                assert!(
                                    !matches!(
                                        status,
                                        OrderStatus::Denied
                                            | OrderStatus::Rejected
                                            | OrderStatus::Canceled
                                    ),
                                    "gate order ended {status:?}"
                                );
                                tokio::time::sleep(Duration::from_millis(5)).await;
                            }
                            if tied {
                                let cache = cache.borrow();
                                let positions = cache.positions_open(None, None, None, None, None);
                                assert_eq!(
                                    positions.len(),
                                    1,
                                    "tied order must keep exactly one open position"
                                );
                                assert_eq!(positions[0].id, position.unwrap());
                                assert_eq!(
                                    positions[0].quantity,
                                    Quantity::from(if reduce { "2" } else { "4" })
                                );
                                if reduce {
                                    assert_eq!(
                                        positions[0].avg_px_open,
                                        before.unwrap(),
                                        "partial reduction must preserve average entry price"
                                    );
                                }
                            } else {
                                quote("51.00", "51.25");
                                while cache.borrow().quote(&instrument).unwrap().ask_price
                                    != Price::from("51.25")
                                {
                                    tokio::time::sleep(Duration::from_millis(5)).await;
                                }
                            }
                        }
                    })
                    .await
                    .expect("hedging measurement timed out");
                });
                let watcher = tokio::task::spawn_local(async move {
                    let result = task.await;
                    stop.stop();
                    result
                });
                node.run_with_mode(NodeRunMode::Hosted).await.unwrap();
                watcher.await.unwrap().unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn hedging_gate_same_side_tied_market_adds_to_one_position() {
        measure_tied_hedging_order(false).await;
    }

    #[tokio::test]
    async fn hedging_gate_tied_partial_reduce_preserves_average_open_price() {
        measure_tied_hedging_order(true).await;
    }
    fn intent_test_spec(clx: &Clx, id: &str) -> SubmitSpec {
        let spec = SubmitSpec {
            expires_at: None,
            command_id: id.into(),
            client_order_id: format!("O-{id}"),
            account: dev_account(),
            symbol: "SYN".into(),
            side: Side::Sell,
            order_type: OrderType::Market,
            quantity: Quantity::from("3"),
            price: None,
            trigger_price: None,
            stop_in_market: StopInMarket::Reject,
            custody: Custody::Venue,
            commands: Arc::clone(&clx.commands),
        };
        registry(&clx.commands).commands.insert(
            command_key(id),
            CommandEntry {
                kind: CommandKind::Submit,
                client_order_id: spec.client_order_id.clone(),
            },
        );
        spec
    }
    fn intent_test_virtuals(clx: &Clx) -> VirtualTracker {
        intent_test_virtuals_with(clx, Authority::Full)
    }
    fn intent_test_virtuals_with(clx: &Clx, authority: Authority) -> VirtualTracker {
        let virtuals: VirtualTracker = Rc::default();
        virtuals.borrow_mut().apply(
            "SIM-001",
            tickbrew_proto::AccountSettings {
                position_mode: tickbrew_proto::settings::PositionMode::Netting,
                authority,
                ..Default::default()
            },
            virtual_members(&clx.cache.borrow(), &dev_account(), &clx.commands),
            1,
            &mut |_, _| None,
        );
        virtuals
    }
    fn deny_intent_close(clx: &Clx, id: ClientOrderId) {
        clx.cache
            .borrow_mut()
            .update_order(&OrderEventAny::Denied(
                nautilus_model::events::OrderDenied::new(
                    TraderId::from("TICKBREW-001"),
                    StrategyId::from(STRATEGY_ID),
                    instrument_id("SYN", "SIM1"),
                    id,
                    "venue refused".into(),
                    UUID4::new(),
                    UnixNanos::from(21u64),
                    UnixNanos::from(21u64),
                ),
            ))
            .unwrap();
    }

    #[test]
    fn netting_own_refuses_external_close_leg_without_sending_anything() {
        let sent = capture_trading_commands();
        let (cache, _) = cache_with_position("EXTERNAL");
        let mut clx = Clx::new(cache);
        // Defense against stale or incorrectly joined members.
        let virtuals = intent_test_virtuals(&clx);
        let mut intents = vec![];
        start_intent(
            &intent_test_spec(&clx, "own-defense"),
            tickbrew_proto::AccountSettings {
                authority: Authority::Own,
                ..Default::default()
            },
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            &|| 10,
            &|| 10,
        );
        assert!(matches!(
            clx.rx.try_recv().unwrap(),
            EngineMessage::Error {
                code: ErrorCode::NotOwned,
                ..
            }
        ));
        assert!(clx.rx.try_recv().is_err());
        assert!(sent.borrow().is_empty());
        assert!(intents.is_empty());
        assert!(clx.meta.borrow().is_empty());
        assert!(registry(&clx.commands).orders.is_empty());
    }

    #[test]
    fn netting_refuses_existing_close_before_acknowledgment() {
        let sent = capture_trading_commands();
        let (cache, target) = cache_with_position(STRATEGY_ID);
        let mut clx = Clx::new(cache);
        let _panic = clx.start("panic", LONG);
        // CLX reserves its close on its first step.
        let mut run = _panic;
        clx_step(&mut run, &clx.env(LONG));
        while clx.rx.try_recv().is_ok() {}
        let before = sent.borrow().len();
        let virtuals = intent_test_virtuals(&clx);
        let mut intents = vec![];
        start_intent(
            &intent_test_spec(&clx, "new"),
            Default::default(),
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            &|| 10,
            &|| 10,
        );
        assert!(matches!(clx.rx.try_recv().unwrap(),
            EngineMessage::Error {code: ErrorCode::InvalidState, message, ..}
                if message.contains(&target)));
        assert!(clx.rx.try_recv().is_err());
        assert_eq!(sent.borrow().len(), before);
        assert!(intents.is_empty());
    }

    #[test]
    fn netting_unknown_from_flat_never_claims_an_unrelated_cycle() {
        let _sent = capture_trading_commands();
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let mut clx = Clx::new(cache);
        let virtuals: VirtualTracker = Rc::default();
        virtuals.borrow_mut().apply(
            "SIM-001",
            tickbrew_proto::AccountSettings {
                position_mode: tickbrew_proto::settings::PositionMode::Netting,
                ..Default::default()
            },
            vec![],
            1,
            &mut |_, _| None,
        );
        let mut intents = vec![];
        let mut spec = intent_test_spec(&clx, "flat");
        spec.side = Side::Buy;
        start_intent(
            &spec,
            Default::default(),
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            &|| 10,
            &|| 10,
        );
        step_intent(
            &mut intents[0],
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            Duration::ZERO,
            &|| 20,
            &|| 20,
        );
        let mut member = virtual_members(&clx.cache.borrow(), &dev_account(), &clx.commands)
            .remove(0)
            .0;
        virtuals
            .borrow_mut()
            .position(member.clone(), true, 21, &mut |_, _| None);
        while clx.rx.try_recv().is_ok() {}
        step_intent(
            &mut intents[0],
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            Duration::ZERO,
            &|| 22,
            &|| 22,
        );
        project_intent_unknowns(&intents, &virtuals, &clx.out, 22);
        assert!(
            clx.rx.try_recv().is_err(),
            "unrelated cycle must not become unknown"
        );
        if let EngineMessage::PositionEvent {
            side,
            quantity,
            ts_closed,
            ..
        } = &mut member
        {
            *side = WireSide::Flat;
            *quantity = "0".into();
            *ts_closed = Some(23);
        }
        virtuals
            .borrow_mut()
            .position(member, true, 23, &mut |_, _| None);
        step_intent(
            &mut intents[0],
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            Duration::ZERO,
            &|| 24,
            &|| 24,
        );
        while clx.rx.try_recv().is_ok() {}
        start_intent(
            &intent_test_spec(&clx, "blocked"),
            Default::default(),
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            &|| 25,
            &|| 25,
        );
        assert!(matches!(clx.rx.try_recv().unwrap(), EngineMessage::Error {
            code: ErrorCode::InvalidState, message, ..} if message.contains("unknown outcome")));
    }
    #[test]
    fn netting_unknown_deadline_blocks_new_intents_and_late_outcome_never_resumes() {
        let sent = capture_trading_commands();
        let (cache, target) = cache_with_position(STRATEGY_ID);
        let mut clx = Clx::new(cache);
        let virtuals = intent_test_virtuals(&clx);
        let settings = tickbrew_proto::AccountSettings {
            reversal: tickbrew_proto::settings::Reversal::On,
            ..Default::default()
        };
        let mut intents = vec![];
        start_intent(
            &intent_test_spec(&clx, "first"),
            settings,
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            &|| 10,
            &|| 10,
        );
        assert_eq!(sent.borrow().len(), 1);
        step_intent(
            &mut intents[0],
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            Duration::from_nanos(10),
            &|| 20,
            &|| 20,
        );
        project_intent_unknowns(&intents, &virtuals, &clx.out, 20);
        let mut lines = vec![];
        while let Ok(m) = clx.rx.try_recv() {
            lines.push(m);
        }
        assert_eq!(
            lines
                .iter()
                .filter(|m| matches!(m, EngineMessage::NettingStatus { .. }))
                .count(),
            1,
            "unknown and not_sent belong in one status line"
        );
        assert!(lines.iter().any(|m| matches!(m, EngineMessage::NettingStatus {legs,..} if legs.iter().any(|l| l.status==tickbrew_proto::NettingLegStatus::Unknown))));
        assert!(lines.iter().any(|m| matches!(m, EngineMessage::NettingStatus {legs,stopped:Some(_),..} if legs.iter().any(|l| l.status==tickbrew_proto::NettingLegStatus::NotSent))));
        assert!(lines.iter().any(|m| matches!(
            m,
            EngineMessage::VirtualPosition {
                unknown: true,
                ts_event: 20,
                ..
            }
        )));
        start_intent(
            &intent_test_spec(&clx, "second"),
            settings,
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            &|| 21,
            &|| 21,
        );
        assert!(
            matches!(clx.rx.try_recv().unwrap(), EngineMessage::Error {code:ErrorCode::InvalidState,message,..} if message.contains("unknown outcome"))
        );
        assert!(!registry(&clx.commands).commands.contains_key("second"));
        fill_intent_test_close(&clx, intents[0].legs[0].order.client_order_id(), &target);
        feed_closed_intent_member(&clx, &virtuals);
        step_intent(
            &mut intents[0],
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            Duration::from_nanos(10),
            &|| 22,
            &|| 22,
        );
        project_intent_unknowns(&intents, &virtuals, &clx.out, 22);
        while clx.rx.try_recv().is_ok() {}
        assert_eq!(
            sent.borrow().len(),
            1,
            "late outcome never sends reversal entry"
        );
    }
    #[test]
    fn netting_unknown_clear_uses_outcome_timestamp() {
        let sent = capture_trading_commands();
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let mut clx = Clx::new(cache);
        let virtuals = intent_test_virtuals(&clx);
        let settings = tickbrew_proto::AccountSettings {
            reversal: tickbrew_proto::settings::Reversal::On,
            ..Default::default()
        };
        let mut intents = vec![];
        start_intent(
            &intent_test_spec(&clx, "first"),
            settings,
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            &|| 10,
            &|| 10,
        );
        assert_eq!(sent.borrow().len(), 1);
        step_intent(
            &mut intents[0],
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            Duration::from_nanos(10),
            &|| 20,
            &|| 20,
        );
        project_intent_unknowns(&intents, &virtuals, &clx.out, 20);
        let mut lines = vec![];
        while let Ok(m) = clx.rx.try_recv() {
            lines.push(m);
        }
        assert_eq!(
            lines
                .iter()
                .filter(|m| matches!(m, EngineMessage::NettingStatus { .. }))
                .count(),
            1,
            "unknown and not_sent belong in one status line"
        );
        assert!(lines.iter().any(|m| matches!(m, EngineMessage::NettingStatus {legs,..} if legs.iter().any(|l| l.status==tickbrew_proto::NettingLegStatus::Unknown))));
        assert!(lines.iter().any(|m| matches!(m, EngineMessage::NettingStatus {legs,stopped:Some(_),..} if legs.iter().any(|l| l.status==tickbrew_proto::NettingLegStatus::NotSent))));
        assert!(lines.iter().any(|m| matches!(
            m,
            EngineMessage::VirtualPosition {
                unknown: true,
                ts_event: 20,
                ..
            }
        )));
        start_intent(
            &intent_test_spec(&clx, "second"),
            settings,
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            &|| 21,
            &|| 21,
        );
        assert!(
            matches!(clx.rx.try_recv().unwrap(), EngineMessage::Error {code:ErrorCode::InvalidState,message,..} if message.contains("unknown outcome"))
        );
        assert!(!registry(&clx.commands).commands.contains_key("second"));
        deny_intent_close(&clx, intents[0].legs[0].order.client_order_id());
        step_intent(
            &mut intents[0],
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            Duration::from_nanos(10),
            &|| 22,
            &|| 22,
        );
        project_intent_unknowns(&intents, &virtuals, &clx.out, 22);
        assert!(matches!(
            clx.rx.try_recv().unwrap(),
            EngineMessage::VirtualPosition {
                unknown: false,
                ts_event: 21,
                ..
            }
        ));
        assert!(clx.rx.try_recv().is_err());
        assert_eq!(
            sent.borrow().len(),
            1,
            "late outcome never sends reversal entry"
        );
    }
    #[test]
    fn netting_rejected_close_stops_entry_and_in_progress_intent_refuses_another() {
        let sent = capture_trading_commands();
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let mut clx = Clx::new(cache);
        let virtuals = intent_test_virtuals(&clx);
        let settings = tickbrew_proto::AccountSettings {
            reversal: tickbrew_proto::settings::Reversal::On,
            ..Default::default()
        };
        let mut intents = vec![];
        start_intent(
            &intent_test_spec(&clx, "first"),
            settings,
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            &|| 10,
            &|| 10,
        );
        while clx.rx.try_recv().is_ok() {}
        start_intent(
            &intent_test_spec(&clx, "second"),
            settings,
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            &|| 11,
            &|| 11,
        );
        assert!(
            matches!(clx.rx.try_recv().unwrap(), EngineMessage::Error {code:ErrorCode::InvalidState,message,..} if message.contains("in progress"))
        );
        let id = intents[0].legs[0].order.client_order_id();
        submitted(&clx.cache, id.as_str());
        clx.cache
            .borrow_mut()
            .update_order(&OrderEventAny::Rejected(
                nautilus_model::events::OrderRejected::new(
                    TraderId::from("TICKBREW-001"),
                    StrategyId::from(STRATEGY_ID),
                    instrument_id("SYN", "SIM1"),
                    id,
                    AccountId::from("SIM1-001"),
                    "venue refused".into(),
                    UUID4::new(),
                    UnixNanos::from(21u64),
                    UnixNanos::from(21u64),
                    false,
                    false,
                ),
            ))
            .unwrap();
        step_intent(
            &mut intents[0],
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            Duration::from_secs(1),
            &|| 12,
            &|| 12,
        );
        project_intent_unknowns(&intents, &virtuals, &clx.out, 20);
        assert!(
            matches!(clx.rx.try_recv().unwrap(), EngineMessage::NettingStatus {stopped:Some(reason),legs,..} if reason.contains("rejected") && legs.len()==1 && legs[0].status==tickbrew_proto::NettingLegStatus::NotSent)
        );
        assert!(clx.rx.try_recv().is_err());
        assert_eq!(sent.borrow().len(), 1);
    }
    #[test]
    fn netting_raw_guard_counts_intents_and_orders() {
        let _sent = capture_trading_commands();
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let clx = Clx::new(cache);
        let virtuals = intent_test_virtuals(&clx);
        let mut spec = intent_test_spec(&clx, "active");
        spec.side = Side::Buy;
        let mut intents = vec![];
        start_intent(
            &spec,
            Default::default(),
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            &|| 10,
            &|| 10,
        );
        refresh_intents(
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            LONG,
            &|| 11,
            &|| 11,
            &clx.commands,
            &Cell::new(false),
            &mut FreezeWatch::new(|| 0),
        );
        let current = [(
            "SIM-001".into(),
            tickbrew_proto::AccountSettings {
                position_mode: tickbrew_proto::settings::PositionMode::Netting,
                ..Default::default()
            },
        )]
        .into_iter()
        .collect();
        let (tx, mut rx) = oneshot::channel();
        let mut pending = None;
        prepare_settings(
            &mut pending,
            false,
            &[dev_account()],
            &current,
            &clx.cache.borrow(),
            &virtuals.borrow(),
            &clx.commands,
            &[],
            "SIM-001".into(),
            Default::default(),
            tx,
        );
        let refusal = rx.try_recv().unwrap().unwrap_err();
        assert_eq!(refusal.0, ErrorCode::InvalidState);
        assert!(refusal.1.contains("0 open") && refusal.1.contains("1 intents"));
        assert!(pending.is_none());
    }
    fn fill_intent_test_close(clx: &Clx, id: ClientOrderId, target: &str) {
        let quantity = clx.cache.borrow().order(&id).unwrap().quantity();
        fill_intent_test_close_quantity(clx, id, target, quantity);
    }
    fn fill_intent_test_close_quantity(
        clx: &Clx,
        id: ClientOrderId,
        target: &str,
        quantity: Quantity,
    ) {
        accepted(&clx.cache, id.as_str());
        let order = clx.cache.borrow().order(&id).unwrap().clone();
        let fill = nautilus_model::events::OrderFilled::new(
            order.trader_id(),
            order.strategy_id(),
            order.instrument_id(),
            id,
            nautilus_model::identifiers::VenueOrderId::from("V-fill"),
            AccountId::from("SIM1-001"),
            nautilus_model::identifiers::TradeId::from(id.as_str()),
            order.order_side(),
            nautilus_model::enums::OrderType::Market,
            quantity,
            Price::from("100.00"),
            currency("USD").unwrap(),
            nautilus_model::enums::LiquiditySide::Taker,
            UUID4::new(),
            UnixNanos::from(30u64),
            UnixNanos::from(30u64),
            false,
            Some(PositionId::from(target)),
            None,
            None,
        );
        let mut cache = clx.cache.borrow_mut();
        cache
            .update_order(&OrderEventAny::Filled(fill.clone()))
            .unwrap();
        let mut position = cache.position(&PositionId::from(target)).unwrap().clone();
        position.apply(&fill);
        cache.update_position(&position).unwrap();
        drop(cache);
        clx.meta
            .borrow()
            .get(&id)
            .unwrap()
            .settle(OrderEventKind::Filled, true);
    }
    fn feed_closed_intent_member(clx: &Clx, virtuals: &VirtualTracker) {
        let cache = clx.cache.borrow();
        for p in cache.positions(None, None, None, None, None) {
            if !p.is_closed() {
                continue;
            }
            let member = EngineMessage::PositionEvent {
                owner: Owner::Tickbrew,
                event: PositionEventKind::Closed,
                account: "SIM-001".into(),
                symbol: "SYN".into(),
                position_id: p.id.to_string(),
                virtual_id: None,
                side: WireSide::Flat,
                quantity: p.quantity.to_string(),
                avg_px_open: average(p.avg_px_open),
                venue_avg_px_open: None,
                avg_px_close: p.avg_px_close.map(average),
                realized_pnl: "0".into(),
                currency: "USD".into(),
                ts_opened: p.ts_opened.as_u64(),
                ts_closed: p.ts_closed.map(|ts| ts.as_u64()),
                ts_event: p.ts_last.as_u64(),
                ts_init: p.ts_init.as_u64(),
            };
            virtuals
                .borrow_mut()
                .position(member, true, 30, &mut |_, _| None);
        }
        assert!(virtuals.borrow().open_cycle("SIM-001", "SYN").is_none());
    }
    fn queued_command_after_reversal_close(kind: &str) {
        let sent = capture_trading_commands();
        let (cache, target) = cache_with_position(STRATEGY_ID);
        let mut clx = Clx::new(cache);
        let virtuals = intent_test_virtuals(&clx);
        let mut intents = vec![];
        start_intent(
            &intent_test_spec(&clx, "reversal"),
            tickbrew_proto::AccountSettings {
                reversal: tickbrew_proto::settings::Reversal::On,
                ..Default::default()
            },
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            &|| 10,
            &|| 10,
        );
        assert_eq!(sent.borrow().len(), 1);
        let entry_id = intents[0].legs[1].order.client_order_id();
        fill_intent_test_close(&clx, intents[0].legs[0].order.client_order_id(), &target);
        feed_closed_intent_member(&clx, &virtuals);
        assert!(
            clx.cache
                .borrow()
                .positions_open(None, None, None, None, None)
                .is_empty()
        );
        while clx.rx.try_recv().is_ok() {}
        let mut account = dev_account();
        if kind == "other" {
            account.name = "OTHER".into();
        }
        let command = match kind {
            "shutdown" => NodeCommand::Shutdown,
            "stopping" => NodeCommand::Submit(intent_test_spec(&clx, "next")),
            _ => NodeCommand::PanicClose(PanicSpec {
                expires_at: None,
                command_id: "panic".into(),
                accounts: vec![account],
                commands: Arc::clone(&clx.commands),
            }),
        };
        let (tx, mut rx) = mpsc::unbounded_channel();
        tx.send(command).unwrap();
        let proceed = prepare_command_intents(
            &rx.try_recv().unwrap(),
            kind == "stopping",
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            LONG,
            &|| 40,
            &|| 40,
            &clx.commands,
            &Cell::new(true),
            &mut FreezeWatch::new(|| 0),
        );
        if kind == "other" {
            assert!(proceed);
            assert_eq!(
                sent.borrow().len(),
                2,
                "the unaffected account must progress"
            );
            assert!(clx.cache.borrow().order(&entry_id).is_some());
            assert!(clx.rx.try_recv().is_err());
        } else {
            assert_eq!(
                sent.borrow().len(),
                1,
                "queued {kind} must never send the entry"
            );
            assert!(clx.cache.borrow().order(&entry_id).is_none());
            assert_eq!(proceed, kind == "panic");
            assert!(
                matches!(clx.rx.try_recv().unwrap(), EngineMessage::NettingStatus {
                command_id, account, legs, stopped: Some(reason), ts_event: 40,
            } if command_id == "reversal" && account == "SIM-001" && legs.len() == 1
                && legs[0].client_order_id == entry_id.as_str()
                && legs[0].status == tickbrew_proto::NettingLegStatus::NotSent
                && reason == if kind == "panic" { "panic close" } else { "engine stopping" })
            );
            assert!(clx.rx.try_recv().is_err());
        }
    }

    const EXPIRING: [&str; 5] = ["submit", "modify", "close", "keep", "panic"];

    /// Each command of the node that carries `expires_at`, reserved as the server reserves it. Settings are the
    /// server's (`server.rs`).
    fn reserved_command(clx: &Clx, kind: &str, expires_at: Option<u64>) -> NodeCommand {
        match kind {
            "submit" => {
                let mut spec = reserved_submit(clx, OrderType::Market);
                spec.expires_at = expires_at;
                NodeCommand::Submit(spec)
            }
            "modify" => {
                let order = reserved_submit(clx, OrderType::Limit);
                let mut r = registry(&clx.commands);
                r.commands.clear();
                r.commands.insert(
                    "modify".into(),
                    CommandEntry {
                        kind: CommandKind::Modify,
                        client_order_id: order.client_order_id.clone(),
                    },
                );
                r.orders.get_mut(&order.client_order_id).unwrap().modify = Some("modify".into());
                NodeCommand::Modify(ModifySpec {
                    command_id: "modify".into(),
                    client_order_id: order.client_order_id,
                    account: dev_account(),
                    quantity: Some(Quantity::from("1")),
                    price: None,
                    trigger_price: None,
                    stop_in_market: StopInMarket::Reject,
                    expires_at,
                    commands: Arc::clone(&clx.commands),
                })
            }
            "close" | "keep" => {
                let keep = (kind == "keep").then_some(WireSide::Long);
                let mut spec = reserved_close(clx, "virtual-SYN", keep);
                spec.expires_at = expires_at;
                NodeCommand::ClosePosition(spec)
            }
            "panic" => {
                let accounts = account_defs(&EngineConfig::dev());
                let mut r = registry(&clx.commands);
                r.commands.insert(
                    "panic".into(),
                    CommandEntry {
                        kind: CommandKind::PanicClose,
                        client_order_id: String::new(),
                    },
                );
                r.clx_accounts.insert(
                    "panic".into(),
                    accounts.iter().map(|a| a.name.clone()).collect(),
                );
                NodeCommand::PanicClose(PanicSpec {
                    command_id: "panic".into(),
                    accounts,
                    expires_at,
                    commands: Arc::clone(&clx.commands),
                })
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn an_expired_command_of_the_node_is_refused_and_its_reservation_released() {
        for kind in EXPIRING {
            let mut clx = Clx::new(Rc::new(RefCell::new(
                nautilus_common::cache::Cache::default(),
            )));
            let command = reserved_command(&clx, kind, Some(100));
            assert!(refuse_expired(&command, 101, &clx.out), "{kind}");
            let lines: Vec<_> = std::iter::from_fn(|| clx.rx.try_recv().ok()).collect();
            assert!(
                matches!(
                    lines.as_slice(),
                    [EngineMessage::Error { command_id: Some(_), code: ErrorCode::Expired, message }]
                        if message == EXPIRED
                ),
                "{kind}: {lines:?}"
            );
            let r = registry(&clx.commands);
            assert!(r.commands.is_empty(), "{kind}");
            assert!(r.close_keys.is_empty(), "{kind}");
            assert!(r.clx_accounts.is_empty(), "{kind}");
            if kind == "modify" {
                // The order stays; only the modify's place as the command in flight is freed.
                assert_eq!(r.orders.len(), 1);
                assert!(r.orders.values().all(|o| o.modify.is_none()));
            } else {
                assert!(r.orders.is_empty(), "{kind}");
            }
        }
    }

    fn assert_not_expired(expires_at: Option<u64>, now: u64) {
        for kind in EXPIRING {
            let mut clx = Clx::new(Rc::new(RefCell::new(
                nautilus_common::cache::Cache::default(),
            )));
            let command = reserved_command(&clx, kind, expires_at);
            assert!(!refuse_expired(&command, now, &clx.out), "{kind}");
            assert!(clx.rx.try_recv().is_err(), "{kind}");
            assert_eq!(registry(&clx.commands).commands.len(), 1, "{kind}");
        }
    }

    #[test]
    fn a_command_is_not_expired_at_exactly_its_expires_at() {
        assert_not_expired(Some(100), 100);
    }

    #[test]
    fn a_command_without_expires_at_never_expires() {
        assert_not_expired(None, u64::MAX);
    }

    const SECOND: u64 = 1_000_000_000;

    /// A netting reversal as the driver runs it: the close leg is out and the entry waits for it. `host` is the
    /// clock the freeze is measured on.
    struct DrivenReversal {
        sent: Rc<RefCell<Vec<TradingCommand>>>,
        clx: Clx,
        virtuals: VirtualTracker,
        target: String,
        intents: Vec<MarketIntent>,
        host: Rc<Cell<u64>>,
        freeze: FreezeWatch,
    }

    impl DrivenReversal {
        /// The engine rested without any intent before the reversal arrived, `rest` after it last had one.
        fn start(rest: u64) -> Self {
            let sent = capture_trading_commands();
            let (cache, target) = cache_with_position(STRATEGY_ID);
            let clx = Clx::new(cache);
            let virtuals = intent_test_virtuals(&clx);
            let host = Rc::new(Cell::new(SECOND));
            let clock = Rc::clone(&host);
            let mut this = Self {
                sent,
                clx,
                virtuals,
                target,
                intents: Vec::new(),
                host,
                freeze: FreezeWatch::new(move || clock.get()),
            };
            // An earlier plan was seen active, then ended.
            this.plan("earlier", Side::Buy);
            this.end_turn();
            this.intents.clear();
            this.turn(SECOND);
            this.host.set(SECOND + rest);
            this.turn(SECOND + rest);
            this.sent.borrow_mut().clear();
            this.plan("reversal", Side::Sell);
            this.end_turn();
            while this.clx.rx.try_recv().is_ok() {}
            assert_eq!(this.sent.borrow().len(), 1, "only the close leg is out");
            this
        }

        fn plan(&mut self, id: &str, side: Side) {
            let mut spec = intent_test_spec(&self.clx, id);
            spec.side = side;
            start_intent(
                &spec,
                tickbrew_proto::AccountSettings {
                    reversal: tickbrew_proto::settings::Reversal::On,
                    ..Default::default()
                },
                &mut self.intents,
                &self.virtuals,
                &self.clx.cache,
                TraderId::from("TICKBREW-001"),
                &self.clx.meta,
                &self.clx.out,
                &|| 10,
                &|| 10,
            );
        }

        fn end_turn(&mut self) {
            self.freeze.look(&mut self.intents, &self.clx.out, &|| 20);
        }

        /// One turn of the driver at host time `now`, as far as intents go.
        fn turn(&mut self, now: u64) {
            self.host.set(now);
            refresh_intents(
                &mut self.intents,
                &self.virtuals,
                &self.clx.cache,
                TraderId::from("TICKBREW-001"),
                &self.clx.meta,
                &self.clx.out,
                LONG,
                &|| 20,
                &|| 20,
                &self.clx.commands,
                &Cell::new(false),
                &mut self.freeze,
            );
            self.end_turn();
        }

        fn close_leg(&self) -> ClientOrderId {
            self.intents[0].legs[0].order.client_order_id()
        }

        fn fill_close(&self, id: ClientOrderId) {
            fill_intent_test_close(&self.clx, id, &self.target);
            feed_closed_intent_member(&self.clx, &self.virtuals);
        }

        fn netting_statuses(&mut self) -> Vec<EngineMessage> {
            std::iter::from_fn(|| self.clx.rx.try_recv().ok())
                .filter(|m| matches!(m, EngineMessage::NettingStatus { .. }))
                .collect()
        }
    }

    fn not_sent_expired(entry: &str) -> EngineMessage {
        EngineMessage::NettingStatus {
            command_id: "reversal".into(),
            account: "SIM-001".into(),
            legs: vec![tickbrew_proto::NettingStatusLeg {
                client_order_id: entry.into(),
                status: tickbrew_proto::NettingLegStatus::NotSent,
            }],
            stopped: Some("expired".into()),
            ts_event: 20,
        }
    }

    fn deadline_ns() -> u64 {
        tickbrew_proto::ORDER_DEADLINE.as_nanos() as u64
    }

    #[test]
    fn a_freeze_stops_the_leg_of_a_reversal_that_still_waits() {
        let mut run = DrivenReversal::start(0);
        let entry = run.intents[0].legs[1].order.client_order_id();
        // The close filled while the engine was stopped: both arrive in the same turn.
        run.fill_close(run.close_leg());
        run.turn(SECOND + deadline_ns() + 1);
        assert_eq!(run.sent.borrow().len(), 1, "the entry is never sent");
        assert!(run.clx.cache.borrow().order(&entry).is_none());
        assert!(registry(&run.clx.commands).orders[entry.as_str()].closed);
        assert_eq!(run.netting_statuses(), [not_sent_expired(entry.as_str())]);
    }

    #[test]
    fn the_same_reversal_after_a_long_rest_sends_all_its_legs() {
        let hour = 3_600 * SECOND;
        let mut run = DrivenReversal::start(hour);
        let entry = run.intents[0].legs[1].order.client_order_id();
        run.fill_close(run.close_leg());
        // Exactly the deadline apart is not a freeze.
        run.turn(SECOND + hour + deadline_ns());
        assert_eq!(run.sent.borrow().len(), 2, "both legs are sent");
        assert!(run.clx.cache.borrow().order(&entry).is_some());
        assert!(run.netting_statuses().is_empty());
    }

    #[test]
    fn a_reducing_leg_goes_on_after_a_freeze() {
        let mut run = DrivenReversal::start(0);
        let close = run.close_leg();
        let entry = run.intents[0].legs[1].order.client_order_id();
        run.turn(SECOND + deadline_ns() + 1);
        assert_eq!(run.netting_statuses(), [not_sent_expired(entry.as_str())]);
        assert!(matches!(
            run.intents[0].legs[0].state,
            IntentLegState::Sent(_)
        ));
        assert!(!registry(&run.clx.commands).orders[close.as_str()].closed);
        run.fill_close(close);
        run.turn(SECOND + deadline_ns() + 2);
        assert!(run.intents.is_empty(), "the close ran to its end");
        assert_eq!(run.sent.borrow().len(), 1);
        assert!(run.netting_statuses().is_empty());
    }

    #[test]
    fn a_stop_being_converted_places_its_market_order_after_a_freeze() {
        let mut run = DrivenReversal::start(0);
        let entry = run.intents[0].legs[1].order.client_order_id();
        add_limit(&run.clx.cache, "O-9", STRATEGY_ID);
        accepted(&run.clx.cache, "O-9");
        track_stop(
            &run.clx,
            "O-9",
            "stop-9",
            Conversion::Waiting {
                cause: "modify-9".into(),
            },
            true,
        );
        run.turn(SECOND + deadline_ns() + 1);
        assert_eq!(run.netting_statuses(), [not_sent_expired(entry.as_str())]);
        convert_after_the_panic_close(
            &run.clx,
            Job::Canceled {
                order: ClientOrderId::from("O-9"),
                cause: "modify-9".into(),
                leaves: Some("2".into()),
            },
        );
        assert_eq!(
            run.sent.borrow().len(),
            2,
            "the close leg and the market order"
        );
        assert!(matches!(
            run.sent.borrow().last(),
            Some(TradingCommand::SubmitOrder(_))
        ));
        assert_eq!(
            conversion_lines(&mut run.clx)
                .into_iter()
                .map(|line| line.0)
                .collect::<Vec<_>>(),
            [ConversionStage::MarketSubmitted]
        );
    }

    #[test]
    fn netting_queued_panic_never_sends_ready_reversal() {
        queued_command_after_reversal_close("panic");
    }

    #[test]
    fn netting_queued_shutdown_never_sends_ready_reversal() {
        queued_command_after_reversal_close("shutdown");
    }

    #[test]
    fn netting_queued_command_on_stopping_node_never_sends_ready_reversal() {
        queued_command_after_reversal_close("stopping");
    }

    #[test]
    fn netting_queued_panic_allows_other_account_reversal() {
        queued_command_after_reversal_close("other");
    }

    #[test]
    fn netting_panic_stops_reversal_and_adopts_close_without_sending_entry() {
        let sent = capture_trading_commands();
        let (cache, target) = cache_with_position(STRATEGY_ID);
        let mut clx = Clx::new(cache);
        let virtuals = intent_test_virtuals(&clx);
        let settings = tickbrew_proto::AccountSettings {
            reversal: tickbrew_proto::settings::Reversal::On,
            ..Default::default()
        };
        let mut intents = vec![];
        start_intent(
            &intent_test_spec(&clx, "first"),
            settings,
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            &|| 10,
            &|| 10,
        );
        while clx.rx.try_recv().is_ok() {}
        intents[0].stop("panic close", &clx.out, 11);
        let mut run = clx.start("panic", LONG);
        assert!(
            matches!(clx.rx.try_recv().unwrap(), EngineMessage::NettingStatus {stopped:Some(reason),legs,..} if reason=="panic close" && legs.len()==1)
        );
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert_eq!(sent.borrow().len(), 1, "CLX adopts the existing close");
        fill_intent_test_close(&clx, intents[0].legs[0].order.client_order_id(), &target);
        feed_closed_intent_member(&clx, &virtuals);
        step_intent(
            &mut intents[0],
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            LONG,
            &|| 31,
            &|| 31,
        );
        project_intent_unknowns(&intents, &virtuals, &clx.out, 20);
        assert!(clx_step(&mut run, &clx.env(LONG)));
        assert_eq!(sent.borrow().len(), 1, "stopped entry is never sent");
    }
    #[test]
    fn netting_panic_adopts_partial_reduction_then_closes_the_remaining_member_quantity() {
        let sent = capture_trading_commands();
        let (cache, target) = cache_with_position(STRATEGY_ID);
        let clx = Clx::new(cache);
        let virtuals = intent_test_virtuals(&clx);
        let mut spec = intent_test_spec(&clx, "partial");
        spec.quantity = Quantity::from("1");
        let mut intents = vec![];
        start_intent(
            &spec,
            tickbrew_proto::AccountSettings::default(),
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            &|| 10,
            &|| 10,
        );
        let mut run = clx.start("panic", LONG);
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert_eq!(sent.borrow().len(), 1);
        fill_intent_test_close(&clx, intents[0].legs[0].order.client_order_id(), &target);
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        let next = sent
            .borrow()
            .iter()
            .filter_map(|cmd| {
                if let TradingCommand::SubmitOrder(cmd) = cmd {
                    Some(cmd.clone())
                } else {
                    None
                }
            })
            .next_back()
            .unwrap();
        assert_eq!(sent.borrow().len(), 2);
        assert_eq!(next.position_id, Some(PositionId::from(target.as_str())));
        let order = clx
            .cache
            .borrow()
            .order(&next.client_order_id)
            .unwrap()
            .clone();
        assert_eq!(order.quantity(), Quantity::from("1"));
        assert!(order.is_reduce_only());
        fill_intent_test_close(&clx, next.client_order_id, &target);
        assert!(clx_step(&mut run, &clx.env(LONG)));
        assert!(
            clx.cache
                .borrow()
                .position(&PositionId::from(target.as_str()))
                .unwrap()
                .is_closed()
        );
    }
    #[test]
    fn netting_unknown_of_a_closed_cycle_does_not_clear_a_later_cycles_unknown() {
        let _sent = capture_trading_commands();
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let mut clx = Clx::new(cache);
        let virtuals = intent_test_virtuals(&clx);
        let mut intents = vec![];
        start_intent(
            &intent_test_spec(&clx, "old"),
            tickbrew_proto::AccountSettings::default(),
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            &|| 10,
            &|| 10,
        );
        step_intent(
            &mut intents[0],
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            Duration::ZERO,
            &|| 20,
            &|| 20,
        );
        project_intent_unknowns(&intents, &virtuals, &clx.out, 20);
        while clx.rx.try_recv().is_ok() {}
        let mut member = virtual_members(&clx.cache.borrow(), &dev_account(), &clx.commands)
            .remove(0)
            .0;
        if let EngineMessage::PositionEvent {
            side,
            quantity,
            ts_closed,
            ..
        } = &mut member
        {
            *side = WireSide::Flat;
            *quantity = "0".into();
            *ts_closed = Some(21);
        }
        virtuals
            .borrow_mut()
            .position(member.clone(), true, 21, &mut |_, _| None);
        step_intent(
            &mut intents[0],
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            Duration::ZERO,
            &|| 21,
            &|| 21,
        );
        project_intent_unknowns(&intents, &virtuals, &clx.out, 20);
        if let EngineMessage::PositionEvent {
            side,
            quantity,
            position_id,
            ts_opened,
            ts_closed,
            ..
        } = &mut member
        {
            *side = WireSide::Long;
            *quantity = "2".into();
            *position_id = "new-cycle".into();
            *ts_opened = 22;
            *ts_closed = None;
        }
        virtuals
            .borrow_mut()
            .position(member, true, 22, &mut |_, _| None);
        virtuals
            .borrow_mut()
            .set_unknown("SIM-001", "SYN", true, 23);
        deny_intent_close(&clx, intents[0].legs[0].order.client_order_id());
        while clx.rx.try_recv().is_ok() {}
        step_intent(
            &mut intents[0],
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            Duration::ZERO,
            &|| 30,
            &|| 30,
        );
        project_intent_unknowns(&intents, &virtuals, &clx.out, 20);
        assert!(
            clx.rx.try_recv().is_err(),
            "an old resolved intent cannot change a current cycle"
        );
    }
    #[test]
    fn netting_reversal_entry_unknown_blocks_a_new_intent_from_flat() {
        let sent = capture_trading_commands();
        let (cache, target) = cache_with_position(STRATEGY_ID);
        let mut clx = Clx::new(cache);
        let virtuals = intent_test_virtuals(&clx);
        let mut member = virtual_members(&clx.cache.borrow(), &dev_account(), &clx.commands)
            .remove(0)
            .0;
        let settings = tickbrew_proto::AccountSettings {
            reversal: tickbrew_proto::settings::Reversal::On,
            ..Default::default()
        };
        let mut intents = vec![];
        start_intent(
            &intent_test_spec(&clx, "reverse"),
            settings,
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            &|| 10,
            &|| 10,
        );
        fill_intent_test_close(&clx, intents[0].legs[0].order.client_order_id(), &target);
        if let EngineMessage::PositionEvent {
            side,
            quantity,
            ts_closed,
            ..
        } = &mut member
        {
            *side = WireSide::Flat;
            *quantity = "0".into();
            *ts_closed = Some(30);
        }
        virtuals
            .borrow_mut()
            .position(member, true, 30, &mut |_, _| None);
        step_intent(
            &mut intents[0],
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            LONG,
            &|| 31,
            &|| 31,
        );
        project_intent_unknowns(&intents, &virtuals, &clx.out, 20);
        assert_eq!(sent.borrow().len(), 2);
        step_intent(
            &mut intents[0],
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            Duration::from_nanos(10),
            &|| 50,
            &|| 50,
        );
        project_intent_unknowns(&intents, &virtuals, &clx.out, 20);
        while clx.rx.try_recv().is_ok() {}
        start_intent(
            &intent_test_spec(&clx, "next"),
            settings,
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            &|| 51,
            &|| 51,
        );
        assert!(
            matches!(clx.rx.try_recv().unwrap(),EngineMessage::Error {code:ErrorCode::InvalidState,message,..} if message.contains("unknown outcome"))
        );
        assert_eq!(sent.borrow().len(), 2);
    }
    #[test]
    fn netting_deadline_starts_at_leg_submission_instead_of_planning() {
        let _sent = capture_trading_commands();
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let mut clx = Clx::new(cache);
        let virtuals = intent_test_virtuals(&clx);
        let mut spec = intent_test_spec(&clx, "clock");
        spec.quantity = Quantity::from("1");
        let mut intents = vec![];
        let now = Cell::new(11u64);
        start_intent(
            &spec,
            tickbrew_proto::AccountSettings::default(),
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            &|| 9_000_000_000,
            &|| {
                let ts = now.get();
                now.set(ts + 1);
                ts
            },
        );
        while clx.rx.try_recv().is_ok() {}
        step_intent(
            &mut intents[0],
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            Duration::from_nanos(10),
            &|| 1,
            &|| 20,
        );
        project_intent_unknowns(&intents, &virtuals, &clx.out, 20);
        assert!(
            clx.rx.try_recv().is_err(),
            "planning time must not shorten the leg deadline"
        );
        step_intent(
            &mut intents[0],
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            Duration::from_nanos(10),
            &|| 2,
            &|| 21,
        );
        project_intent_unknowns(&intents, &virtuals, &clx.out, 20);
        assert!(
            matches!(clx.rx.try_recv().unwrap(),EngineMessage::NettingStatus {ts_event:2,legs,..} if legs.len()==1 && legs[0].status==tickbrew_proto::NettingLegStatus::Unknown)
        );
    }
    #[test]
    fn unknown_entry_does_not_claim_the_plan_was_stopped() {
        let _sent = capture_trading_commands();
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let mut clx = Clx::new(cache);
        let virtuals = intent_test_virtuals(&clx);
        let mut spec = intent_test_spec(&clx, "entry");
        spec.side = Side::Buy;
        let mut intents = vec![];
        start_intent(
            &spec,
            Default::default(),
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            &|| 10,
            &|| 10,
        );
        while clx.rx.try_recv().is_ok() {}
        step_intent(
            &mut intents[0],
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            Duration::ZERO,
            &|| 20,
            &|| 20,
        );
        project_intent_unknowns(&intents, &virtuals, &clx.out, 20);
        let mut statuses = vec![];
        while let Ok(m) = clx.rx.try_recv() {
            if let EngineMessage::NettingStatus { legs, stopped, .. } = m {
                statuses.push((legs, stopped));
            }
        }
        assert_eq!(statuses.len(), 1);
        assert_eq!(statuses[0].0.len(), 1);
        assert_eq!(
            statuses[0].0[0].status,
            tickbrew_proto::NettingLegStatus::Unknown
        );
        assert_eq!(statuses[0].1, None);
    }

    #[test]
    fn two_intents_share_one_unknown_projection_without_alternation() {
        let _sent = capture_trading_commands();
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let mut clx = Clx::new(cache);
        let virtuals = intent_test_virtuals(&clx);
        let mut intents = vec![];
        for id in ["unknown", "other"] {
            let mut next = vec![];
            let mut spec = intent_test_spec(&clx, id);
            spec.side = Side::Buy;
            start_intent(
                &spec,
                Default::default(),
                &mut next,
                &virtuals,
                &clx.cache,
                TraderId::from("TICKBREW-001"),
                &clx.meta,
                &clx.out,
                &|| 10,
                &|| 10,
            );
            assert_eq!(next.len(), 1);
            if id == "unknown" {
                step_intent(
                    &mut next[0],
                    &virtuals,
                    &clx.cache,
                    TraderId::from("TICKBREW-001"),
                    &clx.meta,
                    &clx.out,
                    Duration::ZERO,
                    &|| 20,
                    &|| 20,
                );
            }
            intents.extend(next);
        }
        while clx.rx.try_recv().is_ok() {}
        for _ in 0..2 {
            for intent in &mut intents {
                step_intent(
                    intent,
                    &virtuals,
                    &clx.cache,
                    TraderId::from("TICKBREW-001"),
                    &clx.meta,
                    &clx.out,
                    Duration::from_secs(1),
                    &|| 20,
                    &|| 20,
                );
            }
            project_intent_unknowns(&intents, &virtuals, &clx.out, 20);
        }
        let mut values = vec![];
        while let Ok(m) = clx.rx.try_recv() {
            if let EngineMessage::VirtualPosition { unknown, .. } = m {
                values.push(unknown);
            }
        }
        assert_eq!(values, vec![true]);
    }
    fn explicit_test_action(
        clx: &Clx,
        virtuals: &VirtualTracker,
        intents: &mut Vec<MarketIntent>,
        id: &str,
        keep: Option<tickbrew_proto::PositionSide>,
    ) {
        start_intent_action(
            &intent_test_spec(clx, id),
            Default::default(),
            intents,
            virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            &|| 10,
            &|| 10,
            Some(keep),
        );
    }

    #[test]
    fn explicit_close_and_keep_refuse_an_active_intent() {
        let sent = capture_trading_commands();
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let mut clx = Clx::new(cache);
        let virtuals = intent_test_virtuals(&clx);
        let mut intents = vec![];
        explicit_test_action(&clx, &virtuals, &mut intents, "first", None);
        while clx.rx.try_recv().is_ok() {}
        for (id, keep) in [
            ("close", None),
            ("keep", Some(tickbrew_proto::PositionSide::Long)),
        ] {
            explicit_test_action(&clx, &virtuals, &mut intents, id, keep);
            assert!(
                matches!(clx.rx.try_recv().unwrap(), EngineMessage::Error { code: ErrorCode::InvalidState, message, .. } if message == "an intent on SYN is in progress")
            );
            assert!(clx.rx.try_recv().is_err());
        }
        assert_eq!(sent.borrow().len(), 1);
    }

    #[test]
    fn explicit_close_skips_an_unknown_close_and_refuses_when_nothing_remains() {
        let sent = capture_trading_commands();
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let mut clx = Clx::new(cache);
        let virtuals = intent_test_virtuals(&clx);
        let mut intents = vec![];
        explicit_test_action(&clx, &virtuals, &mut intents, "first", None);
        step_intent(
            &mut intents[0],
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            Duration::ZERO,
            &|| 20,
            &|| 20,
        );
        while clx.rx.try_recv().is_ok() {}
        explicit_test_action(&clx, &virtuals, &mut intents, "second", None);
        assert!(
            matches!(clx.rx.try_recv().unwrap(), EngineMessage::Error { code: ErrorCode::InvalidState, message, .. } if message == "no open member without a close in flight")
        );
        assert!(clx.rx.try_recv().is_err());
        assert_eq!(sent.borrow().len(), 1);
    }

    #[test]
    fn panic_adopts_virtual_close_without_a_second_submission() {
        let sent = capture_trading_commands();
        let (cache, target) = cache_with_position(STRATEGY_ID);
        let mut clx = Clx::new(cache);
        let virtuals = intent_test_virtuals(&clx);
        let mut intents = vec![];
        explicit_test_action(&clx, &virtuals, &mut intents, "first", None);
        while clx.rx.try_recv().is_ok() {}
        let mut run = clx.start("panic", LONG);
        assert!(!clx_step(&mut run, &clx.env(LONG)));
        assert_eq!(sent.borrow().len(), 1);
        fill_intent_test_close(&clx, intents[0].legs[0].order.client_order_id(), &target);
        assert!(clx_step(&mut run, &clx.env(LONG)));
        assert_eq!(sent.borrow().len(), 1);
        let plans = clx.plans();
        assert_eq!(plans.len(), 1);
        assert_eq!(plans[0].target_id, target);
        assert_eq!(plans[0].child_command_id, "first");
    }

    #[test]
    fn idle_refresh_never_borrows_cache_or_locks_registry_or_reads_clock() {
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let clx = Clx::new(cache);
        let virtuals = intent_test_virtuals(&clx);
        let _cache_guard = clx.cache.borrow_mut();
        let _registry_guard = registry(&clx.commands);
        refresh_intents(
            &mut vec![],
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            LONG,
            &|| panic!("idle clock"),
            &|| panic!("idle clock"),
            &clx.commands,
            &Cell::new(false),
            &mut FreezeWatch::new(|| 0),
        );
    }
    fn mixed_action_fixture() -> (Clx, VirtualTracker) {
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let instrument = build_instrument(&EngineConfig::dev().instruments[0], "SIM1").unwrap();
        let fill = nautilus_model::events::OrderFilled::new(
            TraderId::from("TICKBREW-001"),
            StrategyId::from(STRATEGY_ID),
            instrument.id(),
            ClientOrderId::from("X-2"),
            nautilus_model::identifiers::VenueOrderId::from("V-2"),
            AccountId::from("SIM1-001"),
            nautilus_model::identifiers::TradeId::from("T-2"),
            OrderSide::Sell,
            nautilus_model::enums::OrderType::Market,
            Quantity::from("3"),
            Price::from("100.00"),
            currency("USD").unwrap(),
            nautilus_model::enums::LiquiditySide::Taker,
            UUID4::new(),
            UnixNanos::from(2u64),
            UnixNanos::from(2u64),
            false,
            Some(PositionId::from("SYN.SIM1-EXT-2")),
            None,
            None,
        );
        cache
            .borrow_mut()
            .add_position(
                &nautilus_model::position::Position::new(&instrument, fill),
                OmsType::Hedging,
            )
            .unwrap();
        let clx = Clx::new(cache);
        let virtuals = intent_test_virtuals(&clx);
        (clx, virtuals)
    }

    fn action_after_unknown(keep: Option<tickbrew_proto::PositionSide>) {
        let sent = capture_trading_commands();
        let (mut clx, virtuals) = mixed_action_fixture();
        let mut intents = vec![];
        explicit_test_action(
            &clx,
            &virtuals,
            &mut intents,
            "first",
            Some(tickbrew_proto::PositionSide::Short),
        );
        step_intent(
            &mut intents[0],
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            Duration::ZERO,
            &|| 20,
            &|| 20,
        );
        while clx.rx.try_recv().is_ok() {}
        explicit_test_action(&clx, &virtuals, &mut intents, "second", keep);
        let mut lines = vec![];
        while let Ok(line) = clx.rx.try_recv() {
            lines.push(line);
        }
        assert!(
            !lines
                .iter()
                .any(|m| matches!(m, EngineMessage::Error { .. })),
            "{lines:?}"
        );
        assert!(lines.iter().any(|m| matches!(m, EngineMessage::NettingPlan { legs, quantity, side: Some(Side::Buy), .. }
            if legs.len() == 1 && legs[0].position_id.as_deref() == Some("SYN.SIM1-EXT-2") && quantity == "3")));
        assert_eq!(sent.borrow().len(), 2);
    }

    #[test]
    fn virtual_close_with_unresolved_unknown_closes_only_the_other_member() {
        action_after_unknown(None);
    }

    #[test]
    fn keep_with_unresolved_unknown_closes_only_the_other_side() {
        action_after_unknown(Some(tickbrew_proto::PositionSide::Long));
    }

    #[test]
    fn keep_leaves_out_a_member_with_a_close_in_flight() {
        let sent = capture_trading_commands();
        let (mut clx, virtuals) = mixed_action_fixture();
        let mut intents = vec![];
        explicit_test_action(
            &clx,
            &virtuals,
            &mut intents,
            "first",
            Some(tickbrew_proto::PositionSide::Short),
        );
        step_intent(
            &mut intents[0],
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
            Duration::ZERO,
            &|| 20,
            &|| 20,
        );
        while clx.rx.try_recv().is_ok() {}
        explicit_test_action(
            &clx,
            &virtuals,
            &mut intents,
            "second",
            Some(tickbrew_proto::PositionSide::Short),
        );
        assert!(
            matches!(clx.rx.try_recv().unwrap(), EngineMessage::Error { code: ErrorCode::InvalidState, message, .. } if message == "no open member without a close in flight")
        );
        assert!(clx.rx.try_recv().is_err());
        assert_eq!(sent.borrow().len(), 1);
    }
    #[test]
    fn external_apart_position_keeps_the_phase_one_close_refusal() {
        let sent = capture_trading_commands();
        let (cache, target) = cache_with_position("EXTERNAL");
        let mut clx = Clx::new(cache);
        let virtuals = intent_test_virtuals_with(&clx, Authority::Own);
        assert_eq!(
            virtuals.borrow().member_virtual_id("SIM-001", &target),
            None
        );
        let spec = CloseSpec {
            expires_at: None,
            command_id: "external".into(),
            client_order_id: "O-external".into(),
            account: dev_account(),
            position_id: target,
            commands: Arc::clone(&clx.commands),
        };
        close_position(
            &spec,
            Authority::Own,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &clx.out,
        );
        assert!(matches!(
            clx.rx.try_recv().unwrap(),
            EngineMessage::Error {
                code: ErrorCode::NotOwned,
                ..
            }
        ));
        assert!(clx.rx.try_recv().is_err());
        assert!(sent.borrow().is_empty());
    }
    fn raw_close_reservations(restored: bool) {
        let sent = capture_trading_commands();
        let (cache, position) = cache_with_position(STRATEGY_ID);
        let mut spec = close_spec_for(&position);
        let meta = Meta::default();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let out = Output::Test(tx);
        for n in 1..=2 {
            registry(&spec.commands).orders.insert(
                format!("O-{n}"),
                open_close_record(&position, &format!("close-{n}")),
            );
        }
        for n in 1..=2 {
            spec.client_order_id = format!("O-{n}");
            spec.command_id = format!("close-{n}");
            close_position(
                &spec,
                Authority::Full,
                &cache,
                TraderId::from("TICKBREW-001"),
                &meta,
                &out,
            );
            if n == 1 && restored {
                submitted(&cache, "O-1");
                meta.borrow_mut().clear();
                let snapshots = rebuild_orders(
                    &cache.borrow(),
                    std::slice::from_ref(&spec.account),
                    &spec.commands,
                    &meta,
                    &Watch::default(),
                )
                .unwrap();
                assert_eq!(snapshots.len(), 1);
            }
            assert!(meta.borrow().contains_key(&ClientOrderId::from("O-1")));
            assert!(!meta.borrow().contains_key(&ClientOrderId::from("O-2")));
        }
        assert_eq!(sent.borrow().len(), 1);
        assert!(matches!(
            rx.try_recv().unwrap(),
            EngineMessage::CommandReceived { .. }
        ));
        assert!(matches!(
            rx.try_recv().unwrap(),
            EngineMessage::Error {
                code: ErrorCode::InvalidState,
                ..
            }
        ));
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn raw_node_refuses_a_second_close_before_dispatch() {
        raw_close_reservations(false);
    }
    #[test]
    fn raw_node_refuses_a_second_close_after_restoring_the_first() {
        raw_close_reservations(true);
    }

    #[test]
    fn first_planned_close_keeps_the_reserved_id_after_skipping() {
        let sent = capture_trading_commands();
        let (mut clx, virtuals) = mixed_action_fixture();
        let mut previous = vec![];
        explicit_test_action(&clx, &virtuals, &mut previous, "old", None);
        // Keep the first close unresolved; make the other reservation terminal.
        let second = previous[0].legs[1].wire.client_order_id.clone();
        registry(&clx.commands)
            .orders
            .get_mut(&second)
            .unwrap()
            .closed = true;
        let before = sent.borrow().len();
        while clx.rx.try_recv().is_ok() {}
        let mut intents = vec![];
        explicit_test_action(&clx, &virtuals, &mut intents, "new", None);
        assert_eq!(sent.borrow().len(), before + 1);
        assert_eq!(intents[0].legs.len(), 1);
        assert_eq!(intents[0].legs[0].wire.client_order_id, "O-new");
    }

    #[tokio::test]
    async fn pending_guard_failure_through_step_preserves_denied_and_reason() {
        pending_algorithm_proof(OrderType::Stop, 10).await;
    }
    #[tokio::test]
    async fn pending_submit_failure_through_step_is_not_sent() {
        pending_algorithm_proof(OrderType::Stop, 11).await;
    }
    #[tokio::test]
    async fn pending_primary_submission_preserves_metadata() {
        pending_algorithm_proof(OrderType::Stop, 12).await;
    }

    #[test]
    fn submits_during_panic_are_refused_before_orders_exist() {
        let sent = capture_trading_commands();
        for mode in [
            tickbrew_proto::settings::PositionMode::Raw,
            tickbrew_proto::settings::PositionMode::Netting,
        ] {
            for kind in [OrderType::Market, OrderType::Limit] {
                let (cache, _) = cache_with_position(STRATEGY_ID);
                let mut clx = Clx::new(cache);
                let mut spec = intent_test_spec(&clx, "submit");
                spec.side = Side::Buy;
                spec.order_type = kind;
                spec.price = Some(Price::from("1.00"));
                let settings = tickbrew_proto::AccountSettings {
                    position_mode: mode,
                    ..Default::default()
                };
                let mut intents = vec![];
                let virtuals = intent_test_virtuals(&clx);
                handle_submit(
                    &spec,
                    settings,
                    &mut intents,
                    &virtuals,
                    &clx.cache,
                    TraderId::from("TICKBREW-001"),
                    &clx.meta,
                    &Watch::default(),
                    &clx.out,
                    &|| 1,
                    true,
                    &|| 1,
                );
                assert!(
                    matches!(clx.rx.try_recv().unwrap(), EngineMessage::Error {code:ErrorCode::InvalidState, message,..} if message == "a panic close is in progress on SIM-001")
                );
                assert!(clx.rx.try_recv().is_err());
                assert!(
                    !registry(&clx.commands)
                        .commands
                        .contains_key(&command_key("submit"))
                );
                assert!(
                    clx.cache
                        .borrow()
                        .order(&ClientOrderId::from(spec.client_order_id.as_str()))
                        .is_none()
                );
            }
        }
        assert!(sent.borrow().is_empty());
    }

    #[test]
    fn close_driver_refusals_release_every_reservation_and_allow_reuse() {
        let sent = capture_trading_commands();
        for (external, netting, keep, target) in [
            (true, true, false, "SYN.SIM1-EXT-1"),
            (false, false, true, "virtual-SYN"),
            (false, true, true, "SYN.SIM1-EXT-1"),
        ] {
            let (cache, _) = cache_with_position(if external { "EXTERNAL" } else { STRATEGY_ID });
            let mut clx = Clx::new(cache);
            let virtuals = intent_test_virtuals_with(&clx, Authority::Own);
            let settings = tickbrew_proto::AccountSettings {
                position_mode: if netting {
                    tickbrew_proto::settings::PositionMode::Netting
                } else {
                    tickbrew_proto::settings::PositionMode::Raw
                },
                authority: Authority::Own,
                ..Default::default()
            };
            for _ in 0..2 {
                let submit = intent_test_spec(&clx, "retry");
                let spec = CloseSpec {
                    expires_at: None,
                    command_id: submit.command_id,
                    client_order_id: submit.client_order_id,
                    account: submit.account,
                    position_id: target.into(),
                    commands: submit.commands,
                };
                registry(&clx.commands).close_keys.insert(
                    command_key("retry"),
                    (
                        "SIM-001".into(),
                        target.into(),
                        keep.then_some(tickbrew_proto::PositionSide::Long),
                    ),
                );
                handle_close(
                    &spec,
                    settings,
                    &mut vec![],
                    &virtuals,
                    &clx.cache,
                    TraderId::from("TICKBREW-001"),
                    &clx.meta,
                    &clx.out,
                    &|| 1,
                    &|| 1,
                );
                assert!(
                    matches!(clx.rx.try_recv().unwrap(), EngineMessage::Error {code,..} if code == if external {ErrorCode::NotOwned} else {ErrorCode::UnknownPosition})
                );
                assert!(clx.rx.try_recv().is_err());
                let r = registry(&clx.commands);
                assert!(r.commands.is_empty());
                assert!(r.close_keys.is_empty());
                assert!(r.orders.is_empty());
                assert!(clx.meta.borrow().is_empty());
            }
        }
        assert!(sent.borrow().is_empty());
    }

    #[test]
    fn released_netting_stop_snapshot_never_exposes_market_policy() {
        let mut params = test_order_params("held-stop");
        params.order_type = OrderType::Stop;
        params.price = None;
        params.trigger_price = Some(Price::from("100.00"));
        let mut order = new_order(&params).unwrap_or_else(|_| panic!("stop"));
        if let OrderAny::StopMarket(stop) = &mut order {
            stop.exec_algorithm_id = Some(NETTING_ALGORITHM_ID.into());
        }
        let meta = OrderMeta::new(
            "stop",
            "held-stop",
            &Commands::default(),
            "SIM-001",
            "SYN",
            OrderType::Stop,
            StopInMarket::Market,
        );
        order
            .apply(OrderEventAny::Emulated(
                nautilus_model::events::OrderEmulated::new(
                    params.trader_id,
                    params.strategy_id,
                    params.instrument_id,
                    params.client_order_id,
                    UUID4::new(),
                    2u64.into(),
                    2u64.into(),
                ),
            ))
            .unwrap();
        order
            .apply(OrderEventAny::Released(
                nautilus_model::events::OrderReleased::new(
                    params.trader_id,
                    params.strategy_id,
                    params.instrument_id,
                    params.client_order_id,
                    Price::from("100.00"),
                    UUID4::new(),
                    3u64.into(),
                    3u64.into(),
                ),
            ))
            .unwrap();
        assert_eq!(order.status(), OrderStatus::Released);
        let value = serde_json::to_value(order_snapshot(&order, &meta).unwrap()).unwrap();
        assert!(value["stop_in_market"].is_null());
    }

    #[tokio::test]
    async fn pending_spawned_submit_failure_through_start_removes_metadata() {
        pending_algorithm_proof(OrderType::Stop, 13).await;
    }
    #[tokio::test]
    async fn pending_release_waits_for_recovery_without_losing_its_queue_entry() {
        pending_algorithm_proof(OrderType::Stop, 27).await;
    }

    #[tokio::test]
    async fn pending_release_waits_for_recovery_and_two_orders_keep_their_order() {
        pending_algorithm_proof(OrderType::Stop, 28).await;
    }

    #[tokio::test]
    async fn pending_trigger_during_active_panic_is_denied_before_plan() {
        pending_algorithm_proof(OrderType::Stop, 14).await;
    }
    #[tokio::test]
    async fn queued_release_is_planned_before_a_command_in_the_same_turn() {
        pending_algorithm_proof(OrderType::Stop, 15).await;
    }
    #[tokio::test]
    async fn restart_released_primary_is_denied_and_reported() {
        pending_algorithm_proof(OrderType::Stop, 16).await;
    }

    #[tokio::test]
    async fn restart_stop_triggered_by_first_quote_is_planned_once() {
        pending_algorithm_proof(OrderType::Stop, 17).await;
    }
    #[tokio::test]
    async fn restart_held_stop_can_be_modified_and_canceled() {
        pending_algorithm_proof(OrderType::Stop, 18).await;
    }
    #[tokio::test]
    async fn clx_own_cancels_restored_held_netting_stop() {
        pending_algorithm_proof(OrderType::Stop, 26).await;
    }

    #[tokio::test]
    async fn restart_clx_cancels_restored_held_stop() {
        pending_algorithm_proof(OrderType::Stop, 19).await;
    }
    #[tokio::test]
    async fn restart_closing_primary_persists_target_and_is_adopted() {
        pending_algorithm_proof(OrderType::Stop, 21).await;
    }

    #[tokio::test]
    async fn same_side_entry_primary_has_no_close_metadata_live() {
        pending_algorithm_proof(OrderType::Stop, 24).await;
    }

    #[tokio::test]
    async fn restart_same_side_entry_primary_is_canceled_before_panic_close() {
        pending_algorithm_proof(OrderType::Stop, 25).await;
    }

    #[tokio::test]
    async fn restart_entry_primary_survives_the_database_view() {
        pending_algorithm_proof(OrderType::Stop, 22).await;
    }

    #[tokio::test]
    async fn restart_entry_limit_primary_keeps_its_modified_price() {
        pending_algorithm_proof(OrderType::Limit, 22).await;
    }

    #[tokio::test]
    async fn restart_unsent_primary_is_denied_and_never_held_again() {
        pending_algorithm_proof(OrderType::Stop, 23).await;
    }

    #[tokio::test]
    #[ignore = "requires an empty Valkey server; set TICKBREW_TEST_VALKEY=host:port and run with --ignored"]
    async fn valkey_closing_primary_survives_the_database() {
        pending_algorithm_proof(OrderType::Stop, 31).await;
    }

    #[tokio::test]
    #[ignore = "requires an empty Valkey server; set TICKBREW_TEST_VALKEY=host:port and run with --ignored"]
    async fn valkey_entry_primary_survives_the_database() {
        pending_algorithm_proof(OrderType::Stop, 32).await;
    }

    #[tokio::test]
    #[ignore = "requires an empty Valkey server; set TICKBREW_TEST_VALKEY=host:port and run with --ignored"]
    async fn valkey_unsent_primary_is_denied() {
        pending_algorithm_proof(OrderType::Stop, 33).await;
    }

    #[tokio::test]
    async fn restart_unknown_leg_denies_a_trigger_without_sending() {
        pending_algorithm_proof(OrderType::Stop, 20).await;
    }

    #[test]
    fn startup_position_messages_retains_cache_open_positions_once_without_duplicating_events() {
        let make = |account: &str,
                    id: &str,
                    event: PositionEventKind,
                    owner: Owner,
                    ts_opened: u64,
                    ts_event: u64,
                    qty: &str| {
            EngineMessage::PositionEvent {
                owner,
                event,
                account: account.into(),
                symbol: "SYN".into(),
                position_id: id.into(),
                virtual_id: None,
                side: WireSide::Long,
                quantity: qty.into(),
                avg_px_open: "100.25".into(),
                venue_avg_px_open: None,
                avg_px_close: None,
                realized_pnl: "0.00".into(),
                currency: "USD".into(),
                ts_opened,
                ts_closed: None,
                ts_event,
                ts_init: ts_event,
            }
        };
        // Restored `P-older` is older than reconciled `P-reconciled` (which has two events
        // interleaved with `P-later` in `startup_events`). Account SIM-001 is netting so its
        // positions get virtual_id annotations.
        let restored_older = make(
            "SIM-001",
            "P-older",
            PositionEventKind::Opened,
            Owner::Tickbrew,
            5,
            5,
            "1",
        );
        let reconciled_open = make(
            "SIM-001",
            "P-reconciled",
            PositionEventKind::Opened,
            Owner::Tickbrew,
            10,
            10,
            "1",
        );
        let reconciled_changed = make(
            "SIM-001",
            "P-reconciled",
            PositionEventKind::Changed,
            Owner::Tickbrew,
            10,
            14,
            "2",
        );
        let reconciled_later = make(
            "SIM-001",
            "P-later",
            PositionEventKind::Opened,
            Owner::Tickbrew,
            12,
            12,
            "1",
        );
        let restored_raw = make(
            "SIM-002",
            "P-raw",
            PositionEventKind::Opened,
            Owner::Unknown,
            15,
            15,
            "3",
        );
        let restored_netting = make(
            "SIM-001",
            "P-restored",
            PositionEventKind::Opened,
            Owner::Tickbrew,
            20,
            20,
            "2",
        );

        let mut virtuals = crate::virtual_position::Tracker::default();
        let netting = tickbrew_proto::AccountSettings {
            position_mode: tickbrew_proto::settings::PositionMode::Netting,
            ..Default::default()
        };
        let _ = virtuals.apply(
            "SIM-001",
            netting,
            vec![
                (restored_older.clone(), true),
                (reconciled_changed.clone(), true),
                (reconciled_later.clone(), true),
                (restored_netting.clone(), true),
            ],
            100,
            &mut |_, _| None,
        );
        let _ = virtuals.apply(
            "SIM-002",
            tickbrew_proto::AccountSettings::default(),
            vec![(restored_raw.clone(), false)],
            100,
            &mut |_, _| None,
        );

        let messages = startup_position_messages(
            vec![
                reconciled_open.clone(),
                reconciled_later.clone(),
                reconciled_changed.clone(),
            ],
            vec![
                restored_netting.clone(),
                reconciled_open.clone(),
                restored_raw.clone(),
                restored_older.clone(),
            ],
            &virtuals,
        );

        // Ordered by (ts_opened, account, position_id), with events of one cycle kept together
        // in their own order, no duplicates from cache_open, and virtual_id annotations applied.
        assert_eq!(messages.len(), 6, "{messages:?}");
        assert!(matches!(
            &messages[0],
            EngineMessage::PositionEvent {
                account,
                position_id,
                event: PositionEventKind::Opened,
                owner: Owner::Tickbrew,
                virtual_id,
                ts_opened: 5,
                ..
            } if account == "SIM-001" && position_id == "P-older" && virtual_id.as_deref() == Some("virtual-SYN")
        ));
        assert!(matches!(
            &messages[1],
            EngineMessage::PositionEvent {
                account,
                position_id,
                event: PositionEventKind::Opened,
                owner: Owner::Tickbrew,
                virtual_id,
                ts_opened: 10,
                ts_event: 10,
                ..
            } if account == "SIM-001" && position_id == "P-reconciled" && virtual_id.as_deref() == Some("virtual-SYN")
        ));
        assert!(matches!(
            &messages[2],
            EngineMessage::PositionEvent {
                account,
                position_id,
                event: PositionEventKind::Changed,
                owner: Owner::Tickbrew,
                virtual_id,
                ts_opened: 10,
                ts_event: 14,
                ..
            } if account == "SIM-001" && position_id == "P-reconciled" && virtual_id.as_deref() == Some("virtual-SYN")
        ));
        assert!(matches!(
            &messages[3],
            EngineMessage::PositionEvent {
                account,
                position_id,
                event: PositionEventKind::Opened,
                owner: Owner::Tickbrew,
                virtual_id,
                ts_opened: 12,
                ..
            } if account == "SIM-001" && position_id == "P-later" && virtual_id.as_deref() == Some("virtual-SYN")
        ));
        assert!(matches!(
            &messages[4],
            EngineMessage::PositionEvent {
                account,
                position_id,
                event: PositionEventKind::Opened,
                owner: Owner::Unknown,
                virtual_id: None,
                ts_opened: 15,
                ..
            } if account == "SIM-002" && position_id == "P-raw"
        ));
        assert!(matches!(
            &messages[5],
            EngineMessage::PositionEvent {
                account,
                position_id,
                event: PositionEventKind::Opened,
                owner: Owner::Tickbrew,
                virtual_id,
                ts_opened: 20,
                ..
            } if account == "SIM-001" && position_id == "P-restored" && virtual_id.as_deref() == Some("virtual-SYN")
        ));
    }

    #[test]
    fn order_snapshot_carries_reason_only_for_denied_or_rejected_orders() {
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let clx = Clx::new(cache);
        let mk_order = |client_id: &str, cmd_id: &str| {
            let order = new_order(&OrderParams {
                account: "SIM-001",
                command_id: cmd_id,
                closes_position: None,
                stop_in_market: StopInMarket::Reject,
                trader_id: TraderId::from("TICKBREW-001"),
                strategy_id: StrategyId::from(STRATEGY_ID),
                instrument_id: instrument_id("SYN", "SIM1"),
                client_order_id: ClientOrderId::from(client_id),
                side: OrderSide::Buy,
                quantity: Quantity::from(1),
                order_type: OrderType::Market,
                price: None,
                trigger_price: None,
                emulation_trigger: None,
                reduce_only: false,
                init_id: UUID4::new(),
                ts_init: UnixNanos::from(10u64),
            })
            .ok()
            .unwrap();
            clx.cache
                .borrow_mut()
                .add_order(order.clone(), None, Some(ClientId::new("SIM1")), false)
                .unwrap();
            let m = OrderMeta::new(
                cmd_id,
                client_id,
                &clx.commands,
                "SIM-001",
                "SYN",
                OrderType::Market,
                StopInMarket::Reject,
            );
            (order.client_order_id(), m)
        };

        let (denied_id, denied_meta) = mk_order("O-denied", "cmd-denied");
        clx.cache
            .borrow_mut()
            .update_order(&OrderEventAny::Denied(
                nautilus_model::events::OrderDenied::new(
                    TraderId::from("TICKBREW-001"),
                    StrategyId::from(STRATEGY_ID),
                    instrument_id("SYN", "SIM1"),
                    denied_id,
                    "Insufficient balance".into(),
                    UUID4::new(),
                    UnixNanos::from(20u64),
                    UnixNanos::from(20u64),
                ),
            ))
            .unwrap();
        let denied_snap =
            order_snapshot(&clx.cache.borrow().order(&denied_id).unwrap(), &denied_meta).unwrap();
        assert!(
            matches!(
                denied_snap,
                EngineMessage::OrderSnapshot {
                    status: WireStatus::Denied,
                    reason: Some(ref r),
                    ..
                } if r == "Insufficient balance"
            ),
            "{denied_snap:?}"
        );

        let (rejected_id, rejected_meta) = mk_order("O-rejected", "cmd-rejected");
        submitted(&clx.cache, rejected_id.as_str());
        clx.cache
            .borrow_mut()
            .update_order(&OrderEventAny::Rejected(
                nautilus_model::events::OrderRejected::new(
                    TraderId::from("TICKBREW-001"),
                    StrategyId::from(STRATEGY_ID),
                    instrument_id("SYN", "SIM1"),
                    rejected_id,
                    AccountId::from("SIM1-001"),
                    "venue refused".into(),
                    UUID4::new(),
                    UnixNanos::from(21u64),
                    UnixNanos::from(21u64),
                    false,
                    false,
                ),
            ))
            .unwrap();
        let rejected_snap = order_snapshot(
            &clx.cache.borrow().order(&rejected_id).unwrap(),
            &rejected_meta,
        )
        .unwrap();
        assert!(
            matches!(
                rejected_snap,
                EngineMessage::OrderSnapshot {
                    status: WireStatus::Rejected,
                    reason: Some(ref r),
                    ..
                } if r == "venue refused"
            ),
            "{rejected_snap:?}"
        );

        let (canceled_id, canceled_meta) = mk_order("O-canceled", "cmd-canceled");
        submitted(&clx.cache, canceled_id.as_str());
        clx.cache
            .borrow_mut()
            .update_order(&OrderEventAny::Canceled(
                nautilus_model::events::OrderCanceled::new(
                    TraderId::from("TICKBREW-001"),
                    StrategyId::from(STRATEGY_ID),
                    instrument_id("SYN", "SIM1"),
                    canceled_id,
                    UUID4::new(),
                    UnixNanos::from(22u64),
                    UnixNanos::from(22u64),
                    false,
                    None,
                    Some(AccountId::from("SIM1-001")),
                    None,
                ),
            ))
            .unwrap();
        let canceled_snap = order_snapshot(
            &clx.cache.borrow().order(&canceled_id).unwrap(),
            &canceled_meta,
        )
        .unwrap();
        assert!(
            matches!(
                canceled_snap,
                EngineMessage::OrderSnapshot {
                    status: WireStatus::Canceled,
                    reason: None,
                    ..
                }
            ),
            "{canceled_snap:?}"
        );
    }

    #[tokio::test]
    async fn query_command_netting_plan_running_and_reversal_with_unsent_second_leg() {
        let _sent = capture_trading_commands();
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let (out_tx, mut out_rx) = mpsc::unbounded_channel();
        let clx = Clx::new(cache);
        let out = Output::Node(out_tx);
        let (node_tx, _node_rx) = mpsc::unbounded_channel();
        let (exit_tx, _exit_rx) = mpsc::unbounded_channel();
        let shared = crate::server::Shared::new(
            EngineConfig::dev(),
            node_tx,
            Arc::clone(&clx.commands),
            None,
            None,
            exit_tx,
        )
        .unwrap();
        let virtuals = intent_test_virtuals(&clx);
        let settings = tickbrew_proto::AccountSettings {
            reversal: tickbrew_proto::settings::Reversal::On,
            ..Default::default()
        };
        const REV: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b51";
        let mut intents = vec![];
        start_intent(
            &intent_test_spec(&clx, REV),
            settings,
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &out,
            &|| 10,
            &|| 10,
        );
        // Forward all startup reports (CommandReceived + NettingPlan) with NO client connected.
        while let Ok(ev) = out_rx.try_recv() {
            shared.forward_report(ev);
        }
        // Leg 1 is Sent and submitted; leg 2 is Waiting -> plan is running (in_progress).
        let leg1_id = intents[0].legs[0].order.client_order_id();
        let leg2_id = intents[0].legs[1].wire.client_order_id.clone();
        submitted(&clx.cache, leg1_id.as_str());

        // Query the running plan through build_query_answer and Shared::test_query_lines.
        let running = build_query_answer(
            REV.into(),
            "SIM-001".into(),
            &clx.commands,
            &clx.cache.borrow(),
            &clx.meta,
            &intents,
        );
        assert!(running.in_progress);
        assert_eq!(running.snapshots.len(), 1);
        let running_lines = shared.test_query_lines(running);
        assert!(
            matches!(
                running_lines.as_slice(),
                [
                    EngineMessage::NettingPlan { command_id, legs, .. },
                    EngineMessage::OrderSnapshot {
                        command_id: snap_id,
                        client_order_id,
                        status: WireStatus::Submitted,
                        reason: None,
                        ..
                    },
                    EngineMessage::CommandStatus {
                        command_id: status_id,
                        account,
                        state: tickbrew_proto::CommandState::InProgress,
                        code: None,
                        message: None,
                    }
                ] if command_id == REV
                    && legs.len() == 2
                    && snap_id == REV
                    && client_order_id == leg1_id.as_str()
                    && status_id == REV
                    && account == "SIM-001"
            ),
            "running plan query: {running_lines:?}"
        );

        // Now leg 1 is rejected by the venue -> step_intent stops leg 2 as NotSent and drops the finished intent.
        clx.cache
            .borrow_mut()
            .update_order(&OrderEventAny::Rejected(
                nautilus_model::events::OrderRejected::new(
                    TraderId::from("TICKBREW-001"),
                    StrategyId::from(STRATEGY_ID),
                    instrument_id("SYN", "SIM1"),
                    leg1_id,
                    AccountId::from("SIM1-001"),
                    "venue refused close".into(),
                    UUID4::new(),
                    UnixNanos::from(21u64),
                    UnixNanos::from(21u64),
                    false,
                    false,
                ),
            ))
            .unwrap();
        refresh_intents(
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &out,
            Duration::from_secs(1),
            &|| 12,
            &|| 12,
            &clx.commands,
            &Cell::new(false),
            &mut FreezeWatch::new(|| 0),
        );
        assert!(intents.is_empty(), "finished intent was dropped");
        while let Ok(ev) = out_rx.try_recv() {
            shared.forward_report(ev);
        }

        let finished = build_query_answer(
            REV.into(),
            "SIM-001".into(),
            &clx.commands,
            &clx.cache.borrow(),
            &clx.meta,
            &intents,
        );
        assert!(!finished.in_progress);
        let finished_lines = shared.test_query_lines(finished);
        assert!(
            matches!(
                finished_lines.as_slice(),
                [
                    EngineMessage::NettingPlan { command_id, .. },
                    EngineMessage::OrderSnapshot {
                        command_id: snap_id,
                        client_order_id,
                        status: WireStatus::Rejected,
                        reason: Some(reason),
                        ..
                    },
                    EngineMessage::NettingStatus {
                        command_id: ns_id,
                        legs,
                        stopped: Some(stopped),
                        ..
                    },
                    EngineMessage::CommandStatus {
                        command_id: status_id,
                        account,
                        state: tickbrew_proto::CommandState::Done,
                        code: None,
                        message: None,
                    }
                ] if command_id == REV
                    && snap_id == REV
                    && client_order_id == leg1_id.as_str()
                    && reason == "venue refused close"
                    && ns_id == REV
                    && legs.len() == 1
                    && legs[0].client_order_id == leg2_id
                    && legs[0].status == tickbrew_proto::NettingLegStatus::NotSent
                    && stopped.contains("rejected")
                    && status_id == REV
                    && account == "SIM-001"
            ),
            "reversal with unsent second leg query: {finished_lines:?}"
        );
    }

    #[test]
    fn query_command_conversion_waiting_reports_in_progress_for_stop_and_dot_m() {
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let clx = Clx::new(cache);
        const STOP_ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b52";
        let market_id = format!("{STOP_ID}{MARKET_ORDER_SUFFIX}");
        let stop_cid = ClientOrderId::from("O-stop-wait");
        let order = new_order(&OrderParams {
            account: "SIM-001",
            command_id: STOP_ID,
            closes_position: None,
            stop_in_market: StopInMarket::Market,
            trader_id: TraderId::from("TICKBREW-001"),
            strategy_id: StrategyId::from(STRATEGY_ID),
            instrument_id: instrument_id("SYN", "SIM1"),
            client_order_id: stop_cid,
            side: OrderSide::Buy,
            quantity: Quantity::from(1),
            order_type: OrderType::Stop,
            price: None,
            trigger_price: Some(Price::from("101.00")),
            emulation_trigger: None,
            reduce_only: false,
            init_id: UUID4::new(),
            ts_init: UnixNanos::from(10u64),
        })
        .ok()
        .unwrap();
        clx.cache
            .borrow_mut()
            .add_order(order, None, Some(ClientId::new("SIM1")), false)
            .unwrap();
        submitted(&clx.cache, stop_cid.as_str());
        // Close the stop (e.g. Canceled) so ONLY the conversion state keeps it in_progress!
        clx.cache
            .borrow_mut()
            .update_order(&OrderEventAny::Canceled(
                nautilus_model::events::OrderCanceled::new(
                    TraderId::from("TICKBREW-001"),
                    StrategyId::from(STRATEGY_ID),
                    instrument_id("SYN", "SIM1"),
                    stop_cid,
                    UUID4::new(),
                    UnixNanos::from(15u64),
                    UnixNanos::from(15u64),
                    false,
                    None,
                    Some(AccountId::from("SIM1-001")),
                    None,
                ),
            ))
            .unwrap();
        {
            let mut r = registry(&clx.commands);
            r.commands.insert(
                command_key(STOP_ID),
                CommandEntry {
                    kind: CommandKind::Submit,
                    client_order_id: stop_cid.to_string(),
                },
            );
            r.orders.insert(
                stop_cid.to_string(),
                OrderRecord {
                    account: "SIM-001".into(),
                    symbol: "SYN".into(),
                    order_type: OrderType::Stop,
                    closed: true,
                    cancel: None,
                    modify: None,
                    converting: true,
                    closes_position: None,
                    close_origin: CloseOrigin::Client,
                    command_id: STOP_ID.into(),
                },
            );
        }
        let m = OrderMeta::new(
            STOP_ID,
            stop_cid.as_str(),
            &clx.commands,
            "SIM-001",
            "SYN",
            OrderType::Stop,
            StopInMarket::Market,
        );
        clx.meta.borrow_mut().insert(stop_cid, m);

        for state in [
            Conversion::Queued {
                cause: STOP_ID.into(),
                submit: false,
            },
            Conversion::Waiting {
                cause: STOP_ID.into(),
            },
            Conversion::MarketQueued {
                cause: STOP_ID.into(),
            },
        ] {
            *clx.meta.borrow()[&stop_cid].conversion.borrow_mut() = state.clone();
            let stop_ans = build_query_answer(
                STOP_ID.into(),
                "SIM-001".into(),
                &clx.commands,
                &clx.cache.borrow(),
                &clx.meta,
                &[],
            );
            assert!(
                stop_ans.in_progress,
                "stop must be in_progress for {state:?}"
            );

            // Querying `<command_id>.m` by itself before that order exists is also in_progress.
            let mkt_ans = build_query_answer(
                market_id.clone(),
                "SIM-001".into(),
                &clx.commands,
                &clx.cache.borrow(),
                &clx.meta,
                &[],
            );
            assert!(
                mkt_ans.in_progress && mkt_ans.snapshots.is_empty(),
                ".m must be in_progress before market order exists for {state:?}: {mkt_ans:?}"
            );

            // Wrong account for `.m` never leaks conversion progress.
            let wrong_ans = build_query_answer(
                market_id.clone(),
                "SIM-002".into(),
                &clx.commands,
                &clx.cache.borrow(),
                &clx.meta,
                &[],
            );
            assert!(wrong_ans.other_account && !wrong_ans.in_progress);
        }

        // Once conversion is Done (and no `.m` exists because aborted), stop is done and `.m` is not_received.
        *clx.meta.borrow()[&stop_cid].conversion.borrow_mut() = Conversion::Done;
        let stop_done = build_query_answer(
            STOP_ID.into(),
            "SIM-001".into(),
            &clx.commands,
            &clx.cache.borrow(),
            &clx.meta,
            &[],
        );
        assert!(!stop_done.in_progress);
        let mkt_absent = build_query_answer(
            market_id,
            "SIM-001".into(),
            &clx.commands,
            &clx.cache.borrow(),
            &clx.meta,
            &[],
        );
        assert!(!mkt_absent.in_progress && mkt_absent.snapshots.is_empty());
    }

    #[test]
    fn query_command_reads_closed_restored_orders_from_cache_without_meta_or_registry() {
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let clx = Clx::new(cache);
        const RESTORED_DENIED: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b53";
        let cid = ClientOrderId::from("O-restored-denied");
        let order = new_order(&OrderParams {
            account: "SIM-001",
            command_id: RESTORED_DENIED,
            closes_position: None,
            stop_in_market: StopInMarket::Reject,
            trader_id: TraderId::from("TICKBREW-001"),
            strategy_id: StrategyId::from(STRATEGY_ID),
            instrument_id: instrument_id("SYN", "SIM1"),
            client_order_id: cid,
            side: OrderSide::Buy,
            quantity: Quantity::from(1),
            order_type: OrderType::Market,
            price: None,
            trigger_price: None,
            emulation_trigger: None,
            reduce_only: false,
            init_id: UUID4::new(),
            ts_init: UnixNanos::from(10u64),
        })
        .ok()
        .unwrap();
        clx.cache
            .borrow_mut()
            .add_order(order, None, Some(ClientId::new("SIM1")), false)
            .unwrap();
        clx.cache
            .borrow_mut()
            .update_order(&OrderEventAny::Denied(
                nautilus_model::events::OrderDenied::new(
                    TraderId::from("TICKBREW-001"),
                    StrategyId::from(STRATEGY_ID),
                    instrument_id("SYN", "SIM1"),
                    cid,
                    "risk limit".into(),
                    UUID4::new(),
                    UnixNanos::from(20u64),
                    UnixNanos::from(20u64),
                ),
            ))
            .unwrap();
        // Neither `meta` nor `registry` knows this closed order (simulating a cache_database restart).
        assert!(clx.meta.borrow().is_empty());
        assert!(registry(&clx.commands).commands.is_empty());

        let ans = build_query_answer(
            RESTORED_DENIED.into(),
            "SIM-001".into(),
            &clx.commands,
            &clx.cache.borrow(),
            &clx.meta,
            &[],
        );
        assert!(!ans.in_progress);
        assert!(
            matches!(
                ans.snapshots.as_slice(),
                [EngineMessage::OrderSnapshot {
                    command_id,
                    account,
                    status: WireStatus::Denied,
                    reason: Some(reason),
                    ..
                }] if command_id == RESTORED_DENIED && account == "SIM-001" && reason == "risk limit"
            ),
            "{ans:?}"
        );
        // Wrong account sees nothing.
        let wrong = build_query_answer(
            RESTORED_DENIED.into(),
            "SIM-002".into(),
            &clx.commands,
            &clx.cache.borrow(),
            &clx.meta,
            &[],
        );
        assert!(wrong.snapshots.is_empty() && !wrong.in_progress);
    }

    #[test]
    fn query_command_reports_stopped_netting_status_after_restart_with_missing_legs() {
        let _sent = capture_trading_commands();
        let (cache, _) = cache_with_position(STRATEGY_ID);
        let (out_tx, _out_rx) = mpsc::unbounded_channel();
        let clx = Clx::new(cache);
        let out = Output::Node(out_tx);
        let virtuals = intent_test_virtuals(&clx);
        let settings = tickbrew_proto::AccountSettings {
            reversal: tickbrew_proto::settings::Reversal::On,
            ..Default::default()
        };
        const REV: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b81";
        let mut intents = vec![];
        start_intent(
            &intent_test_spec(&clx, REV),
            settings,
            &mut intents,
            &virtuals,
            &clx.cache,
            TraderId::from("TICKBREW-001"),
            &clx.meta,
            &out,
            &|| 10,
            &|| 10,
        );
        let leg1_id = intents[0].legs[0].order.client_order_id();
        // Part 1: start_intent saves tickbrew.legs=2 on the sent leg order.
        let leg1_tags = clx
            .cache
            .borrow()
            .order(&leg1_id)
            .unwrap()
            .tags()
            .unwrap()
            .iter()
            .map(|t| t.as_str().to_owned())
            .collect::<Vec<_>>();
        assert!(
            leg1_tags.iter().any(|t| t == "tickbrew.legs=2"),
            "expected tickbrew.legs=2 in leg1 tags: {leg1_tags:?}"
        );

        // Part 2: simulate restart with cache_database: fresh Shared (no remembered plan), fresh Commands/Meta.
        accepted(&clx.cache, leg1_id.as_str());
        let (node_tx, _node_rx) = mpsc::unbounded_channel();
        let (exit_tx, _exit_rx) = mpsc::unbounded_channel();
        let restarted_commands = Commands::default();
        let restarted_meta = Meta::default();
        let restarted_watch = Watch::default();
        let _rebuilt = rebuild_orders(
            &clx.cache.borrow(),
            &account_defs(&EngineConfig::dev()),
            &restarted_commands,
            &restarted_meta,
            &restarted_watch,
        )
        .unwrap();
        let restarted_shared = crate::server::Shared::new(
            EngineConfig::dev(),
            node_tx,
            Arc::clone(&restarted_commands),
            None,
            None,
            exit_tx,
        )
        .unwrap();

        // While the known leg is still open -> in_progress WITH netting_status stopped and NO invented plan.
        let open_ans = build_query_answer(
            REV.into(),
            "SIM-001".into(),
            &restarted_commands,
            &clx.cache.borrow(),
            &restarted_meta,
            &[],
        );
        let open_lines = restarted_shared.test_query_lines(open_ans);
        assert!(
            matches!(
                open_lines.as_slice(),
                [
                    EngineMessage::OrderSnapshot {
                        command_id,
                        client_order_id,
                        status: WireStatus::Accepted,
                        ..
                    },
                    EngineMessage::NettingStatus {
                        command_id: ns_id,
                        account: ns_acc,
                        legs,
                        stopped: Some(stopped),
                        ..
                    },
                    EngineMessage::CommandStatus {
                        command_id: status_id,
                        account,
                        state: tickbrew_proto::CommandState::InProgress,
                        code: None,
                        message: None,
                    }
                ] if command_id == REV
                    && client_order_id == leg1_id.as_str()
                    && ns_id == REV
                    && ns_acc == "SIM-001"
                    && legs.is_empty()
                    && stopped == "engine restarted before every leg was sent"
                    && status_id == REV
                    && account == "SIM-001"
            ),
            "open restarted leg with missing sibling: {open_lines:?}"
        );

        // Once the known leg closes (filled) -> done WITH netting_status stopped, never done without it.
        let leg1_order = clx.cache.borrow().order(&leg1_id).unwrap().clone();
        let fill = nautilus_model::events::OrderFilled::new(
            leg1_order.trader_id(),
            leg1_order.strategy_id(),
            leg1_order.instrument_id(),
            leg1_id,
            nautilus_model::identifiers::VenueOrderId::from("V-fill"),
            AccountId::from("SIM1-001"),
            nautilus_model::identifiers::TradeId::from("T-fill-leg1"),
            leg1_order.order_side(),
            nautilus_model::enums::OrderType::Market,
            leg1_order.quantity(),
            Price::from("100.00"),
            currency("USD").unwrap(),
            nautilus_model::enums::LiquiditySide::Taker,
            UUID4::new(),
            UnixNanos::from(30u64),
            UnixNanos::from(30u64),
            false,
            None,
            None,
            None,
        );
        clx.cache
            .borrow_mut()
            .update_order(&OrderEventAny::Filled(fill))
            .unwrap();
        // Also simulate a restart that starts after leg 1 was already closed (empty meta & registry).
        let done_ans = build_query_answer(
            REV.into(),
            "SIM-001".into(),
            &Commands::default(),
            &clx.cache.borrow(),
            &Meta::default(),
            &[],
        );
        let done_lines = restarted_shared.test_query_lines(done_ans);
        assert!(
            matches!(
                done_lines.as_slice(),
                [
                    EngineMessage::OrderSnapshot {
                        command_id,
                        client_order_id,
                        status: WireStatus::Filled,
                        ..
                    },
                    EngineMessage::NettingStatus {
                        command_id: ns_id,
                        account: ns_acc,
                        legs,
                        stopped: Some(stopped),
                        ..
                    },
                    EngineMessage::CommandStatus {
                        command_id: status_id,
                        account,
                        state: tickbrew_proto::CommandState::Done,
                        code: None,
                        message: None,
                    }
                ] if command_id == REV
                    && client_order_id == leg1_id.as_str()
                    && ns_id == REV
                    && ns_acc == "SIM-001"
                    && legs.is_empty()
                    && stopped == "engine restarted before every leg was sent"
                    && status_id == REV
                    && account == "SIM-001"
            ),
            "closed restarted leg with missing sibling: {done_lines:?}"
        );

        // When both legs exist in cache (2 == tickbrew.legs=2), no stopped netting_status is emitted.
        let mut leg2_params = test_order_params("O-leg2-present");
        leg2_params.command_id = REV;
        leg2_params.order_type = OrderType::Market;
        leg2_params.price = None;
        let mut leg2 = new_order(&leg2_params).unwrap_or_else(|_| panic!("build leg2"));
        let mut init2 = leg2.init_event().clone();
        let tags2 = init2.tags.get_or_insert_with(Vec::new);
        tags2.push(ustr::Ustr::from("tickbrew.intent=submit"));
        tags2.push(ustr::Ustr::from("tickbrew.legs=2"));
        leg2 = OrderAny::Market(MarketOrder::try_from(init2).unwrap());
        clx.cache
            .borrow_mut()
            .add_order(leg2, None, None, false)
            .unwrap();
        accepted(&clx.cache, "O-leg2-present");
        let leg2_id = ClientOrderId::from("O-leg2-present");
        let leg2_order = clx.cache.borrow().order(&leg2_id).unwrap().clone();
        let fill2 = nautilus_model::events::OrderFilled::new(
            leg2_order.trader_id(),
            leg2_order.strategy_id(),
            leg2_order.instrument_id(),
            leg2_id,
            nautilus_model::identifiers::VenueOrderId::from("V-fill-2"),
            AccountId::from("SIM1-001"),
            nautilus_model::identifiers::TradeId::from("T-fill-leg2"),
            leg2_order.order_side(),
            nautilus_model::enums::OrderType::Market,
            leg2_order.quantity(),
            Price::from("100.00"),
            currency("USD").unwrap(),
            nautilus_model::enums::LiquiditySide::Taker,
            UUID4::new(),
            UnixNanos::from(40u64),
            UnixNanos::from(40u64),
            false,
            None,
            None,
            None,
        );
        clx.cache
            .borrow_mut()
            .update_order(&OrderEventAny::Filled(fill2))
            .unwrap();
        let complete_ans = build_query_answer(
            REV.into(),
            "SIM-001".into(),
            &Commands::default(),
            &clx.cache.borrow(),
            &Meta::default(),
            &[],
        );
        assert!(!complete_ans.missing_plan_legs);
        let complete_lines = restarted_shared.test_query_lines(complete_ans);
        assert!(
            !complete_lines
                .iter()
                .any(|m| matches!(m, EngineMessage::NettingStatus { .. })),
            "complete restarted plan must not emit stopped netting_status: {complete_lines:?}"
        );
        assert_eq!(complete_lines.len(), 3, "{complete_lines:?}");

        // Older orders without tickbrew.legs, or with malformed/unknown tag values, keep existing
        // parse_order_tags, rebuild_orders, and query_command behavior.
        for (idx, extra_tag) in [
            None,
            Some("tickbrew.legs=notanumber"),
            Some("tickbrew.legs=0"),
            Some("tickbrew.unknown=future"),
        ]
        .into_iter()
        .enumerate()
        {
            let cmd_id = format!("0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5c0{idx}");
            let oid = format!("O-legacy-{idx}");
            let legacy_cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
            let mut p = test_order_params(&oid);
            p.command_id = &cmd_id;
            p.order_type = OrderType::Market;
            p.price = None;
            let mut order = new_order(&p).unwrap_or_else(|_| panic!("build legacy"));
            let mut init = order.init_event().clone();
            let tags = init.tags.get_or_insert_with(Vec::new);
            tags.push(ustr::Ustr::from("tickbrew.intent=submit"));
            if let Some(extra) = extra_tag {
                tags.push(ustr::Ustr::from(extra));
            }
            order = OrderAny::Market(MarketOrder::try_from(init).unwrap());
            let parsed = parse_order_tags(&order).expect("tags still parse");
            assert_eq!(parsed.legs, None);
            legacy_cache
                .borrow_mut()
                .add_order(order, None, None, false)
                .unwrap();
            accepted(&legacy_cache, &oid);
            let legacy_cmds = Commands::default();
            let legacy_meta = Meta::default();
            let rebuilt = rebuild_orders(
                &legacy_cache.borrow(),
                &account_defs(&EngineConfig::dev()),
                &legacy_cmds,
                &legacy_meta,
                &Watch::default(),
            )
            .unwrap();
            assert_eq!(rebuilt.len(), 1);
            let ans = build_query_answer(
                cmd_id.clone(),
                "SIM-001".into(),
                &legacy_cmds,
                &legacy_cache.borrow(),
                &legacy_meta,
                &[],
            );
            assert!(!ans.missing_plan_legs);
            let lines = restarted_shared.test_query_lines(ans);
            assert!(
                !lines
                    .iter()
                    .any(|m| matches!(m, EngineMessage::NettingStatus { .. })),
                "legacy/malformed tag {extra_tag:?} must not emit netting_status: {lines:?}"
            );
        }
    }

    #[test]
    fn query_command_counts_restored_open_initialized_order_without_meta_as_in_progress() {
        let cache = Rc::new(RefCell::new(nautilus_common::cache::Cache::default()));
        const INIT_CMD: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b82";
        let mut params = test_order_params("O-restored-init");
        params.command_id = INIT_CMD;
        let order = new_order(&params).unwrap_or_else(|_| panic!("build order"));
        assert_eq!(order.status(), OrderStatus::Initialized);
        cache
            .borrow_mut()
            .add_order(order, None, None, false)
            .unwrap();

        // rebuild_orders skips open Initialized orders, leaving meta and commands empty.
        let commands = Commands::default();
        let meta = Meta::default();
        let snapshots = rebuild_orders(
            &cache.borrow(),
            &account_defs(&EngineConfig::dev()),
            &commands,
            &meta,
            &Watch::default(),
        )
        .unwrap();
        assert!(snapshots.is_empty());
        assert!(meta.borrow().is_empty());
        assert!(registry(&commands).commands.is_empty());

        let (node_tx, _node_rx) = mpsc::unbounded_channel();
        let (exit_tx, _exit_rx) = mpsc::unbounded_channel();
        let shared = crate::server::Shared::new(
            EngineConfig::dev(),
            node_tx,
            Arc::clone(&commands),
            None,
            None,
            exit_tx,
        )
        .unwrap();

        let ans = build_query_answer(
            INIT_CMD.into(),
            "SIM-001".into(),
            &commands,
            &cache.borrow(),
            &meta,
            &[],
        );
        assert!(
            ans.in_progress,
            "open Initialized restored order must be in_progress: {ans:?}"
        );
        assert!(ans.snapshots.is_empty());
        assert_eq!(
            shared.test_query_lines(ans),
            vec![EngineMessage::CommandStatus {
                command_id: INIT_CMD.into(),
                account: "SIM-001".into(),
                state: tickbrew_proto::CommandState::InProgress,
                code: None,
                message: None,
            }]
        );

        let wrong = build_query_answer(
            INIT_CMD.into(),
            "SIM-002".into(),
            &commands,
            &cache.borrow(),
            &meta,
            &[],
        );
        assert!(!wrong.in_progress);
        assert_eq!(
            shared.test_query_lines(wrong),
            vec![EngineMessage::CommandStatus {
                command_id: INIT_CMD.into(),
                account: "SIM-002".into(),
                state: tickbrew_proto::CommandState::NotReceived,
                code: None,
                message: None,
            }]
        );
    }

    fn held_stop_reversal_fixture(
        cmd_id: &str,
        primary_str: &str,
        reversal: tickbrew_proto::settings::Reversal,
    ) -> (
        LiveNode,
        Rc<RefCell<nautilus_common::cache::Cache>>,
        Vec<MarketIntent>,
        VirtualTracker,
        Meta,
        ClientOrderId,
        ClientOrderId,
    ) {
        let mut config = EngineConfig::dev();
        config.accounts[0].oms = Oms::Hedging;
        let account = account_defs(&config).remove(0);
        let trader = TraderId::from("TICKBREW-001");
        let mut node = LiveNode::builder(trader, Environment::Sandbox)
            .unwrap()
            .with_reconciliation(false)
            .with_delay_post_stop_secs(0)
            .add_simulated_exec_client(
                Some(account.venue.clone()),
                Box::new(SandboxExecutionClientFactory::new()),
                Box::new(sandbox_config(&account, &config.accounts[0]).unwrap()),
            )
            .unwrap()
            .build()
            .unwrap();
        node.add_exec_algorithm(NettingAlgorithm::new(
            Releases::default(),
            Rc::new(tokio::sync::Notify::new()),
        ))
        .unwrap();
        let cache = node.kernel().cache();
        let instrument = build_instrument(&config.instruments[0], &account.venue).unwrap();
        let open_fill = nautilus_model::events::OrderFilled::new(
            trader,
            StrategyId::from(STRATEGY_ID),
            instrument.id(),
            ClientOrderId::from("X-open"),
            nautilus_model::identifiers::VenueOrderId::from("V-open"),
            AccountId::from("SIM1-001"),
            nautilus_model::identifiers::TradeId::from("T-open"),
            OrderSide::Buy,
            nautilus_model::enums::OrderType::Market,
            Quantity::from("2"),
            Price::from("100.00"),
            currency("USD").unwrap(),
            nautilus_model::enums::LiquiditySide::Taker,
            UUID4::new(),
            UnixNanos::from(1u64),
            UnixNanos::from(1u64),
            false,
            Some(PositionId::from("SYN.SIM1-POS-1")),
            None,
            None,
        );
        let position = nautilus_model::position::Position::new(&instrument, open_fill);
        cache.borrow_mut().add_instrument(instrument).unwrap();
        cache
            .borrow_mut()
            .add_position(&position, OmsType::Hedging)
            .unwrap();

        let primary_id = ClientOrderId::from(primary_str);
        let mut params = test_order_params(primary_str);
        params.command_id = cmd_id;
        params.side = OrderSide::Sell;
        params.quantity = Quantity::from("3");
        params.order_type = OrderType::Stop;
        params.price = None;
        params.trigger_price = Some(Price::from("99.00"));
        params.emulation_trigger = Some(TriggerType::BidAsk);
        let order = new_order(&params).unwrap_or_else(|_| panic!("held stop"));
        let mut init = order.init_event().clone();
        init.exec_algorithm_id = Some(NETTING_ALGORITHM_ID.into());
        init.exec_spawn_id = Some(primary_id);
        let mut held = OrderAny::try_from(init).unwrap();
        held.apply(OrderEventAny::Emulated(
            nautilus_model::events::OrderEmulated::new(
                trader,
                StrategyId::from(STRATEGY_ID),
                params.instrument_id,
                primary_id,
                UUID4::new(),
                2u64.into(),
                2u64.into(),
            ),
        ))
        .unwrap();
        held.apply(OrderEventAny::Released(
            nautilus_model::events::OrderReleased::new(
                trader,
                StrategyId::from(STRATEGY_ID),
                params.instrument_id,
                primary_id,
                Price::from("99.00"),
                UUID4::new(),
                3u64.into(),
                3u64.into(),
            ),
        ))
        .unwrap();
        cache
            .borrow_mut()
            .add_order(held, None, Some(ClientId::new(&account.venue)), false)
            .unwrap();

        let commands = Commands::default();
        registry(&commands).commands.insert(
            command_key(cmd_id),
            CommandEntry {
                kind: CommandKind::Submit,
                client_order_id: primary_str.into(),
            },
        );
        let meta = Meta::default();
        meta.borrow_mut().insert(
            primary_id,
            OrderMeta::new(
                cmd_id,
                primary_str,
                &commands,
                &account.name,
                "SYN",
                OrderType::Stop,
                StopInMarket::Reject,
            )
            .held_locally(),
        );
        let virtuals: VirtualTracker = Rc::default();
        virtuals.borrow_mut().apply(
            &account.name,
            tickbrew_proto::AccountSettings {
                position_mode: tickbrew_proto::settings::PositionMode::Netting,
                reversal,
                authority: Authority::Full,
                ..Default::default()
            },
            virtual_members(&cache.borrow(), &account, &commands),
            4,
            &mut |_, _| None,
        );
        let spec = SubmitSpec {
            expires_at: None,
            command_id: cmd_id.into(),
            client_order_id: primary_str.into(),
            account,
            symbol: "SYN".into(),
            side: Side::Sell,
            order_type: OrderType::Stop,
            quantity: Quantity::from("3"),
            price: None,
            trigger_price: Some(Price::from("99.00")),
            stop_in_market: StopInMarket::Reject,
            custody: Custody::Local,
            commands: Arc::clone(&commands),
        };
        let settings = tickbrew_proto::AccountSettings {
            position_mode: tickbrew_proto::settings::PositionMode::Netting,
            reversal,
            authority: Authority::Full,
            ..Default::default()
        };
        let (out_tx, _out_rx) = mpsc::unbounded_channel();
        let out = Output::Node(out_tx);
        let mut intents = Vec::new();
        start_intent(
            &spec,
            settings,
            &mut intents,
            &virtuals,
            &cache,
            trader,
            &meta,
            &out,
            &|| 10,
            &|| 10,
        );
        assert_eq!(intents.len(), 1);
        assert_eq!(intents[0].legs.len(), 2);
        let close_id = intents[0].legs[0].order.client_order_id();
        assert_eq!(intents[0].legs[1].order.client_order_id(), primary_id);
        (node, cache, intents, virtuals, meta, primary_id, close_id)
    }

    #[test]
    fn query_command_held_primary_rejected_close_reports_stopped_after_restart() {
        let _node_guard = REPORT_NODE.blocking_lock();
        let _sent = capture_trading_commands();
        const CMD: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b83";
        let (_node, cache, mut intents, virtuals, meta, primary_id, close_id) =
            held_stop_reversal_fixture(CMD, "O-held-rej", tickbrew_proto::settings::Reversal::On);
        let close_order = cache.borrow().order(&close_id).unwrap().clone();
        assert_eq!(parse_order_tags(&close_order).unwrap().legs, Some(2));
        cache
            .borrow_mut()
            .update_order(&OrderEventAny::Rejected(
                nautilus_model::events::OrderRejected::new(
                    close_order.trader_id(),
                    close_order.strategy_id(),
                    close_order.instrument_id(),
                    close_id,
                    AccountId::from("SIM1-001"),
                    "no market".into(),
                    UUID4::new(),
                    UnixNanos::from(20u64),
                    UnixNanos::from(20u64),
                    false,
                    false,
                ),
            ))
            .unwrap();
        let (out_tx, _out_rx) = mpsc::unbounded_channel();
        let out = Output::Node(out_tx);
        step_intent(
            &mut intents[0],
            &virtuals,
            &cache,
            TraderId::from("TICKBREW-001"),
            &meta,
            &out,
            Duration::from_secs(60),
            &|| 25,
            &|| 25,
        );
        let primary = cache.borrow().order(&primary_id).unwrap().clone();
        assert_eq!(primary.status(), OrderStatus::Denied);
        assert_eq!(parse_order_tags(&primary).unwrap().legs, None);

        // Simulate restart with cache_database: empty meta/commands and no remembered plan.
        let (node_tx, _node_rx) = mpsc::unbounded_channel();
        let (exit_tx, _exit_rx) = mpsc::unbounded_channel();
        let restarted_commands = Commands::default();
        let restarted_shared = crate::server::Shared::new(
            EngineConfig::dev(),
            node_tx,
            Arc::clone(&restarted_commands),
            None,
            None,
            exit_tx,
        )
        .unwrap();
        let ans = build_query_answer(
            CMD.into(),
            "SIM-001".into(),
            &restarted_commands,
            &cache.borrow(),
            &Meta::default(),
            &[],
        );
        assert!(
            ans.missing_plan_legs,
            "unsent denied primary must not hide missing reversal leg: {ans:?}"
        );
        let lines = restarted_shared.test_query_lines(ans);
        assert!(
            matches!(
                lines.as_slice(),
                [
                    EngineMessage::OrderSnapshot {
                        command_id: p_cmd,
                        client_order_id: p_id,
                        status: WireStatus::Denied,
                        reason: Some(p_reason),
                        ..
                    },
                    EngineMessage::OrderSnapshot {
                        command_id: c_cmd,
                        client_order_id: c_id,
                        status: WireStatus::Rejected,
                        reason: Some(_),
                        ..
                    },
                    EngineMessage::NettingStatus {
                        command_id: ns_id,
                        account: ns_acc,
                        legs,
                        stopped: Some(stopped),
                        ..
                    },
                    EngineMessage::CommandStatus {
                        command_id: s_id,
                        account: s_acc,
                        state: tickbrew_proto::CommandState::Done,
                        code: None,
                        message: None,
                    }
                ] if p_cmd == CMD
                    && p_id == primary_id.as_str()
                    && p_reason.starts_with("stopped: close ")
                    && c_cmd == CMD
                    && c_id == close_id.as_str()
                    && ns_id == CMD
                    && ns_acc == "SIM-001"
                    && legs.is_empty()
                    && stopped == "engine restarted before every leg was sent"
                    && s_id == CMD
                    && s_acc == "SIM-001"
            ),
            "rejected close with unsent held primary after restart: {lines:?}"
        );
    }

    #[test]
    fn query_command_held_primary_restart_while_waiting_reports_stopped() {
        let _node_guard = REPORT_NODE.blocking_lock();
        let _sent = capture_trading_commands();
        const CMD: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b84";
        let (_node, cache, _intents, _virtuals, _meta, primary_id, close_id) =
            held_stop_reversal_fixture(CMD, "O-held-wait", tickbrew_proto::settings::Reversal::On);
        accepted(&cache, close_id.as_str());

        // Simulate restart while the entry primary is still waiting for the close.
        let restarted_commands = Commands::default();
        let restarted_meta = Meta::default();
        let restarted_watch = Watch::default();
        let _rebuilt = rebuild_orders(
            &cache.borrow(),
            &account_defs(&EngineConfig::dev()),
            &restarted_commands,
            &restarted_meta,
            &restarted_watch,
        )
        .unwrap();
        deny_restarted_primaries(&cache);
        assert_eq!(
            cache.borrow().order(&primary_id).unwrap().status(),
            OrderStatus::Denied
        );
        let (node_tx, _node_rx) = mpsc::unbounded_channel();
        let (exit_tx, _exit_rx) = mpsc::unbounded_channel();
        let restarted_shared = crate::server::Shared::new(
            EngineConfig::dev(),
            node_tx,
            Arc::clone(&restarted_commands),
            None,
            None,
            exit_tx,
        )
        .unwrap();

        // While the close leg is still open -> in_progress WITH stopped netting_status.
        let open_ans = build_query_answer(
            CMD.into(),
            "SIM-001".into(),
            &restarted_commands,
            &cache.borrow(),
            &restarted_meta,
            &[],
        );
        assert!(
            open_ans.missing_plan_legs,
            "restart-denied primary in meta must not hide missing leg: {open_ans:?}"
        );
        let open_lines = restarted_shared.test_query_lines(open_ans);
        assert!(
            matches!(
                open_lines.as_slice(),
                [
                    EngineMessage::OrderSnapshot {
                        client_order_id: p_id,
                        status: WireStatus::Denied,
                        reason: Some(p_reason),
                        ..
                    },
                    EngineMessage::OrderSnapshot {
                        client_order_id: c_id,
                        status: WireStatus::Accepted,
                        ..
                    },
                    EngineMessage::NettingStatus {
                        command_id: ns_id,
                        account: ns_acc,
                        legs,
                        stopped: Some(stopped),
                        ..
                    },
                    EngineMessage::CommandStatus {
                        command_id: s_id,
                        account: s_acc,
                        state: tickbrew_proto::CommandState::InProgress,
                        code: None,
                        message: None,
                    }
                ] if p_id == primary_id.as_str()
                    && p_reason == "stopped: restart"
                    && c_id == close_id.as_str()
                    && ns_id == CMD
                    && ns_acc == "SIM-001"
                    && legs.is_empty()
                    && stopped == "engine restarted before every leg was sent"
                    && s_id == CMD
                    && s_acc == "SIM-001"
            ),
            "open close with restart-denied waiting primary: {open_lines:?}"
        );

        // Once the close leg fills -> done WITH stopped netting_status (both in-meta and post-second-restart).
        let close_order = cache.borrow().order(&close_id).unwrap().clone();
        let fill = nautilus_model::events::OrderFilled::new(
            close_order.trader_id(),
            close_order.strategy_id(),
            close_order.instrument_id(),
            close_id,
            nautilus_model::identifiers::VenueOrderId::from(format!("V-{close_id}")),
            AccountId::from("SIM1-001"),
            nautilus_model::identifiers::TradeId::from("T-close-fill"),
            close_order.order_side(),
            nautilus_model::enums::OrderType::Market,
            close_order.quantity(),
            Price::from("99.00"),
            currency("USD").unwrap(),
            nautilus_model::enums::LiquiditySide::Taker,
            UUID4::new(),
            UnixNanos::from(30u64),
            UnixNanos::from(30u64),
            false,
            None,
            None,
            None,
        );
        cache
            .borrow_mut()
            .update_order(&OrderEventAny::Filled(fill))
            .unwrap();
        for (cmds, m) in [
            (&restarted_commands, &restarted_meta),
            (&Commands::default(), &Meta::default()),
        ] {
            let done_ans =
                build_query_answer(CMD.into(), "SIM-001".into(), cmds, &cache.borrow(), m, &[]);
            assert!(
                done_ans.missing_plan_legs,
                "filled close with restart-denied waiting primary must keep missing_plan_legs: {done_ans:?}"
            );
            let done_lines = restarted_shared.test_query_lines(done_ans);
            assert!(
                matches!(
                    done_lines.as_slice(),
                    [
                        EngineMessage::OrderSnapshot {
                            client_order_id: p_id,
                            status: WireStatus::Denied,
                            reason: Some(p_reason),
                            ..
                        },
                        EngineMessage::OrderSnapshot {
                            client_order_id: c_id,
                            status: WireStatus::Filled,
                            ..
                        },
                        EngineMessage::NettingStatus {
                            command_id: ns_id,
                            account: ns_acc,
                            legs,
                            stopped: Some(stopped),
                            ..
                        },
                        EngineMessage::CommandStatus {
                            command_id: s_id,
                            account: s_acc,
                            state: tickbrew_proto::CommandState::Done,
                            code: None,
                            message: None,
                        }
                    ] if p_id == primary_id.as_str()
                        && p_reason == "stopped: restart"
                        && c_id == close_id.as_str()
                        && ns_id == CMD
                        && ns_acc == "SIM-001"
                        && legs.is_empty()
                        && stopped == "engine restarted before every leg was sent"
                        && s_id == CMD
                        && s_acc == "SIM-001"
                ),
                "done close with restart-denied waiting primary: {done_lines:?}"
            );
        }
    }

    #[test]
    fn query_command_held_primary_cut_on_purpose_does_not_report_stopped_after_restart() {
        let _node_guard = REPORT_NODE.blocking_lock();
        let _sent = capture_trading_commands();
        const CMD: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b85";
        let (_node, cache, _intents, _virtuals, _meta, primary_id, close_id) =
            held_stop_reversal_fixture(CMD, "O-held-cut", tickbrew_proto::settings::Reversal::Off);
        let primary = cache.borrow().order(&primary_id).unwrap().clone();
        assert_eq!(primary.status(), OrderStatus::Denied);
        assert_eq!(parse_order_tags(&primary).unwrap().legs, None);

        accepted(&cache, close_id.as_str());
        let close_order = cache.borrow().order(&close_id).unwrap().clone();
        assert_eq!(parse_order_tags(&close_order).unwrap().legs, Some(2));
        let fill = nautilus_model::events::OrderFilled::new(
            close_order.trader_id(),
            close_order.strategy_id(),
            close_order.instrument_id(),
            close_id,
            nautilus_model::identifiers::VenueOrderId::from(format!("V-{close_id}")),
            AccountId::from("SIM1-001"),
            nautilus_model::identifiers::TradeId::from("T-cut-fill"),
            close_order.order_side(),
            nautilus_model::enums::OrderType::Market,
            close_order.quantity(),
            Price::from("99.00"),
            currency("USD").unwrap(),
            nautilus_model::enums::LiquiditySide::Taker,
            UUID4::new(),
            UnixNanos::from(30u64),
            UnixNanos::from(30u64),
            false,
            None,
            None,
            None,
        );
        cache
            .borrow_mut()
            .update_order(&OrderEventAny::Filled(fill))
            .unwrap();

        let (node_tx, _node_rx) = mpsc::unbounded_channel();
        let (exit_tx, _exit_rx) = mpsc::unbounded_channel();
        let restarted_commands = Commands::default();
        let restarted_shared = crate::server::Shared::new(
            EngineConfig::dev(),
            node_tx,
            Arc::clone(&restarted_commands),
            None,
            None,
            exit_tx,
        )
        .unwrap();
        let ans = build_query_answer(
            CMD.into(),
            "SIM-001".into(),
            &restarted_commands,
            &cache.borrow(),
            &Meta::default(),
            &[],
        );
        assert!(
            !ans.missing_plan_legs,
            "deliberately cut primary belongs to a finished plan: {ans:?}"
        );
        let lines = restarted_shared.test_query_lines(ans);
        assert!(
            matches!(
                lines.as_slice(),
                [
                    EngineMessage::OrderSnapshot {
                        command_id: p_cmd,
                        client_order_id: p_id,
                        status: WireStatus::Denied,
                        reason: Some(p_reason),
                        ..
                    },
                    EngineMessage::OrderSnapshot {
                        command_id: c_cmd,
                        client_order_id: c_id,
                        status: WireStatus::Filled,
                        ..
                    },
                    EngineMessage::CommandStatus {
                        command_id: s_id,
                        account: s_acc,
                        state: tickbrew_proto::CommandState::Done,
                        code: None,
                        message: None,
                    }
                ] if p_cmd == CMD
                    && p_id == primary_id.as_str()
                    && p_reason == "cut: reversal is off"
                    && c_cmd == CMD
                    && c_id == close_id.as_str()
                    && s_id == CMD
                    && s_acc == "SIM-001"
            ),
            "cut on purpose after restart must not emit stopped netting_status: {lines:?}"
        );
    }
}
