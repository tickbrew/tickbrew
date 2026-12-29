//! TickBrew engine protocol v1 (see `docs/protocol-v1.md`).
//!
//! Newline-delimited JSON messages exchanged between the Gateway and the engine. Every message carries
//! `"v": 1` and a `"type"`. Prices, quantities and money are decimal strings; timestamps are integer
//! nanoseconds. This crate has no NautilusTrader dependency.

pub mod config;
pub mod settings;
pub use settings::AccountSettings;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Protocol version carried in every message.
pub const PROTOCOL_VERSION: u64 = 1;

/// Maximum size of one NDJSON line, excluding the trailing newline.
pub const MAX_LINE_BYTES: usize = 64 * 1024;

/// How long the Gateway waits for the outcome of an order command before it shows it as `unknown`. The engine
/// uses the same length to tell that it was itself stopped in the middle of a netting plan.
pub const ORDER_DEADLINE: std::time::Duration = std::time::Duration::from_secs(3);

/// Nanoseconds of the host clock `expires_at` is written in: nobody adjusts it and it goes on while the machine
/// is suspended (`CLOCK_BOOTTIME` on Linux, `CLOCK_MONOTONIC` on macOS). The engine socket is local, so both
/// sides read the same one.
pub fn host_clock_ns() -> u64 {
    #[cfg(target_os = "linux")]
    let clock = rustix::time::ClockId::Boottime;
    #[cfg(not(target_os = "linux"))]
    let clock = rustix::time::ClockId::Monotonic;
    let now = rustix::time::clock_gettime(clock);
    now.tv_sec as u64 * 1_000_000_000 + now.tv_nsec as u64
}

/// Protocol-level error codes (`error.code`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    Malformed,
    UnsupportedVersion,
    UnknownType,
    UnknownAccount,
    UnknownSymbol,
    UnknownOrder,
    /// `close_position`: the account has no position with that id.
    UnknownPosition,
    /// `close_position` with `authority = own`: the position's owner is not `tickbrew`.
    NotOwned,
    InvalidValue,
    InvalidState,
    Busy,
    UnsupportedSetting,
    SettingsNotSaved,
    MixedPosition,
    UnsupportedOrder,
    /// The command was not started: its `expires_at` had passed.
    Expired,
}

/// Who opened a position (`position_event.owner`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Owner {
    Tickbrew,
    External,
    /// Open when the engine started, and nothing proves either answer.
    Unknown,
}

/// Last cancel explicitly requested through cancel_external_order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalCancel {
    pub command_id: String,
    pub state: ExternalCancelState,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExternalCancelState {
    Pending,
    Rejected,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExternalOrderState {
    Working,
    Canceled,
    Filled,
    Expired,
    Rejected,
}

/// The NautilusTrader order events the engine translates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderEventKind {
    Submitted,
    Accepted,
    Triggered,
    PartiallyFilled,
    Filled,
    Denied,
    Rejected,
    PendingUpdate,
    PendingCancel,
    Updated,
    ModifyRejected,
    CancelRejected,
    Canceled,
    Expired,
    /// The `OrderEmulator` took the order (local custody).
    Emulated,
    /// The `OrderEmulator` released the order to the venue.
    Released,
}

/// The NautilusTrader position events the engine translates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PositionEventKind {
    Opened,
    Changed,
    Closed,
}

/// A position's side as of an event; `flat` once it is closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PositionSide {
    Long,
    Short,
    Flat,
}

/// NautilusTrader's order status after an event (`order_event.status`): the authoritative order state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderStatus {
    Submitted,
    Accepted,
    Denied,
    Rejected,
    Triggered,
    PendingUpdate,
    PendingCancel,
    PartiallyFilled,
    Filled,
    Canceled,
    Expired,
    Emulated,
    Released,
}

/// Who holds an order until its price or trigger is reached (`docs/gateway-api-v1.md` § Local custody).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Custody {
    /// The venue holds the order (the default).
    #[default]
    Venue,
    /// The engine's `OrderEmulator` holds the order and releases it when the bid/ask reaches its price.
    Local,
}

impl Custody {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "venue" => Some(Self::Venue),
            "local" => Some(Self::Local),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Venue => "venue",
            Self::Local => "local",
        }
    }

    pub fn is_venue(&self) -> bool {
        *self == Self::Venue
    }
}

/// What the engine does with a stop or stop-limit whose trigger NautilusTrader refuses because it is in the market
/// (`docs/protocol-v1.md` § Stop moved or placed into the market).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StopInMarket {
    /// Forward NautilusTrader's answer and do nothing else.
    #[default]
    Reject,
    /// Convert the order into a market order.
    Market,
}

impl StopInMarket {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "reject" => Some(Self::Reject),
            "market" => Some(Self::Market),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Reject => "reject",
            Self::Market => "market",
        }
    }
}

/// The step of a conversion a `conversion` message reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConversionStage {
    /// The conversion begins (`direct` and `together` submit the market order with it).
    Started,
    /// `cancel_first` only: the stop was canceled and the market order is submitted.
    MarketSubmitted,
    /// `cancel_first` only: no market order was sent.
    Aborted,
}

/// How a stop became a market order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConversionRoute {
    /// A converted submit: no stop exists, the market order is for the submit's quantity.
    Direct,
    /// A pure exit: a reduce-only market order and the cancel of the stop, with no wait between them.
    Together,
    /// Cancel the stop, wait for its terminal event, then a market order for what was left.
    CancelFirst,
}

/// Suffix of the `order_command_id` of the market order a conversion creates.
pub const MARKET_ORDER_SUFFIX: &str = ".m";

/// Order types of `submit_order` (`docs/protocol-v1.md` section Value rules).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderType {
    Market,
    Limit,
    /// Stop-market: needs `trigger_price`.
    Stop,
    StopLimit,
}

impl OrderType {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "market" => Some(Self::Market),
            "limit" => Some(Self::Limit),
            "stop" => Some(Self::Stop),
            "stop_limit" => Some(Self::StopLimit),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Market => "market",
            Self::Limit => "limit",
            Self::Stop => "stop",
            Self::StopLimit => "stop_limit",
        }
    }

    /// Whether the type takes a `price`.
    pub fn takes_price(self) -> bool {
        matches!(self, Self::Limit | Self::StopLimit)
    }

    /// Whether the type takes a `trigger_price`.
    pub fn takes_trigger_price(self) -> bool {
        matches!(self, Self::Stop | Self::StopLimit)
    }

    /// The field-presence table: `price` and `trigger_price` must be present exactly where the type takes them.
    pub fn check_fields(
        self,
        price: Option<&str>,
        trigger_price: Option<&str>,
    ) -> Result<(), String> {
        for (name, takes, value) in [
            ("price", self.takes_price(), price),
            ("trigger_price", self.takes_trigger_price(), trigger_price),
        ] {
            match (takes, value.is_some()) {
                (true, false) => {
                    return Err(format!("{} orders require {name}", self.as_str()));
                }
                (false, true) => {
                    return Err(format!("{} orders take no {name}", self.as_str()));
                }
                _ => {}
            }
        }
        Ok(())
    }
}

/// Account description sent in `hello` and in `account_update`.
///
/// `account` is the id the commands and events of the wire use. `adapter`, `broker`, `environment` and `number`
/// are the name parts the account is published under (`docs/namespace-v2.md`): each one is the exact string the
/// adapter delivers, and the Gateway invents none.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountInfo {
    pub account: String,
    /// The adapter that serves the account (`sim`, `cTrader`).
    pub adapter: String,
    /// The broker as delivered (`TickBrew` for simulated accounts).
    pub broker: String,
    /// `demo`, `live` or `sim`.
    pub environment: String,
    /// The account number the broker shows (the configured id for simulated accounts).
    pub number: String,
    /// `netting` or `hedging`.
    pub oms: String,
    pub currency: String,
}

/// Instrument description sent in `hello` and in `account_update`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstrumentInfo {
    pub symbol: String,
    /// The NautilusTrader instrument kind in snake case (`cfd`, `currency_pair`, ...).
    pub kind: String,
    pub tick_size: String,
    pub price_precision: u8,
    pub size_increment: String,
    pub size_precision: u8,
    pub quote_currency: String,
    /// Units in one lot, when the venue reports it; omitted otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lot_size: Option<String>,
    /// The venue's description of the instrument; omitted when the adapter reports none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// The broker's own classification (for example `asset_class`, `category`); only what the adapter reports.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub attributes: std::collections::BTreeMap<String, String>,
    /// The ids (`AccountInfo::account`) of the accounts that trade the instrument.
    pub accounts: Vec<String>,
}

/// What an action of a panic close acts on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClxTarget {
    /// A working order; `target_id` is its `client_order_id`.
    Order,
    /// An open position; `target_id` is its `position_id`.
    Position,
}

/// How one action of a panic close ended (`docs/protocol-v1.md` § `clx_summary`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClxOutcome {
    /// The order was canceled.
    Canceled,
    /// The position is closed.
    Closed,
    /// The venue (or NautilusTrader) refused; `reason` is its text, verbatim.
    Rejected,
    /// The order filled instead of canceling.
    Filled,
    /// No terminal answer by the deadline. Never resent.
    Unknown,
    /// The account's execution client was not connected: nothing was sent.
    NotClosed,
    /// Authority `own` leaves an external position or order untouched.
    LeftExternal,
    /// Authority `own` leaves a position or order whose owner cannot be proven untouched.
    LeftUnknownOwner,
}

/// One cancel or close of a panic close.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClxAction {
    pub account: String,
    pub target: ClxTarget,
    /// The `client_order_id` of the order, or the `position_id` of the position.
    pub target_id: String,
    pub symbol: String,
    /// The `command_id` the engine assigned to this action: a cancel's events carry it as `cause_command_id`,
    /// a close's events as `command_id`. Empty for a left action: no child command exists.
    pub child_command_id: String,
    /// For an order TickBrew submitted, the `command_id` of its `submit_order`; absent for any other order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_command_id: Option<String>,
}

/// An action of a panic close with its outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClxResult {
    pub action: ClxAction,
    pub outcome: ClxOutcome,
    /// Why, for `rejected`, `unknown`, `not_closed` and a few notes; absent otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// One real order of a netting plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NettingLegKind {
    Close,
    Entry,
    Cut,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NettingLeg {
    pub client_order_id: String,
    pub kind: NettingLegKind,
    pub side: Side,
    pub position_id: Option<String>,
    pub quantity: String,
    pub after_closes: bool,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NettingLegStatus {
    Unknown,
    NotSent,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NettingStatusLeg {
    pub client_order_id: String,
    pub status: NettingLegStatus,
}

/// Chunk a plan using the same frame budget as panic-close plans.
pub fn netting_plan_lines(mut plan: EngineMessage) -> Vec<EngineMessage> {
    let EngineMessage::NettingPlan { legs, .. } = &mut plan else {
        return vec![plan];
    };
    let items = std::mem::take(legs);
    let empty_len = encode(&plan).map_or(0, |s| s.len());
    let groups = chunk_items(items, empty_len);
    let count = groups.len();
    groups
        .into_iter()
        .enumerate()
        .map(|(i, items)| {
            let mut line = plan.clone();
            if let EngineMessage::NettingPlan { legs, last, .. } = &mut line {
                *legs = items;
                *last = i + 1 == count;
            }
            line
        })
        .collect()
}

fn default_true() -> bool {
    true
}

/// Splits `items` into groups that each fit, with `empty_len` bytes of the message around them, in one line.
/// At least one group is returned (empty when there are no items); an item too large for a line of its own is
/// still given a group of its own.
fn chunk_items<T: Serialize>(items: Vec<T>, empty_len: usize) -> Vec<Vec<T>> {
    // Slack for the length of a `command_id` is already in `empty_len`; this covers separators and rounding.
    let budget = MAX_LINE_BYTES.saturating_sub(empty_len + 16);
    let mut groups: Vec<Vec<T>> = vec![Vec::new()];
    let mut used = 0usize;
    for item in items {
        let size = serde_json::to_string(&item).map_or(0, |s| s.len()) + 1;
        let current = groups.last_mut().expect("a group exists");
        if !current.is_empty() && used + size > budget {
            groups.push(Vec::new());
            used = 0;
        }
        used += size;
        groups.last_mut().expect("a group exists").push(item);
    }
    groups
}

/// The `clx_plan` lines of `actions`, each within [`MAX_LINE_BYTES`] (one when it fits, one empty when there
/// are no actions).
pub fn clx_plan_lines(command_id: &str, actions: Vec<ClxAction>) -> Vec<EngineMessage> {
    let empty = EngineMessage::ClxPlan {
        command_id: command_id.to_owned(),
        actions: Vec::new(),
    };
    let empty_len = encode(&empty).map_or(0, |l| l.len());
    chunk_items(actions, empty_len)
        .into_iter()
        .map(|actions| EngineMessage::ClxPlan {
            command_id: command_id.to_owned(),
            actions,
        })
        .collect()
}

/// An account whose venue picture could not be checked before panic close ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IncompleteAccount {
    pub account: String,
    pub reason: String,
}

/// The `clx_summary` lines of `results`, each within [`MAX_LINE_BYTES`], the final one with `last` set.
pub fn clx_summary_lines(command_id: &str, results: Vec<ClxResult>) -> Vec<EngineMessage> {
    clx_summary_with_incomplete(command_id, results, Vec::new())
}

/// Reserves frame space for account diagnostics and includes them only on the final line.
pub fn clx_summary_with_incomplete(
    command_id: &str,
    results: Vec<ClxResult>,
    incomplete_accounts: Vec<IncompleteAccount>,
) -> Vec<EngineMessage> {
    let empty = EngineMessage::ClxSummary {
        command_id: command_id.to_owned(),
        results: Vec::new(),
        incomplete_accounts: incomplete_accounts.clone(),
        last: true,
    };
    let empty_len = encode(&empty).map_or(0, |l| l.len());
    let groups = chunk_items(results, empty_len);
    let count = groups.len();
    groups
        .into_iter()
        .enumerate()
        .map(|(i, results)| EngineMessage::ClxSummary {
            command_id: command_id.to_owned(),
            results,
            incomplete_accounts: if i + 1 == count {
                incomplete_accounts.clone()
            } else {
                Vec::new()
            },
            last: i + 1 == count,
        })
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VirtualState {
    Open,
    Mixed,
    Closed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VirtualSide {
    pub quantity: String,
    pub avg_px_open: Option<String>,
    pub unrealized_pnl: Option<String>,
    pub position_ids: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VirtualSides {
    pub long: VirtualSide,
    pub short: VirtualSide,
}

/// The account link state of `account_link`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LinkState {
    Current,
    CatchingUp,
    Incomplete,
}

/// The engine's answer in `command_status` for one queried command.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandState {
    InProgress,
    Done,
    Refused,
    NotReceived,
}

/// Messages sent by the engine to the Gateway.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EngineMessage {
    ExternalOrder {
        account: String,
        symbol: String,
        order_id: String,
        venue_order_id: Option<String>,
        owner: Owner,
        side: Side,
        order_type: String,
        quantity: String,
        filled_qty: String,
        price: Option<String>,
        trigger_price: Option<String>,
        state: ExternalOrderState,
        reduce_only: bool,
        cancel: Option<ExternalCancel>,
        ts_event: u64,
    },
    VirtualPosition {
        account: String,
        symbol: String,
        virtual_id: String,
        state: VirtualState,
        side: PositionSide,
        quantity: String,
        avg_px_open: Option<String>,
        realized_pnl: String,
        unrealized_pnl: Option<String>,
        currency: String,
        position_ids: Vec<String>,
        unknown: bool,
        ts_opened: u64,
        ts_closed: Option<u64>,
        ts_event: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sides: Option<VirtualSides>,
    },
    AccountSettings {
        account: String,
        command_id: Option<String>,
        persisted: bool,
        settings: AccountSettings,
    },
    Hello {
        engine: String,
        version: String,
        nautilus: String,
        run_id: String,
        accounts: Vec<AccountInfo>,
        instruments: Vec<InstrumentInfo>,
        /// `true` when the engine was started with `--outlive-parent`; absent otherwise.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        outlives: Option<bool>,
        /// Wall-clock Unix epoch nanoseconds when the engine process started; absent from older engines.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        started_at: Option<u64>,
        /// Lowercase hexadecimal BLAKE3 digest of the canonical engine identity; absent from older engines.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        config_digest: Option<String>,
    },
    /// Marks the end of the initial state replay on a connection, before any live line.
    ReplayDone,
    /// An account announced after `hello` (or an announced one whose parts changed), with its instruments.
    AccountUpdate {
        account: AccountInfo,
        instruments: Vec<InstrumentInfo>,
    },
    /// NautilusTrader's account state, translated: the account's total balance in its base currency. Sent when
    /// NautilusTrader reports it and again on every change; absent until it does.
    AccountBalance {
        /// The account id of the wire.
        account: String,
        currency: String,
        balance: String,
        ts_event: u64,
    },
    /// The venue link of an account that has one (never a simulated account): how much of what the venue knows the
    /// engine knows, and whether the link is up. Sent when either value changes, never repeated without a change.
    AccountLink {
        /// The account id of the wire.
        account: String,
        state: LinkState,
        connected: bool,
        ts_event: u64,
    },
    Quote {
        symbol: String,
        /// The account whose connection delivered the quote; absent for a source shared by every account that
        /// trades the symbol (the simulated series).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        account: Option<String>,
        bid: String,
        ask: String,
        /// Size at the bid, only for a source that provides sizes (the simulated series); absent for cTrader.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bid_size: Option<String>,
        /// Size at the ask, under the same rule as `bid_size`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ask_size: Option<String>,
        /// Venue time, integer nanoseconds.
        ts_event: u64,
        /// When TickBrew received the tick, integer nanoseconds; absent from an engine that predates it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ts_init: Option<u64>,
    },
    CommandReceived {
        command_id: String,
        client_order_id: String,
        duplicate: bool,
    },
    /// Current authoritative state of a reported open order, replayed on connection.
    OrderSnapshot {
        command_id: String,
        account: String,
        symbol: String,
        client_order_id: String,
        venue_order_id: Option<String>,
        side: Side,
        order_type: OrderType,
        quantity: String,
        price: Option<String>,
        trigger_price: Option<String>,
        status: OrderStatus,
        filled_qty: String,
        avg_px: Option<String>,
        custody: Custody,
        stop_in_market: Option<StopInMarket>,
        reduce_only: bool,
        closes_position: Option<String>,
        /// Why the order was denied or rejected; absent when there is none.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        ts_event: u64,
        ts_init: u64,
    },
    OrderEvent {
        event: OrderEventKind,
        status: OrderStatus,
        command_id: String,
        /// The cancel or modify command this event answers; `null` for every other event.
        #[serde(default)]
        cause_command_id: Option<String>,
        account: String,
        symbol: String,
        client_order_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        venue_order_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last_px: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last_qty: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        trade_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        position_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        closes_position: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filled_qty: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        leaves_qty: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        avg_px: Option<String>,
        /// The order's new values; only on `updated`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        quantity: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        price: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        trigger_price: Option<String>,
        #[serde(default)]
        reason: Option<String>,
        /// `local` from `emulated` until `released`, `venue` otherwise (also for a line without the field).
        #[serde(default)]
        custody: Custody,
        ts_event: u64,
        ts_init: u64,
    },
    /// One NautilusTrader position event, with the position's values as of that event.
    PositionEvent {
        event: PositionEventKind,
        /// The configured TickBrew account id.
        account: String,
        symbol: String,
        position_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        virtual_id: Option<String>,
        /// Who opened the position; it never changes while the position is open.
        owner: Owner,
        side: PositionSide,
        quantity: String,
        avg_px_open: String,
        /// The venue's own average at the last position event; absent when unreported or closed.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        venue_avg_px_open: Option<String>,
        /// `null` until NautilusTrader has one.
        avg_px_close: Option<String>,
        realized_pnl: String,
        currency: String,
        ts_opened: u64,
        /// `null` until the position is closed.
        ts_closed: Option<u64>,
        ts_event: u64,
        ts_init: u64,
    },
    /// One step of a stop's conversion into a market order, after the event that caused it.
    Conversion {
        stage: ConversionStage,
        account: String,
        /// The converted stop order.
        order_command_id: String,
        /// The converted `submit_order` (equal to `order_command_id`) or `modify_order`.
        cause_command_id: String,
        /// The `order_command_id` of the market order (`<order_command_id>.m`).
        market_command_id: String,
        route: ConversionRoute,
        /// The market order's quantity; `null` for `started` of `cancel_first` and for `aborted`.
        quantity: Option<String>,
        /// Whether the market order is reduce-only; `null` when no market order is submitted yet.
        reduce_only: Option<bool>,
        /// Why the conversion was aborted; `null` otherwise.
        reason: Option<String>,
    },
    /// The actions of a `panic_close`, sent right after its `command_received`. A later one adds the positions
    /// found open after the working orders were canceled; the actions of all of them make up the panic close.
    NettingPlan {
        command_id: String,
        account: String,
        symbol: String,
        virtual_id: String,
        origin: String,
        side: Option<Side>,
        quantity: String,
        legs: Vec<NettingLeg>,
        cut: Option<String>,
        last: bool,
        ts_event: u64,
    },
    NettingStatus {
        command_id: String,
        account: String,
        legs: Vec<NettingStatusLeg>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        stopped: Option<String>,
        ts_event: u64,
    },
    ClxPlan {
        command_id: String,
        actions: Vec<ClxAction>,
    },
    /// The end of a `panic_close`: every action with its outcome, sent when every action is terminal or the
    /// deadline passed. A large one is split over several lines (each within [`MAX_LINE_BYTES`]); `last` marks
    /// the final line.
    ClxSummary {
        command_id: String,
        results: Vec<ClxResult>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        incomplete_accounts: Vec<IncompleteAccount>,
        /// `true` on the final `clx_summary` of the `command_id` (an absent field reads as `true`).
        #[serde(default = "default_true")]
        last: bool,
    },
    /// Ends the engine's answer to `query_command`.
    CommandStatus {
        command_id: String,
        account: String,
        state: CommandState,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<ErrorCode>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message: Option<String>,
    },
    Error {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        command_id: Option<String>,
        code: ErrorCode,
        message: String,
    },
    Pong {
        nonce: u64,
    },
}

/// Messages sent by the Gateway to the engine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum GatewayMessage {
    SetAccountSettings {
        command_id: String,
        account: String,
        settings: std::collections::BTreeMap<String, String>,
        /// The host clock ([`host_clock_ns`]) past which the engine does not start the command; absent never
        /// expires. The same field of the other commands. Cancels have none.
        #[serde(
            default,
            deserialize_with = "present_u64",
            skip_serializing_if = "Option::is_none"
        )]
        expires_at: Option<u64>,
    },
    SubmitOrder {
        command_id: String,
        account: String,
        symbol: String,
        side: String,
        order_type: String,
        quantity: String,
        /// Present exactly for `limit` and `stop_limit`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        price: Option<String>,
        /// Present exactly for `stop` and `stop_limit`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        trigger_price: Option<String>,
        /// Required; only acts on `stop` and `stop_limit` orders in venue custody.
        stop_in_market: StopInMarket,
        /// Optional; absent means `venue`. `local` hands the order to the engine's `OrderEmulator`.
        #[serde(default, skip_serializing_if = "Custody::is_venue")]
        custody: Custody,
        #[serde(
            default,
            deserialize_with = "present_u64",
            skip_serializing_if = "Option::is_none"
        )]
        expires_at: Option<u64>,
    },
    CancelExternalOrder {
        command_id: String,
        account: String,
        order_id: String,
    },
    CancelOrder {
        command_id: String,
        account: String,
        /// The `command_id` of the `submit_order` that created the order.
        order_command_id: String,
    },
    /// At least one of `quantity`, `price` and `trigger_price` is present.
    ModifyOrder {
        command_id: String,
        account: String,
        order_command_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        quantity: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        price: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        trigger_price: Option<String>,
        /// Required; only acts when the modify moves a stop's trigger into the market.
        stop_in_market: StopInMarket,
        #[serde(
            default,
            deserialize_with = "present_u64",
            skip_serializing_if = "Option::is_none"
        )]
        expires_at: Option<u64>,
    },
    /// Closes the whole open quantity of a position TickBrew opened: a reduce-only market order tied to it.
    ClosePosition {
        command_id: String,
        account: String,
        /// The `position_id` of the engine's `position_event` records.
        position_id: String,
        #[serde(
            default,
            deserialize_with = "present_u64",
            skip_serializing_if = "Option::is_none"
        )]
        expires_at: Option<u64>,
    },
    /// Keeps one side of a mixed virtual position, closing the other side.
    KeepSide {
        command_id: String,
        account: String,
        virtual_id: String,
        side: PositionSide,
        #[serde(
            default,
            deserialize_with = "present_u64",
            skip_serializing_if = "Option::is_none"
        )]
        expires_at: Option<u64>,
    },
    /// The panic close (CLX): cancels every working order of each listed account, then closes every open position
    /// of it, whoever opened them. The Gateway names the accounts the caller may trade.
    PanicClose {
        command_id: String,
        accounts: Vec<String>,
        #[serde(
            default,
            deserialize_with = "present_u64",
            skip_serializing_if = "Option::is_none"
        )]
        expires_at: Option<u64>,
    },
    /// Asks what the engine knows of a submit, close or keep command. Read-only.
    QueryCommand {
        command_id: String,
        account: String,
    },
    Ping {
        nonce: u64,
    },
}

/// A field that may be left out, but that is an unsigned integer when it is there: `null` is not.
fn present_u64<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<u64>, D::Error> {
    u64::deserialize(deserializer).map(Some)
}

/// Order side on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Side {
    Buy,
    Sell,
}

impl Side {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "buy" => Some(Self::Buy),
            "sell" => Some(Self::Sell),
            _ => None,
        }
    }
}

/// Why a line could not be decoded; maps one-to-one to an `error` message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodeError {
    pub code: ErrorCode,
    pub message: String,
    /// Present when the line was valid enough to carry a `command_id`.
    pub command_id: Option<String>,
}

impl DecodeError {
    fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            command_id: None,
        }
    }

    /// The `error` message the engine answers with.
    pub fn to_message(&self) -> EngineMessage {
        EngineMessage::Error {
            command_id: self.command_id.clone(),
            code: self.code,
            message: self.message.clone(),
        }
    }

    /// Whether the connection must be closed after answering (`unsupported_version`).
    pub fn closes_connection(&self) -> bool {
        self.code == ErrorCode::UnsupportedVersion
    }
}

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}: {}", self.code, self.message)
    }
}

impl std::error::Error for DecodeError {}

/// Encoding failure (only the line limit can fail).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodeError(pub String);

impl std::fmt::Display for EncodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for EncodeError {}

fn encode<T: Serialize>(msg: &T) -> Result<String, EncodeError> {
    // Internally tagged enums serialize `"type"` first; `"v"` is prepended so every line starts with both.
    let body = serde_json::to_string(msg).map_err(|e| EncodeError(e.to_string()))?;
    let rest = body
        .strip_prefix('{')
        .ok_or_else(|| EncodeError("message is not an object".into()))?;
    let line = format!("{{\"v\":{PROTOCOL_VERSION},{rest}");
    if line.len() > MAX_LINE_BYTES {
        return Err(EncodeError(format!(
            "line of {} bytes exceeds the {MAX_LINE_BYTES} byte limit",
            line.len()
        )));
    }
    Ok(line)
}

/// Encodes an engine message as one NDJSON line (without the trailing newline).
pub fn encode_engine(msg: &EngineMessage) -> Result<String, EncodeError> {
    encode(msg)
}

/// Encodes a Gateway message as one NDJSON line (without the trailing newline).
pub fn encode_gateway(msg: &GatewayMessage) -> Result<String, EncodeError> {
    encode(msg)
}

/// Strips one trailing `\n` and then an optional `\r`: the line terminator is not part of the line.
fn strip_terminator(line: &str) -> &str {
    let line = line.strip_suffix('\n').unwrap_or(line);
    line.strip_suffix('\r').unwrap_or(line)
}

fn envelope(line: &str) -> Result<Map<String, Value>, DecodeError> {
    let line = strip_terminator(line);
    if line.len() > MAX_LINE_BYTES {
        return Err(DecodeError::new(
            ErrorCode::Malformed,
            format!("line exceeds the {MAX_LINE_BYTES} byte limit"),
        ));
    }
    let value: Value = serde_json::from_str(line)
        .map_err(|e| DecodeError::new(ErrorCode::Malformed, format!("invalid JSON: {e}")))?;
    let Value::Object(mut obj) = value else {
        return Err(DecodeError::new(
            ErrorCode::Malformed,
            "message is not a JSON object",
        ));
    };
    match obj.remove("v") {
        Some(Value::Number(n)) if n.as_u64() == Some(PROTOCOL_VERSION) => {}
        Some(other) => {
            return Err(DecodeError::new(
                ErrorCode::UnsupportedVersion,
                format!("unsupported protocol version {other}, expected {PROTOCOL_VERSION}"),
            ));
        }
        None => return Err(DecodeError::new(ErrorCode::Malformed, "missing \"v\"")),
    }
    Ok(obj)
}

fn command_id_of(obj: &Map<String, Value>) -> Option<String> {
    obj.get("command_id")
        .and_then(Value::as_str)
        .map(str::to_owned)
}

/// Decodes one line sent by the Gateway, enforcing version, known type and value rules.
pub fn decode_gateway(line: &str) -> Result<GatewayMessage, DecodeError> {
    let obj = envelope(line)?;
    let command_id = command_id_of(&obj);
    let ty = match obj.get("type") {
        Some(Value::String(t)) => t.clone(),
        _ => {
            return Err(DecodeError {
                command_id,
                ..DecodeError::new(ErrorCode::Malformed, "missing \"type\"")
            });
        }
    };
    if !matches!(
        ty.as_str(),
        "submit_order"
            | "cancel_order"
            | "cancel_external_order"
            | "modify_order"
            | "close_position"
            | "keep_side"
            | "panic_close"
            | "set_account_settings"
            | "query_command"
            | "ping"
    ) {
        return Err(DecodeError {
            command_id,
            ..DecodeError::new(
                ErrorCode::UnknownType,
                format!("unknown message type {ty:?}"),
            )
        });
    }
    // `stop_in_market`: a missing or non-string value is `malformed` (serde below); any other string is
    // `invalid_value`, validated after the message decoded, like `side` and `order_type`. The unknown string is set
    // aside and replaced by a valid placeholder so serde does not reject it as `malformed`.
    let mut obj = obj;
    let mut bad_stop_in_market = None;
    if matches!(ty.as_str(), "submit_order" | "modify_order")
        && let Some(Value::String(s)) = obj.get("stop_in_market")
        && StopInMarket::parse(s).is_none()
    {
        bad_stop_in_market = Some(s.clone());
        obj.insert("stop_in_market".into(), Value::String("reject".into()));
    }
    // `custody` follows the same rule: an unknown string is `invalid_value`, a non-string is `malformed`.
    let mut bad_custody = None;
    if ty == "submit_order"
        && let Some(Value::String(s)) = obj.get("custody")
        && Custody::parse(s).is_none()
    {
        bad_custody = Some(s.clone());
        obj.insert("custody".into(), Value::String("venue".into()));
    }
    let mut bad_keep_side = false;
    if ty == "keep_side"
        && let Some(Value::String(side)) = obj.get("side")
        && !matches!(side.as_str(), "long" | "short")
    {
        bad_keep_side = true;
        obj.insert("side".into(), Value::String("long".into()));
    }
    let msg: GatewayMessage =
        serde_json::from_value(Value::Object(obj)).map_err(|e| DecodeError {
            command_id: command_id.clone(),
            ..DecodeError::new(ErrorCode::Malformed, format!("invalid {ty}: {e}"))
        })?;
    let valid = match &msg {
        GatewayMessage::SubmitOrder { .. } => validate_submit(&msg),
        GatewayMessage::CancelOrder { .. } | GatewayMessage::ModifyOrder { .. } => {
            validate_cancel_or_modify(&msg)
        }
        GatewayMessage::CancelExternalOrder {
            command_id,
            account,
            order_id,
        } => validate_close_position(&GatewayMessage::ClosePosition {
            expires_at: None,
            command_id: command_id.clone(),
            account: account.clone(),
            position_id: order_id.clone(),
        })
        .map_err(|e| e.replace("position_id", "order_id")),
        GatewayMessage::ClosePosition { .. } => validate_close_position(&msg),
        GatewayMessage::KeepSide {
            command_id,
            account,
            virtual_id,
            ..
        } => validate_close_position(&GatewayMessage::ClosePosition {
            expires_at: None,
            command_id: command_id.clone(),
            account: account.clone(),
            position_id: virtual_id.clone(),
        })
        .map_err(|e| e.replace("position_id", "virtual_id"))
        .and_then(|()| {
            if bad_keep_side {
                Err("side must be long or short".into())
            } else {
                Ok(())
            }
        }),
        GatewayMessage::PanicClose { .. } => validate_panic_close(&msg),
        GatewayMessage::SetAccountSettings { .. } => validate_set_account_settings(&msg),
        GatewayMessage::QueryCommand {
            command_id,
            account,
        } => validate_query_command(command_id, account),
        GatewayMessage::Ping { .. } => Ok(()),
    }
    .and_then(|()| match bad_stop_in_market {
        Some(s) => Err(format!(
            "stop_in_market must be \"reject\" or \"market\", got {s:?}"
        )),
        None => Ok(()),
    })
    .and_then(|()| match bad_custody {
        Some(s) => Err(format!("custody must be \"venue\" or \"local\", got {s:?}")),
        None => Ok(()),
    });
    valid.map_err(|message| DecodeError {
        command_id,
        ..DecodeError::new(ErrorCode::InvalidValue, message)
    })?;
    Ok(msg)
}

/// Decodes one line sent by the engine (used by clients and tests).
pub fn decode_engine(line: &str) -> Result<EngineMessage, DecodeError> {
    let obj = envelope(line)?;
    serde_json::from_value(Value::Object(obj))
        .map_err(|e| DecodeError::new(ErrorCode::Malformed, format!("invalid engine message: {e}")))
}

/// Value rules for `submit_order`: UUID `command_id`, side, order type, positive decimal strings.
fn validate_submit(msg: &GatewayMessage) -> Result<(), String> {
    let GatewayMessage::SubmitOrder {
        command_id,
        side,
        order_type,
        quantity,
        price,
        trigger_price,
        custody,
        ..
    } = msg
    else {
        return Ok(());
    };
    if !is_uuid(command_id) {
        return Err(format!("command_id {command_id:?} is not a UUID"));
    }
    if Side::parse(side).is_none() {
        return Err(format!("side must be \"buy\" or \"sell\", got {side:?}"));
    }
    let Some(order_type) = OrderType::parse(order_type) else {
        return Err(format!(
            "order_type must be \"market\", \"limit\", \"stop\" or \"stop_limit\", got {order_type:?}"
        ));
    };
    if !is_positive_decimal(quantity) {
        return Err(format!(
            "quantity {quantity:?} is not a positive decimal string"
        ));
    }
    order_type.check_fields(price.as_deref(), trigger_price.as_deref())?;
    if *custody == Custody::Local && order_type == OrderType::Market {
        return Err("a market order cannot be held locally".into());
    }
    for (name, value) in [("price", price), ("trigger_price", trigger_price)] {
        if let Some(value) = value
            && !is_positive_decimal(value)
        {
            return Err(format!("{name} {value:?} is not a positive decimal string"));
        }
    }
    Ok(())
}

/// Value rules for `query_command`: order command id (UUID or `<UUID>.m`) and non-empty account.
fn validate_query_command(command_id: &str, account: &str) -> Result<(), String> {
    if !is_order_command_id(command_id) {
        return Err(format!(
            "command_id {command_id:?} is not a UUID (optionally followed by \"{MARKET_ORDER_SUFFIX}\")"
        ));
    }
    if account.is_empty() {
        return Err("account must not be empty".into());
    }
    Ok(())
}

/// Value rules for `close_position`: UUID `command_id`, non-empty `account` and non-blank `position_id`.
fn validate_close_position(msg: &GatewayMessage) -> Result<(), String> {
    let GatewayMessage::ClosePosition {
        command_id,
        account,
        position_id,
        ..
    } = msg
    else {
        return Ok(());
    };
    if !is_uuid(command_id) {
        return Err(format!("command_id {command_id:?} is not a UUID"));
    }
    if account.is_empty() {
        return Err("account must not be empty".into());
    }
    if position_id.trim().is_empty() {
        return Err("position_id must not be blank".into());
    }
    Ok(())
}

/// Value rules for `panic_close`: UUID `command_id`; at least one account, none blank, none repeated.
fn validate_panic_close(msg: &GatewayMessage) -> Result<(), String> {
    let GatewayMessage::PanicClose {
        command_id,
        accounts,
        ..
    } = msg
    else {
        return Ok(());
    };
    if !is_uuid(command_id) {
        return Err(format!("command_id {command_id:?} is not a UUID"));
    }
    if accounts.is_empty() {
        return Err("accounts must list at least one account".into());
    }
    let mut seen = std::collections::HashSet::new();
    for account in accounts {
        if account.trim().is_empty() {
            return Err("accounts must not contain a blank account".into());
        }
        if !seen.insert(account.as_str()) {
            return Err(format!("account {account:?} is listed twice"));
        }
    }
    Ok(())
}

/// Value rules for `cancel_order` and `modify_order`: UUID command and order ids; a modify carries at least one
/// of `quantity`, `price` and `trigger_price`, each a positive decimal string.
fn validate_cancel_or_modify(msg: &GatewayMessage) -> Result<(), String> {
    let (command_id, order_command_id, fields) = match msg {
        GatewayMessage::CancelOrder {
            command_id,
            order_command_id,
            ..
        } => (command_id, order_command_id, None),
        GatewayMessage::ModifyOrder {
            command_id,
            order_command_id,
            quantity,
            price,
            trigger_price,
            ..
        } => (
            command_id,
            order_command_id,
            Some([
                ("quantity", quantity),
                ("price", price),
                ("trigger_price", trigger_price),
            ]),
        ),
        _ => return Ok(()),
    };
    if !is_uuid(command_id) {
        return Err(format!("command_id {command_id:?} is not a UUID"));
    }
    if !is_order_command_id(order_command_id) {
        return Err(format!(
            "order_command_id {order_command_id:?} is not a UUID (optionally followed by \"{MARKET_ORDER_SUFFIX}\")"
        ));
    }
    if let Some(fields) = fields {
        if fields.iter().all(|(_, v)| v.is_none()) {
            return Err("a modify needs at least one of quantity, price and trigger_price".into());
        }
        for (name, value) in fields {
            if let Some(value) = value
                && !is_positive_decimal(value)
            {
                return Err(format!("{name} {value:?} is not a positive decimal string"));
            }
        }
    }
    Ok(())
}

/// `true` for strings like `1`, `0.25`, `100.25` that are strictly greater than zero, with at most
/// [`config::MAX_SCALE`] decimals and 30 digits (see [`config::Dec::parse`]).
pub fn is_positive_decimal(s: &str) -> bool {
    config::Dec::parse(s).is_some_and(|d| !d.is_zero())
}

/// `true` for the `command_id` of an order: a UUID, or a UUID followed by [`MARKET_ORDER_SUFFIX`] (the market
/// order a conversion created). A client-chosen `command_id` is always a plain UUID, so the two never collide.
pub fn is_order_command_id(s: &str) -> bool {
    is_uuid(s.strip_suffix(MARKET_ORDER_SUFFIX).unwrap_or(s))
}

/// `true` for the canonical 8-4-4-4-12 hexadecimal UUID form.
pub fn is_uuid(s: &str) -> bool {
    let parts: Vec<&str> = s.split('-').collect();
    parts.len() == 5
        && [8, 4, 4, 4, 12]
            .iter()
            .zip(&parts)
            .all(|(n, p)| p.len() == *n && p.bytes().all(|b| b.is_ascii_hexdigit()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expires_at_is_optional_and_only_an_unsigned_integer_is_read() {
        const ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b01";
        let commands = [
            format!(
                r#""type":"submit_order","command_id":"{ID}","account":"SIM-001","symbol":"SYN","side":"buy","order_type":"market","quantity":"1","stop_in_market":"reject""#
            ),
            format!(
                r#""type":"modify_order","command_id":"{ID}","account":"SIM-001","order_command_id":"{ID}","quantity":"1","stop_in_market":"reject""#
            ),
            format!(
                r#""type":"close_position","command_id":"{ID}","account":"SIM-001","position_id":"P-1""#
            ),
            format!(
                r#""type":"keep_side","command_id":"{ID}","account":"SIM-001","virtual_id":"virtual-SYN","side":"long""#
            ),
            format!(r#""type":"panic_close","command_id":"{ID}","accounts":["SIM-001"]"#),
            format!(
                r#""type":"set_account_settings","command_id":"{ID}","account":"SIM-001","settings":{{"warnings_confirm":"off"}}"#
            ),
        ];
        for body in commands {
            let without = format!(r#"{{"v":1,{body}}}"#);
            let msg = decode_gateway(&without).unwrap();
            // A message without it is written without it.
            let written = encode_gateway(&msg).unwrap();
            assert!(!written.contains("expires_at"), "{written}");

            let with = format!(r#"{{"v":1,{body},"expires_at":18446744073709551615}}"#);
            let msg = decode_gateway(&with).unwrap();
            let written = encode_gateway(&msg).unwrap();
            assert!(
                written.contains(r#""expires_at":18446744073709551615"#),
                "{written}"
            );

            for bad in ["null", "-1", "1.5", "\"5\""] {
                let line = format!(r#"{{"v":1,{body},"expires_at":{bad}}}"#);
                let err = decode_gateway(&line).expect_err(&line);
                assert_eq!(err.code, ErrorCode::Malformed, "{line}");
                assert_eq!(err.command_id.as_deref(), Some(ID), "{line}");
            }
        }
    }

    const ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b6a";

    #[test]
    fn account_link_round_trips_with_its_exact_wire_form() {
        for (state, wire) in [
            (LinkState::Current, "current"),
            (LinkState::CatchingUp, "catching_up"),
            (LinkState::Incomplete, "incomplete"),
        ] {
            let message = EngineMessage::AccountLink {
                account: "CT-1".into(),
                state,
                connected: true,
                ts_event: 7,
            };
            let line = encode_engine(&message).unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&line).unwrap(),
                serde_json::json!({"v":1,"type":"account_link","account":"CT-1","state":wire,
                    "connected":true,"ts_event":7})
            );
            assert_eq!(decode_engine(&line).unwrap(), message);
        }
    }

    #[test]
    fn external_cancel_decodes_nautilus_id_and_validates_values() {
        let line = format!(
            r#"{{"v":1,"type":"cancel_external_order","command_id":"{ID}","account":"SIM-001","order_id":"venue-order-42"}}"#
        );
        assert!(decode_gateway(&line).is_ok());
        assert_eq!(
            decode_gateway(&line.replace("venue-order-42", " "))
                .unwrap_err()
                .code,
            ErrorCode::InvalidValue
        );
    }

    fn submit() -> GatewayMessage {
        GatewayMessage::SubmitOrder {
            expires_at: None,
            command_id: ID.into(),
            account: "SIM-001".into(),
            symbol: "SYN".into(),
            side: "buy".into(),
            order_type: "limit".into(),
            quantity: "1".into(),
            price: Some("99.75".into()),
            trigger_price: None,
            stop_in_market: StopInMarket::Reject,
            custody: Custody::Venue,
        }
    }

    const ORDER: &str = "1f2e3d4c-5b6a-4c7d-8e9f-0a1b2c3d4e5f";

    fn cancel() -> GatewayMessage {
        GatewayMessage::CancelOrder {
            command_id: ID.into(),
            account: "SIM-001".into(),
            order_command_id: ORDER.into(),
        }
    }

    fn modify(
        quantity: Option<&str>,
        price: Option<&str>,
        trigger_price: Option<&str>,
    ) -> GatewayMessage {
        GatewayMessage::ModifyOrder {
            expires_at: None,
            command_id: ID.into(),
            account: "SIM-001".into(),
            order_command_id: ORDER.into(),
            quantity: quantity.map(Into::into),
            price: price.map(Into::into),
            trigger_price: trigger_price.map(Into::into),
            stop_in_market: StopInMarket::Market,
        }
    }

    fn typed(order_type: &str, price: Option<&str>, trigger: Option<&str>) -> String {
        let msg = GatewayMessage::SubmitOrder {
            expires_at: None,
            command_id: ID.into(),
            account: "SIM-001".into(),
            symbol: "SYN".into(),
            side: "buy".into(),
            order_type: order_type.into(),
            quantity: "1".into(),
            price: price.map(Into::into),
            trigger_price: trigger.map(Into::into),
            stop_in_market: StopInMarket::Reject,
            custody: Custody::Venue,
        };
        encode_gateway(&msg).unwrap()
    }

    #[test]
    fn gateway_round_trip_carries_v_and_type_first() {
        for msg in [
            submit(),
            cancel(),
            modify(Some("5"), Some("99.50"), None),
            GatewayMessage::Ping { nonce: 7 },
        ] {
            let line = encode_gateway(&msg).unwrap();
            assert!(line.starts_with("{\"v\":1,\"type\":\""), "{line}");
            assert!(!line.contains('\n'));
            assert_eq!(decode_gateway(&line).unwrap(), msg);
        }
    }

    fn account_info(id: &str, oms: &str) -> AccountInfo {
        AccountInfo {
            account: id.into(),
            adapter: "sim".into(),
            broker: "TickBrew".into(),
            environment: "sim".into(),
            number: id.into(),
            oms: oms.into(),
            currency: "USD".into(),
        }
    }

    fn instrument_info(symbol: &str) -> InstrumentInfo {
        InstrumentInfo {
            symbol: symbol.into(),
            kind: "cfd".into(),
            tick_size: "0.25".into(),
            price_precision: 2,
            size_increment: "1".into(),
            size_precision: 0,
            quote_currency: "USD".into(),
            lot_size: None,
            description: None,
            attributes: Default::default(),
            accounts: vec!["SIM-001".into(), "SIM-002".into()],
        }
    }

    #[test]
    fn name_parts_wire_shapes_match_the_contract() {
        // hello: every account carries its name parts; an instrument carries its kind and the accounts that trade it.
        let hello = EngineMessage::Hello {
            engine: "tickbrew-engine".into(),
            version: "0.2.0".into(),
            nautilus: "0.69.0".into(),
            run_id: ID.into(),
            accounts: vec![account_info("SIM-001", "netting")],
            instruments: vec![instrument_info("SYN")],
            outlives: None,
            started_at: None,
            config_digest: None,
        };
        let value: Value = serde_json::from_str(&encode_engine(&hello).unwrap()).unwrap();
        assert_eq!(
            value["accounts"][0],
            serde_json::json!({"account":"SIM-001","adapter":"sim","broker":"TickBrew","environment":"sim",
                "number":"SIM-001","oms":"netting","currency":"USD"})
        );
        assert_eq!(
            value["instruments"][0],
            serde_json::json!({"symbol":"SYN","kind":"cfd","tick_size":"0.25","price_precision":2,
                "size_increment":"1","size_precision":0,"quote_currency":"USD","accounts":["SIM-001","SIM-002"]}),
            "description and attributes are omitted when the adapter reports none"
        );
        // account_update: one account and the instruments it trades.
        let update = EngineMessage::AccountUpdate {
            account: AccountInfo {
                adapter: "cTrader".into(),
                broker: "Fusion Markets".into(),
                environment: "demo".into(),
                number: "10161651".into(),
                ..account_info("CT-1", "hedging")
            },
            instruments: vec![InstrumentInfo {
                symbol: "EURUSD".into(),
                description: Some("Euro vs US Dollar".into()),
                attributes: [
                    ("asset_class".to_owned(), "Forex".to_owned()),
                    ("category".to_owned(), "Majors".to_owned()),
                ]
                .into(),
                accounts: vec!["CT-1".into()],
                ..instrument_info("EURUSD")
            }],
        };
        let line = encode_engine(&update).unwrap();
        assert!(line.starts_with(r#"{"v":1,"type":"account_update","account":{"account":"CT-1""#));
        let value: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(value["account"]["broker"], "Fusion Markets");
        assert_eq!(value["instruments"][0]["description"], "Euro vs US Dollar");
        assert_eq!(
            value["instruments"][0]["attributes"],
            serde_json::json!({"asset_class":"Forex","category":"Majors"})
        );
        assert_eq!(decode_engine(&line).unwrap(), update);
        // account_balance: NautilusTrader's total in the base currency, a decimal string.
        let balance = EngineMessage::AccountBalance {
            account: "SIM-001".into(),
            currency: "USD".into(),
            balance: "1000000.00".into(),
            ts_event: 5,
        };
        assert_eq!(
            encode_engine(&balance).unwrap(),
            r#"{"v":1,"type":"account_balance","account":"SIM-001","currency":"USD","balance":"1000000.00","ts_event":5}"#
        );
        // quote: the account is omitted for the shared simulated series.
        let quote = |account: Option<&str>| EngineMessage::Quote {
            account: account.map(str::to_owned),
            symbol: "SYN".into(),
            bid: "1".into(),
            ask: "2".into(),
            bid_size: Some("1".into()),
            ask_size: Some("1".into()),
            ts_event: 1,
            ts_init: Some(2),
        };
        assert!(!encode_engine(&quote(None)).unwrap().contains("account"));
        assert!(
            encode_engine(&quote(Some("CT-1")))
                .unwrap()
                .contains(r#""account":"CT-1""#)
        );
    }

    #[test]
    fn a_quote_carries_ts_init_and_sizes_only_when_the_source_has_them() {
        // A source with sizes (simulated): every field, in this order.
        let sim = EngineMessage::Quote {
            account: None,
            symbol: "SYN".into(),
            bid: "100.00".into(),
            ask: "100.25".into(),
            bid_size: Some("10".into()),
            ask_size: Some("10".into()),
            ts_event: 5,
            ts_init: Some(5),
        };
        let line = encode_engine(&sim).unwrap();
        assert_eq!(
            line,
            r#"{"v":1,"type":"quote","symbol":"SYN","bid":"100.00","ask":"100.25","bid_size":"10","ask_size":"10","ts_event":5,"ts_init":5}"#
        );
        assert_eq!(decode_engine(&line).unwrap(), sim);
        // A source without sizes (cTrader): the size fields are absent, not zero or null.
        let ct = EngineMessage::Quote {
            account: Some("CT-1".into()),
            symbol: "EURUSD".into(),
            bid: "1.08000".into(),
            ask: "1.08010".into(),
            bid_size: None,
            ask_size: None,
            ts_event: 7,
            ts_init: Some(9),
        };
        let line = encode_engine(&ct).unwrap();
        assert_eq!(
            line,
            r#"{"v":1,"type":"quote","symbol":"EURUSD","account":"CT-1","bid":"1.08000","ask":"1.08010","ts_event":7,"ts_init":9}"#
        );
        assert_eq!(decode_engine(&line).unwrap(), ct);
        // An engine that predates `ts_init` and sizes-as-optional still decodes; `ts_init` stays absent.
        let old = r#"{"v":1,"type":"quote","symbol":"SYN","bid":"1","ask":"2","bid_size":"3","ask_size":"4","ts_event":6}"#;
        assert_eq!(
            decode_engine(old).unwrap(),
            EngineMessage::Quote {
                account: None,
                symbol: "SYN".into(),
                bid: "1".into(),
                ask: "2".into(),
                bid_size: Some("3".into()),
                ask_size: Some("4".into()),
                ts_event: 6,
                ts_init: None,
            }
        );
    }

    #[test]
    fn engine_round_trip_for_every_message() {
        let msgs = vec![
            EngineMessage::Hello {
                engine: "tickbrew-engine".into(),
                version: "0.1.0".into(),
                nautilus: "0.69.0".into(),
                run_id: ID.into(),
                accounts: vec![
                    account_info("SIM-001", "netting"),
                    account_info("SIM-002", "hedging"),
                ],
                instruments: vec![instrument_info("SYN")],
                outlives: None,
                started_at: None,
                config_digest: None,
            },
            EngineMessage::ReplayDone,
            EngineMessage::AccountUpdate {
                account: account_info("CT-1", "hedging"),
                instruments: vec![InstrumentInfo {
                    description: Some("Euro vs US Dollar".into()),
                    attributes: [("asset_class".to_owned(), "Forex".to_owned())].into(),
                    ..instrument_info("EURUSD")
                }],
            },
            EngineMessage::AccountBalance {
                account: "SIM-001".into(),
                currency: "USD".into(),
                balance: "1000000.00".into(),
                ts_event: 1_765_000_000_000_000_000,
            },
            EngineMessage::Quote {
                account: Some("CT-1".into()),
                symbol: "EURUSD".into(),
                bid: "1.08000".into(),
                ask: "1.08010".into(),
                bid_size: None,
                ask_size: None,
                ts_event: 1_765_000_000_000_000_000,
                ts_init: Some(1_765_000_000_000_000_500),
            },
            EngineMessage::Quote {
                account: None,
                symbol: "SYN".into(),
                bid: "100.00".into(),
                ask: "100.25".into(),
                bid_size: Some("10".into()),
                ask_size: Some("10".into()),
                ts_event: 1_765_000_000_000_000_000,
                ts_init: Some(1_765_000_000_000_000_000),
            },
            EngineMessage::CommandReceived {
                command_id: ID.into(),
                client_order_id: "O-1".into(),
                duplicate: false,
            },
            EngineMessage::OrderEvent {
                closes_position: None,
                event: OrderEventKind::Filled,
                status: OrderStatus::Filled,
                command_id: ID.into(),
                cause_command_id: None,
                account: "SIM-001".into(),
                symbol: "SYN".into(),
                client_order_id: "O-1".into(),
                venue_order_id: Some("SIM1-1".into()),
                last_px: Some("99.75".into()),
                last_qty: Some("1".into()),
                trade_id: Some("SIM1-1-1".into()),
                position_id: Some("SYN.SIM1-TICKBREW-001".into()),
                filled_qty: Some("1".into()),
                leaves_qty: Some("0".into()),
                avg_px: Some("99.75".into()),
                quantity: None,
                price: None,
                trigger_price: None,
                reason: None,
                ts_event: 1_765_000_000_250_000_000,
                ts_init: 1_765_000_000_250_000_000,
                custody: Custody::Venue,
            },
            EngineMessage::OrderEvent {
                closes_position: None,
                event: OrderEventKind::Denied,
                status: OrderStatus::Denied,
                command_id: ID.into(),
                cause_command_id: None,
                account: "SIM-001".into(),
                symbol: "SYN".into(),
                client_order_id: "O-2".into(),
                venue_order_id: None,
                last_px: None,
                last_qty: None,
                trade_id: None,
                position_id: None,
                filled_qty: None,
                leaves_qty: None,
                avg_px: None,
                quantity: None,
                price: None,
                trigger_price: None,
                reason: Some("some reason".into()),
                ts_event: 1,
                ts_init: 2,
                custody: Custody::Venue,
            },
            EngineMessage::Error {
                command_id: Some(ID.into()),
                code: ErrorCode::UnknownAccount,
                message: "m".into(),
            },
            EngineMessage::Error {
                command_id: None,
                code: ErrorCode::Busy,
                message: "m".into(),
            },
            EngineMessage::PositionEvent {
                virtual_id: None,
                event: PositionEventKind::Closed,
                account: "SIM-001".into(),
                symbol: "SYN".into(),
                position_id: "SYN.SIM1-TICKBREW-001".into(),
                owner: Owner::Tickbrew,
                side: PositionSide::Flat,
                quantity: "0".into(),
                avg_px_open: "99.75".into(),
                venue_avg_px_open: None,
                avg_px_close: Some("100.25".into()),
                realized_pnl: "2.00".into(),
                currency: "USD".into(),
                ts_opened: 1_765_000_000_250_000_000,
                ts_closed: Some(1_765_000_001_250_000_000),
                ts_event: 1_765_000_001_250_000_000,
                ts_init: 1_765_000_001_250_000_000,
            },
            EngineMessage::Pong { nonce: 7 },
        ];
        for msg in msgs {
            let line = encode_engine(&msg).unwrap();
            assert_eq!(decode_engine(&line).unwrap(), msg, "{line}");
        }
    }

    #[test]
    fn order_event_wire_shape_matches_the_contract() {
        let msg = EngineMessage::OrderEvent {
            closes_position: None,
            event: OrderEventKind::Accepted,
            status: OrderStatus::Accepted,
            command_id: ID.into(),
            cause_command_id: None,
            account: "SIM-001".into(),
            symbol: "SYN".into(),
            client_order_id: "O-1".into(),
            venue_order_id: Some("V-1".into()),
            last_px: None,
            last_qty: None,
            trade_id: None,
            position_id: None,
            filled_qty: None,
            leaves_qty: None,
            avg_px: None,
            quantity: None,
            price: None,
            trigger_price: None,
            reason: None,
            ts_event: 5,
            ts_init: 6,
            custody: Custody::Venue,
        };
        let v: Value = serde_json::from_str(&encode_engine(&msg).unwrap()).unwrap();
        assert_eq!(v["v"], 1);
        assert_eq!(v["type"], "order_event");
        assert_eq!(v["event"], "accepted");
        assert_eq!(v["status"], "accepted");
        assert_eq!(v["reason"], Value::Null);
        assert!(v.get("last_px").is_none() && v.get("last_qty").is_none());
        for key in [
            "trade_id",
            "position_id",
            "filled_qty",
            "leaves_qty",
            "avg_px",
        ] {
            assert!(v.get(key).is_none(), "{key} only appears once known");
        }
        assert_eq!(v["ts_event"], 5);
    }

    #[test]
    fn wrong_version_is_unsupported_version_and_closes() {
        for line in [
            r#"{"v":0,"type":"ping","nonce":1}"#,
            r#"{"v":"1","type":"ping","nonce":1}"#,
        ] {
            let err = decode_gateway(line).unwrap_err();
            assert_eq!(err.code, ErrorCode::UnsupportedVersion, "{line}");
            assert!(err.closes_connection());
        }
        assert_eq!(
            decode_gateway(r#"{"type":"ping","nonce":1}"#)
                .unwrap_err()
                .code,
            ErrorCode::Malformed
        );
    }

    #[test]
    fn malformed_input_is_rejected() {
        for line in [
            "",
            "not json",
            "[]",
            "42",
            r#"{"v":1}"#,
            r#"{"v":1,"type":"ping"}"#,
            r#"{"v":1,"type":7}"#,
        ] {
            let err = decode_gateway(line).unwrap_err();
            assert_eq!(err.code, ErrorCode::Malformed, "{line}");
            assert!(!err.closes_connection());
        }
    }

    #[test]
    fn unknown_type_keeps_the_command_id() {
        let err = decode_gateway(&format!(
            r#"{{"v":1,"type":"flatten_all","command_id":"{ID}"}}"#
        ))
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::UnknownType);
        assert_eq!(err.command_id.as_deref(), Some(ID));
    }

    #[test]
    fn close_position_decodes_and_round_trips() {
        let line = format!(
            r#"{{"v":1,"type":"close_position","command_id":"{ID}","account":"CT-1","position_id":"55709243"}}"#
        );
        let msg = decode_gateway(&line).unwrap();
        assert_eq!(
            msg,
            GatewayMessage::ClosePosition {
                expires_at: None,
                command_id: ID.into(),
                account: "CT-1".into(),
                position_id: "55709243".into(),
            }
        );
        assert_eq!(encode_gateway(&msg).unwrap(), line);
        let err = decode_gateway(&format!(
            r#"{{"v":1,"type":"close_position","command_id":"{ID}","account":"CT-1"}}"#
        ))
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::Malformed);
        let err = decode_gateway(&format!(
            r#"{{"v":1,"type":"close_position","command_id":"{ID}","account":"CT-1","position_id":""}}"#
        ))
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidValue);
    }

    #[test]
    fn close_position_rejects_blank_position_ids() {
        for position_id in ["", "   ", "\t\n", "\u{2003}"] {
            let line = encode_gateway(&GatewayMessage::ClosePosition {
                expires_at: None,
                command_id: ID.into(),
                account: "CT-1".into(),
                position_id: position_id.into(),
            })
            .unwrap();
            let err = decode_gateway(&line).unwrap_err();
            assert_eq!(err.code, ErrorCode::InvalidValue, "{line}");
            assert_eq!(err.command_id.as_deref(), Some(ID));
            assert!(!err.closes_connection());
        }
    }

    fn clx_action(target: ClxTarget, id: &str) -> ClxAction {
        ClxAction {
            account: "CT-1".into(),
            target,
            target_id: id.into(),
            symbol: "SYN".into(),
            child_command_id: format!("{ID}.1"),
            order_command_id: None,
        }
    }

    #[test]
    fn a_large_clx_plan_and_summary_are_split_into_lines_that_fit_and_nothing_is_dropped() {
        let actions: Vec<ClxAction> = (0..1000)
            .map(|n| clx_action(ClxTarget::Order, &format!("O-20261219-{n:06}")))
            .collect();
        let plans = clx_plan_lines(ID, actions.clone());
        assert!(plans.len() > 1, "{} lines", plans.len());
        let mut back = Vec::new();
        for plan in &plans {
            let line = encode_engine(plan).expect("every plan line fits");
            assert!(line.len() <= MAX_LINE_BYTES);
            let EngineMessage::ClxPlan { actions, .. } = decode_engine(&line).unwrap() else {
                panic!("a plan");
            };
            back.extend(actions);
        }
        assert_eq!(back, actions);
        let results: Vec<ClxResult> = actions
            .into_iter()
            .map(|action| ClxResult {
                action,
                outcome: ClxOutcome::Canceled,
                reason: Some("because".into()),
            })
            .collect();
        let summaries = clx_summary_lines(ID, results.clone());
        assert!(summaries.len() > 1);
        let mut back = Vec::new();
        for (i, summary) in summaries.iter().enumerate() {
            let line = encode_engine(summary).expect("every summary line fits");
            assert!(line.len() <= MAX_LINE_BYTES);
            let EngineMessage::ClxSummary { results, last, .. } = decode_engine(&line).unwrap()
            else {
                panic!("a summary");
            };
            assert_eq!(
                last,
                i + 1 == summaries.len(),
                "only the final line is last"
            );
            back.extend(results);
        }
        assert_eq!(back, results);
    }

    #[test]
    fn a_small_or_empty_clx_message_is_one_line_and_a_summary_without_last_reads_as_last() {
        assert_eq!(clx_plan_lines(ID, Vec::new()).len(), 1);
        let one = clx_summary_lines(ID, Vec::new());
        assert_eq!(one.len(), 1);
        assert!(matches!(
            &one[0],
            EngineMessage::ClxSummary { last: true, .. }
        ));
        let EngineMessage::ClxSummary { last, .. } = decode_engine(&format!(
            r#"{{"v":1,"type":"clx_summary","command_id":"{ID}","results":[]}}"#
        ))
        .unwrap() else {
            panic!("a summary");
        };
        assert!(last);
    }

    #[test]
    fn clx_incomplete_accounts_are_only_on_the_final_chunk_and_frames_fit() {
        let accounts = vec![IncompleteAccount {
            account: "CT-1".into(),
            reason: "reconciliation incomplete".into(),
        }];
        let results: Vec<_> = (0..1000)
            .map(|n| ClxResult {
                action: clx_action(ClxTarget::Order, &format!("order-{n}")),
                outcome: ClxOutcome::Canceled,
                reason: None,
            })
            .collect();
        let lines = clx_summary_with_incomplete(ID, results.clone(), accounts.clone());
        assert!(lines.len() > 1);
        let mut recovered = Vec::new();
        for (i, line) in lines.iter().enumerate() {
            let encoded = encode_engine(line).unwrap();
            assert!(encoded.len() <= MAX_LINE_BYTES);
            let EngineMessage::ClxSummary {
                results,
                last,
                incomplete_accounts,
                ..
            } = decode_engine(&encoded).unwrap()
            else {
                panic!("summary")
            };
            assert_eq!(last, i + 1 == lines.len());
            assert_eq!(
                incomplete_accounts,
                if last { accounts.clone() } else { vec![] }
            );
            recovered.extend(results);
        }
        assert_eq!(recovered, results);
    }

    #[test]
    fn clx_summary_preserves_incomplete_accounts() {
        let wire = format!(
            r#"{{"v":1,"type":"clx_summary","command_id":"{ID}","results":[],"last":true,"incomplete_accounts":[{{"account":"CT-1","reason":"catching up after a lost link"}}]}}"#
        );
        let decoded = decode_engine(&wire).unwrap();
        let value: serde_json::Value = serde_json::from_str(&encode(&decoded).unwrap()).unwrap();
        assert_eq!(value["incomplete_accounts"][0]["account"], "CT-1");
        assert_eq!(
            value["incomplete_accounts"][0]["reason"],
            "catching up after a lost link"
        );
    }

    #[test]
    fn panic_close_decodes_and_round_trips() {
        let line = format!(
            r#"{{"v":1,"type":"panic_close","command_id":"{ID}","accounts":["CT-1","SIM-001"]}}"#
        );
        let msg = decode_gateway(&line).unwrap();
        assert_eq!(
            msg,
            GatewayMessage::PanicClose {
                expires_at: None,
                command_id: ID.into(),
                accounts: vec!["CT-1".into(), "SIM-001".into()],
            }
        );
        assert_eq!(encode_gateway(&msg).unwrap(), line);
    }

    #[test]
    fn panic_close_refuses_an_empty_blank_or_repeated_account_list_and_a_missing_one() {
        for accounts in [r#"[]"#, r#"[""]"#, r#"["CT-1","  "]"#, r#"["CT-1","CT-1"]"#] {
            let err = decode_gateway(&format!(
                r#"{{"v":1,"type":"panic_close","command_id":"{ID}","accounts":{accounts}}}"#
            ))
            .unwrap_err();
            assert_eq!(err.code, ErrorCode::InvalidValue, "{accounts}");
            assert_eq!(err.command_id.as_deref(), Some(ID));
            assert!(!err.closes_connection());
        }
        let err = decode_gateway(&format!(
            r#"{{"v":1,"type":"panic_close","command_id":"{ID}"}}"#
        ))
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::Malformed);
        let err = decode_gateway(
            r#"{"v":1,"type":"panic_close","command_id":"nope","accounts":["CT-1"]}"#,
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidValue);
    }

    #[test]
    fn clx_plan_and_summary_round_trip() {
        let plan = EngineMessage::ClxPlan {
            command_id: ID.into(),
            actions: vec![
                ClxAction {
                    order_command_id: Some(format!("{ID}-o")),
                    ..clx_action(ClxTarget::Order, "O-20261219-000001")
                },
                clx_action(ClxTarget::Position, "55709243"),
            ],
        };
        let line = encode_engine(&plan).unwrap();
        assert!(
            line.starts_with(r#"{"v":1,"type":"clx_plan","command_id":""#),
            "{line}"
        );
        assert!(line.contains(r#""target":"order""#) && line.contains(r#""target":"position""#));
        assert_eq!(decode_engine(&line).unwrap(), plan);
        let summary = EngineMessage::ClxSummary {
            incomplete_accounts: Vec::new(),
            last: true,
            command_id: ID.into(),
            results: vec![
                ClxResult {
                    action: clx_action(ClxTarget::Order, "O-1"),
                    outcome: ClxOutcome::Rejected,
                    reason: Some("2: ORDER_NOT_FOUND".into()),
                },
                ClxResult {
                    action: clx_action(ClxTarget::Position, "7"),
                    outcome: ClxOutcome::NotClosed,
                    reason: None,
                },
            ],
        };
        let line = encode_engine(&summary).unwrap();
        assert!(line.contains(r#""type":"clx_summary""#), "{line}");
        assert!(
            line.contains(r#""outcome":"rejected""#) && line.contains(r#""outcome":"not_closed""#)
        );
        assert_eq!(decode_engine(&line).unwrap(), summary);
        for outcome in [
            ClxOutcome::Canceled,
            ClxOutcome::Closed,
            ClxOutcome::Filled,
            ClxOutcome::Unknown,
        ] {
            let json = serde_json::to_string(&outcome).unwrap();
            assert_eq!(serde_json::from_str::<ClxOutcome>(&json).unwrap(), outcome);
        }
    }

    #[test]
    fn clx_left_outcomes_roundtrip() {
        for value in ["left_external", "left_unknown_owner"] {
            let json = format!("\"{value}\"");
            let outcome: ClxOutcome = serde_json::from_str(&json).unwrap();
            assert_eq!(serde_json::to_string(&outcome).unwrap(), json);
        }
    }

    #[test]
    fn invalid_values_are_invalid_value_with_command_id() {
        let base = encode_gateway(&submit()).unwrap();
        for (from, to) in [
            ("\"buy\"", "\"hold\""),
            ("\"limit\"", "\"iceberg\""),
            ("\"1\"", "\"0\""),
            ("\"1\"", "\"-1\""),
            ("\"99.75\"", "\"99.\""),
            ("\"99.75\"", "\"abc\""),
            (ID, "not-a-uuid"),
        ] {
            let line = base.replace(from, to);
            let err = decode_gateway(&line).unwrap_err();
            assert_eq!(err.code, ErrorCode::InvalidValue, "{line}");
        }
        let line = base.replace("\"99.75\"", "\"abc\"");
        assert_eq!(
            decode_gateway(&line).unwrap_err().command_id.as_deref(),
            Some(ID)
        );
    }

    #[test]
    fn json_numbers_are_not_accepted_as_decimals() {
        let line = format!(
            r#"{{"v":1,"type":"submit_order","command_id":"{ID}","account":"SIM-001","symbol":"SYN","side":"buy","order_type":"limit","quantity":1,"price":99.75}}"#
        );
        assert_eq!(
            decode_gateway(&line).unwrap_err().code,
            ErrorCode::Malformed
        );
    }

    #[test]
    fn line_limit_is_enforced_both_ways() {
        let big = GatewayMessage::SubmitOrder {
            expires_at: None,
            command_id: ID.into(),
            account: "A".repeat(MAX_LINE_BYTES),
            symbol: "SYN".into(),
            side: "buy".into(),
            order_type: "limit".into(),
            quantity: "1".into(),
            price: Some("1".into()),
            trigger_price: None,
            stop_in_market: StopInMarket::Reject,
            custody: Custody::Venue,
        };
        assert!(encode_gateway(&big).is_err());
        let long = format!(
            "{{\"v\":1,\"type\":\"ping\",\"nonce\":1,\"pad\":\"{}\"}}",
            "x".repeat(MAX_LINE_BYTES)
        );
        assert_eq!(
            decode_gateway(&long).unwrap_err().code,
            ErrorCode::Malformed
        );
        // Exactly at the limit decodes.
        let head = "{\"v\":1,\"type\":\"ping\",\"nonce\":1,\"pad\":\"";
        let pad = "x".repeat(MAX_LINE_BYTES - head.len() - 2);
        let exact = format!("{head}{pad}\"}}");
        assert_eq!(exact.len(), MAX_LINE_BYTES);
        assert!(decode_gateway(&exact).is_ok());
        // The terminator does not count towards the limit.
        assert!(decode_gateway(&format!("{exact}\n")).is_ok());
        assert!(decode_gateway(&format!("{exact}\r\n")).is_ok());
        assert_eq!(
            decode_gateway(&format!("{exact} \n")).unwrap_err().code,
            ErrorCode::Malformed
        );
    }

    #[test]
    fn decimal_helper_rules() {
        for ok in ["1", "0.25", "100.25", "0.0001", "10"] {
            assert!(is_positive_decimal(ok), "{ok}");
        }
        for bad in [
            "",
            "0",
            "0.00",
            ".5",
            "1.",
            "-1",
            "1e3",
            "1,5",
            " 1",
            "+1",
            "0.0000000001",
            "1234567890123456789012345678901",
        ] {
            assert!(!is_positive_decimal(bad), "{bad}");
        }
    }

    #[test]
    fn an_over_long_decimal_is_invalid_value() {
        let line = encode_gateway(&submit())
            .unwrap()
            .replace("\"99.75\"", "\"99.7500000001\"");
        assert_eq!(
            decode_gateway(&line).unwrap_err().code,
            ErrorCode::InvalidValue
        );
    }

    #[test]
    fn decode_tolerates_a_trailing_newline() {
        assert!(decode_gateway("{\"v\":1,\"type\":\"ping\",\"nonce\":1}\r\n").is_ok());
    }

    #[test]
    fn order_types_follow_the_field_presence_table() {
        for (ty, price, trigger) in [
            ("market", None, None),
            ("limit", Some("99.75"), None),
            ("stop", None, Some("100.75")),
            ("stop_limit", Some("101.00"), Some("100.75")),
        ] {
            let line = typed(ty, price, trigger);
            let GatewayMessage::SubmitOrder {
                order_type,
                price: p,
                trigger_price: t,
                ..
            } = decode_gateway(&line).unwrap_or_else(|e| panic!("{ty}: {e}"))
            else {
                unreachable!()
            };
            assert_eq!(
                (order_type.as_str(), p.as_deref(), t.as_deref()),
                (ty, price, trigger)
            );
        }
        for (ty, price, trigger) in [
            ("market", Some("99.75"), None),
            ("market", None, Some("100.75")),
            ("limit", None, None),
            ("limit", Some("99.75"), Some("100.75")),
            ("limit", None, Some("100.75")),
            ("stop", None, None),
            ("stop", Some("99.75"), Some("100.75")),
            ("stop", Some("99.75"), None),
            ("stop_limit", Some("101.00"), None),
            ("stop_limit", None, Some("100.75")),
            ("stop_limit", None, None),
        ] {
            let err = decode_gateway(&typed(ty, price, trigger)).unwrap_err();
            assert_eq!(
                err.code,
                ErrorCode::InvalidValue,
                "{ty} {price:?} {trigger:?}"
            );
            assert_eq!(err.command_id.as_deref(), Some(ID));
        }
    }

    #[test]
    fn a_trigger_price_must_be_a_positive_decimal_string() {
        for bad in ["0", "-1", "abc", "100.", "0.0000000001"] {
            let err = decode_gateway(&typed("stop", None, Some(bad))).unwrap_err();
            assert_eq!(err.code, ErrorCode::InvalidValue, "{bad}");
        }
    }

    #[test]
    fn absent_prices_are_not_serialized_and_null_counts_as_absent() {
        let line = typed("market", None, None);
        let v: Value = serde_json::from_str(&line).unwrap();
        assert!(v.get("price").is_none() && v.get("trigger_price").is_none());
        let with_nulls = line.replace(
            "\"quantity\":\"1\"",
            "\"quantity\":\"1\",\"price\":null,\"trigger_price\":null",
        );
        assert!(decode_gateway(&with_nulls).is_ok(), "{with_nulls}");
    }

    #[test]
    fn partially_filled_and_triggered_are_wire_names() {
        let line = r#"{"v":1,"type":"order_event","event":"partially_filled","status":"partially_filled","command_id":"0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b6a","account":"SIM-001","symbol":"SYN","client_order_id":"O-1","last_px":"99.75","last_qty":"4","trade_id":"T-1","position_id":"P-1","filled_qty":"4","leaves_qty":"6","avg_px":"99.75","reason":null,"ts_event":1,"ts_init":2}"#;
        let EngineMessage::OrderEvent {
            event,
            status,
            leaves_qty,
            ..
        } = decode_engine(line).unwrap()
        else {
            panic!("not an order event");
        };
        assert_eq!(
            (event, status, leaves_qty.as_deref()),
            (
                OrderEventKind::PartiallyFilled,
                OrderStatus::PartiallyFilled,
                Some("6")
            )
        );
        let triggered = r#"{"v":1,"type":"order_event","event":"triggered","status":"triggered","command_id":"c","account":"A","symbol":"S","client_order_id":"O","reason":null,"ts_event":1,"ts_init":2}"#;
        assert!(matches!(
            decode_engine(triggered).unwrap(),
            EngineMessage::OrderEvent {
                event: OrderEventKind::Triggered,
                status: OrderStatus::Triggered,
                ..
            }
        ));
    }

    #[test]
    fn cancel_and_modify_follow_their_value_rules() {
        // Absent fields are not serialized; null counts as absent.
        let line = encode_gateway(&modify(None, Some("99.50"), None)).unwrap();
        let v: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(v["type"], "modify_order");
        assert!(v.get("quantity").is_none() && v.get("trigger_price").is_none());
        let with_nulls = line.replace(
            "\"price\":\"99.50\"",
            "\"price\":\"99.50\",\"quantity\":null,\"trigger_price\":null",
        );
        assert_eq!(
            decode_gateway(&with_nulls).unwrap(),
            modify(None, Some("99.50"), None)
        );
        for bad in [
            encode_gateway(&modify(None, None, None)).unwrap(),
            encode_gateway(&modify(Some("0"), None, None)).unwrap(),
            encode_gateway(&modify(None, Some("abc"), None)).unwrap(),
            encode_gateway(&modify(None, None, Some("-1"))).unwrap(),
            encode_gateway(&cancel()).unwrap().replace(ID, "not-a-uuid"),
            encode_gateway(&cancel()).unwrap().replace(ORDER, "nope"),
            encode_gateway(&modify(Some("1"), None, None))
                .unwrap()
                .replace(ORDER, "nope"),
        ] {
            let err = decode_gateway(&bad).unwrap_err();
            assert_eq!(err.code, ErrorCode::InvalidValue, "{bad}");
        }
        // The `command_id` survives a refusal.
        let err = decode_gateway(&encode_gateway(&modify(None, None, None)).unwrap()).unwrap_err();
        assert_eq!(err.command_id.as_deref(), Some(ID));
    }

    #[test]
    fn the_new_order_events_and_error_codes_are_wire_names() {
        let line = r#"{"v":1,"type":"order_event","event":"updated","status":"accepted","command_id":"c","cause_command_id":"m","account":"A","symbol":"S","client_order_id":"O","quantity":"5","price":"99.50","reason":null,"ts_event":1,"ts_init":2}"#;
        let EngineMessage::OrderEvent {
            event,
            cause_command_id,
            quantity,
            price,
            trigger_price,
            ..
        } = decode_engine(line).unwrap()
        else {
            panic!("not an order event");
        };
        assert_eq!(
            (
                event,
                cause_command_id.as_deref(),
                quantity.as_deref(),
                price.as_deref(),
                trigger_price
            ),
            (
                OrderEventKind::Updated,
                Some("m"),
                Some("5"),
                Some("99.50"),
                None
            )
        );
        for (kind, name) in [
            (OrderEventKind::PendingUpdate, "pending_update"),
            (OrderEventKind::PendingCancel, "pending_cancel"),
            (OrderEventKind::ModifyRejected, "modify_rejected"),
            (OrderEventKind::CancelRejected, "cancel_rejected"),
        ] {
            assert_eq!(serde_json::to_value(kind).unwrap(), name);
        }
        for (code, name) in [
            (ErrorCode::UnknownOrder, "unknown_order"),
            (ErrorCode::InvalidState, "invalid_state"),
        ] {
            assert_eq!(serde_json::to_value(code).unwrap(), name);
        }
    }

    #[test]
    fn position_event_wire_shape_matches_the_contract() {
        let line = r#"{"v":1,"type":"position_event","event":"changed","account":"SIM-001","symbol":"SYN","position_id":"SYN.SIM1-TICKBREW-001","owner":"tickbrew","side":"long","quantity":"4","avg_px_open":"99.75","avg_px_close":null,"realized_pnl":"0.00","currency":"USD","ts_opened":1765000000250000000,"ts_closed":null,"ts_event":1765000000250000000,"ts_init":1765000000250000000}"#;
        let msg = decode_engine(line).unwrap();
        assert_eq!(
            msg,
            EngineMessage::PositionEvent {
                virtual_id: None,
                event: PositionEventKind::Changed,
                account: "SIM-001".into(),
                symbol: "SYN".into(),
                position_id: "SYN.SIM1-TICKBREW-001".into(),
                owner: Owner::Tickbrew,
                side: PositionSide::Long,
                quantity: "4".into(),
                avg_px_open: "99.75".into(),
                venue_avg_px_open: None,
                avg_px_close: None,
                realized_pnl: "0.00".into(),
                currency: "USD".into(),
                ts_opened: 1_765_000_000_250_000_000,
                ts_closed: None,
                ts_event: 1_765_000_000_250_000_000,
                ts_init: 1_765_000_000_250_000_000,
            }
        );
        // The nulls are part of the shape: they are sent, not omitted, and the key order is the contract's.
        assert_eq!(encode_engine(&msg).unwrap(), line);
    }

    #[test]
    fn position_event_preserves_optional_venue_average() {
        let base = serde_json::json!({"v":1,"type":"position_event","event":"changed",
            "account":"CT-1","symbol":"EURUSD","position_id":"701","owner":"external",
            "side":"long","quantity":"1000","avg_px_open":"1.101234567",
            "avg_px_close":null,"realized_pnl":"0","currency":"USD",
            "ts_opened":1,"ts_closed":null,"ts_event":2,"ts_init":2});
        for venue in [None, Some("1.102345678")] {
            let mut value = base.clone();
            if let Some(price) = venue {
                value["venue_avg_px_open"] = price.into();
            }
            let decoded = decode_engine(&value.to_string()).unwrap();
            let encoded: serde_json::Value =
                serde_json::from_str(&encode_engine(&decoded).unwrap()).unwrap();
            assert_eq!(encoded, value);
        }
    }

    #[test]
    fn position_event_names_are_wire_names() {
        for (kind, name) in [
            (PositionEventKind::Opened, "opened"),
            (PositionEventKind::Changed, "changed"),
            (PositionEventKind::Closed, "closed"),
        ] {
            assert_eq!(serde_json::to_value(kind).unwrap(), name);
        }
        for (side, name) in [
            (PositionSide::Long, "long"),
            (PositionSide::Short, "short"),
            (PositionSide::Flat, "flat"),
        ] {
            assert_eq!(serde_json::to_value(side).unwrap(), name);
        }
    }

    #[test]
    fn stop_in_market_is_required_and_has_two_values_on_submit_and_modify() {
        let submit_line = encode_gateway(&submit()).unwrap();
        assert!(
            submit_line.ends_with("\"stop_in_market\":\"reject\"}"),
            "{submit_line}"
        );
        let modify_line = encode_gateway(&modify(Some("5"), None, None)).unwrap();
        assert!(
            modify_line.ends_with("\"stop_in_market\":\"market\"}"),
            "{modify_line}"
        );
        for line in [&submit_line, &modify_line] {
            let without = line
                .replace(",\"stop_in_market\":\"reject\"", "")
                .replace(",\"stop_in_market\":\"market\"", "");
            assert_eq!(
                decode_gateway(&without).unwrap_err().code,
                ErrorCode::Malformed,
                "{without}"
            );
            // Missing or not a string: `malformed`. Any other string: `invalid_value`, as for `side` and
            // `order_type`.
            for (bad, code) in [
                ("\"Market\"", ErrorCode::InvalidValue),
                ("\"convert\"", ErrorCode::InvalidValue),
                ("\"\"", ErrorCode::InvalidValue),
                ("null", ErrorCode::Malformed),
                ("true", ErrorCode::Malformed),
                ("7", ErrorCode::Malformed),
            ] {
                let bad_line = line.replace("\"reject\"", bad).replace("\"market\"", bad);
                let err = decode_gateway(&bad_line).unwrap_err();
                assert_eq!(err.code, code, "{bad_line}");
                assert_eq!(err.command_id.as_deref(), Some(ID));
            }
        }
        assert_eq!(StopInMarket::default(), StopInMarket::Reject);
        for (v, name) in [
            (StopInMarket::Reject, "reject"),
            (StopInMarket::Market, "market"),
        ] {
            assert_eq!(serde_json::to_value(v).unwrap(), name);
            assert_eq!((v.as_str(), StopInMarket::parse(name)), (name, Some(v)));
        }
        assert_eq!(StopInMarket::parse("Market"), None);
    }

    #[test]
    fn conversion_wire_shape_matches_the_contract() {
        let line = r#"{"v":1,"type":"conversion","stage":"started","account":"SIM-001","order_command_id":"0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b6a","cause_command_id":"5a2d3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b6a","market_command_id":"0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b6a.m","route":"together","quantity":"4","reduce_only":true,"reason":null}"#;
        let msg = decode_engine(line).unwrap();
        assert_eq!(
            msg,
            EngineMessage::Conversion {
                stage: ConversionStage::Started,
                account: "SIM-001".into(),
                order_command_id: ID.into(),
                cause_command_id: "5a2d3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b6a".into(),
                market_command_id: format!("{ID}.m"),
                route: ConversionRoute::Together,
                quantity: Some("4".into()),
                reduce_only: Some(true),
                reason: None,
            }
        );
        // The nulls are part of the shape: they are sent, not omitted, and the key order is the contract's.
        assert_eq!(encode_engine(&msg).unwrap(), line);
        for (stage, name) in [
            (ConversionStage::Started, "started"),
            (ConversionStage::MarketSubmitted, "market_submitted"),
            (ConversionStage::Aborted, "aborted"),
        ] {
            assert_eq!(serde_json::to_value(stage).unwrap(), name);
        }
        for (route, name) in [
            (ConversionRoute::Direct, "direct"),
            (ConversionRoute::Together, "together"),
            (ConversionRoute::CancelFirst, "cancel_first"),
        ] {
            assert_eq!(serde_json::to_value(route).unwrap(), name);
        }
        let aborted = r#"{"v":1,"type":"conversion","stage":"aborted","account":"A","order_command_id":"o","cause_command_id":"c","market_command_id":"o.m","route":"cancel_first","quantity":null,"reduce_only":null,"reason":"stop_filled"}"#;
        assert!(matches!(
            decode_engine(aborted).unwrap(),
            EngineMessage::Conversion {
                stage: ConversionStage::Aborted,
                quantity: None,
                reduce_only: None,
                reason: Some(_),
                ..
            }
        ));
    }

    #[test]
    fn a_market_order_of_a_conversion_is_addressed_by_its_dot_m_id() {
        assert!(is_order_command_id(ORDER));
        assert!(is_order_command_id(&format!("{ORDER}.m")));
        for bad in [
            "",
            ".m",
            "nope",
            &format!("{ORDER}.M"),
            &format!("{ORDER}.m.m"),
            &format!("{ORDER}.x"),
        ] {
            assert!(!is_order_command_id(bad), "{bad}");
        }
        let cancel_m = encode_gateway(&cancel())
            .unwrap()
            .replace(ORDER, &format!("{ORDER}.m"));
        assert!(decode_gateway(&cancel_m).is_ok(), "{cancel_m}");
        // A client `command_id` is a plain UUID: the `.m` form never collides with one.
        let bad = encode_gateway(&cancel())
            .unwrap()
            .replace(ID, &format!("{ID}.m"));
        assert_eq!(
            decode_gateway(&bad).unwrap_err().code,
            ErrorCode::InvalidValue
        );
        let bad_submit = encode_gateway(&submit())
            .unwrap()
            .replace(ID, &format!("{ID}.m"));
        assert_eq!(
            decode_gateway(&bad_submit).unwrap_err().code,
            ErrorCode::InvalidValue
        );
    }

    // ---- local custody (phase 1, T5) ----

    fn local_submit(order_type: &str, price: Option<&str>, trigger: Option<&str>) -> String {
        let line = typed(order_type, price, trigger);
        line.replace(
            "\"stop_in_market\":\"reject\"",
            "\"stop_in_market\":\"reject\",\"custody\":\"local\"",
        )
    }

    #[test]
    fn a_submit_without_custody_is_venue_custody_and_encodes_without_the_field() {
        let line = encode_gateway(&submit()).unwrap();
        assert!(!line.contains("custody"), "{line}");
        let GatewayMessage::SubmitOrder { custody, .. } = decode_gateway(&line).unwrap() else {
            unreachable!()
        };
        assert_eq!(custody, Custody::Venue);
        let explicit = line.replace("}", ",\"custody\":\"venue\"}");
        let GatewayMessage::SubmitOrder { custody, .. } = decode_gateway(&explicit).unwrap() else {
            unreachable!()
        };
        assert_eq!(custody, Custody::Venue);
    }

    #[test]
    fn a_local_submit_round_trips_and_carries_custody_on_the_wire() {
        let GatewayMessage::SubmitOrder {
            command_id,
            account,
            symbol,
            side,
            order_type,
            quantity,
            price,
            trigger_price,
            stop_in_market,
            ..
        } = submit()
        else {
            unreachable!()
        };
        let msg = GatewayMessage::SubmitOrder {
            expires_at: None,
            command_id,
            account,
            symbol,
            side,
            order_type,
            quantity,
            price,
            trigger_price,
            stop_in_market,
            custody: Custody::Local,
        };
        let line = encode_gateway(&msg).unwrap();
        assert!(line.contains("\"custody\":\"local\""), "{line}");
        assert_eq!(decode_gateway(&line).unwrap(), msg);
        for (ty, price, trigger) in [
            ("limit", Some("99.75"), None),
            ("stop", None, Some("100.75")),
            ("stop_limit", Some("101.00"), Some("100.75")),
        ] {
            assert!(
                decode_gateway(&local_submit(ty, price, trigger)).is_ok(),
                "{ty}"
            );
        }
    }

    #[test]
    fn a_local_market_order_and_an_unknown_custody_are_invalid_value() {
        let err = decode_gateway(&local_submit("market", None, None)).unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidValue);
        assert_eq!(err.command_id.as_deref(), Some(ID));
        for bad in ["\"Local\"", "\"emulated\"", "\"\""] {
            let line = local_submit("limit", Some("99.75"), None).replace("\"local\"", bad);
            let err = decode_gateway(&line).unwrap_err();
            assert_eq!(err.code, ErrorCode::InvalidValue, "{line}");
            assert_eq!(err.command_id.as_deref(), Some(ID));
        }
        for bad in ["null", "true", "7"] {
            let line = local_submit("limit", Some("99.75"), None).replace("\"local\"", bad);
            assert_eq!(
                decode_gateway(&line).unwrap_err().code,
                ErrorCode::Malformed,
                "{line}"
            );
        }
    }

    #[test]
    fn emulated_and_released_are_wire_names_of_events_and_statuses() {
        for (kind, status, name) in [
            (OrderEventKind::Emulated, OrderStatus::Emulated, "emulated"),
            (OrderEventKind::Released, OrderStatus::Released, "released"),
        ] {
            assert_eq!(serde_json::to_value(kind).unwrap(), name);
            assert_eq!(serde_json::to_value(status).unwrap(), name);
        }
    }

    #[test]
    fn every_order_event_carries_custody_and_an_older_line_without_it_is_venue() {
        let msg = EngineMessage::OrderEvent {
            closes_position: None,
            event: OrderEventKind::Emulated,
            status: OrderStatus::Emulated,
            command_id: ID.into(),
            cause_command_id: None,
            account: "SIM-001".into(),
            symbol: "SYN".into(),
            client_order_id: "O-1".into(),
            venue_order_id: None,
            last_px: None,
            last_qty: None,
            trade_id: None,
            position_id: None,
            filled_qty: None,
            leaves_qty: None,
            avg_px: None,
            quantity: None,
            price: None,
            trigger_price: None,
            reason: None,
            custody: Custody::Local,
            ts_event: 5,
            ts_init: 6,
        };
        let line = encode_engine(&msg).unwrap();
        let v: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(v["custody"], "local");
        assert_eq!(decode_engine(&line).unwrap(), msg);
        let venue = line.replace("\"custody\":\"local\",", "");
        let EngineMessage::OrderEvent { custody, .. } = decode_engine(&venue).unwrap() else {
            unreachable!()
        };
        assert_eq!(custody, Custody::Venue);
    }
}

#[cfg(test)]
mod account_settings_tests {
    use super::*;
    #[test]
    fn settings_messages_and_codes_round_trip() {
        let line = r#"{"v":1,"type":"set_account_settings","command_id":"0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b01","account":"SIM-001","settings":{"warnings_confirm":"off"}}"#;
        let msg = decode_gateway(line).unwrap();
        assert_eq!(decode_gateway(&encode_gateway(&msg).unwrap()).unwrap(), msg);
        let line = r#"{"v":1,"type":"account_settings","account":"SIM-001","command_id":null,"persisted":false,"settings":{"position_mode":"raw","netting_entries":"add_to_first","reduction_order":"fifo","reversal":"off","warnings_popup":"on","warnings_confirm":"on","virtual_stops":"emulated","authority":"full"}}"#;
        let msg = decode_engine(line).unwrap();
        assert_eq!(encode_engine(&msg).unwrap(), line);
        assert_eq!(decode_engine(&encode_engine(&msg).unwrap()).unwrap(), msg);
        for code in ["unsupported_setting", "settings_not_saved"] {
            let line = format!(r#"{{"v":1,"type":"error","code":"{code}","message":"reason"}}"#);
            let msg = decode_engine(&line).unwrap();
            assert_eq!(decode_engine(&encode_engine(&msg).unwrap()).unwrap(), msg);
        }
    }
    #[test]
    fn settings_decode_rejects_bad_shapes_and_ids() {
        for settings in [r#"{}"#, r#"{"warnings_confirm":false}"#, "[]", "null"] {
            let line = format!(
                r#"{{"v":1,"type":"set_account_settings","command_id":"0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b01","account":"SIM-001","settings":{settings}}}"#
            );
            assert!(decode_gateway(&line).is_err());
        }
        assert!(decode_gateway(r#"{"v":1,"type":"set_account_settings","command_id":"bad","account":"SIM-001","settings":{"warnings_confirm":"off"}}"#).is_err());
    }
}

fn validate_set_account_settings(msg: &GatewayMessage) -> Result<(), String> {
    let GatewayMessage::SetAccountSettings {
        command_id,
        settings,
        ..
    } = msg
    else {
        return Ok(());
    };
    if !is_uuid(command_id) {
        return Err(format!("command_id {command_id:?} is not a UUID"));
    }
    if settings.is_empty() {
        return Err("settings must not be empty".into());
    }
    Ok(())
}

#[cfg(test)]
mod virtual_wire_tests {
    use super::*;
    #[test]
    fn virtual_cycles_round_trip() {
        for state in ["open", "mixed", "closed"] {
            let mut value = serde_json::json!({"v":1,"type":"virtual_position","account":"A",
                "symbol":"SYN","virtual_id":"virtual-SYN","state":state,"side":"flat","quantity":"0",
                "avg_px_open":null,"realized_pnl":"0","unrealized_pnl":null,"currency":"USD",
                "position_ids":["P"],"unknown":false,"ts_opened":1,"ts_closed":null,"ts_event":2});
            if state == "mixed" {
                value["sides"] = serde_json::json!({"long":{"quantity":"1","avg_px_open":"100",
                    "unrealized_pnl":null,"position_ids":["P"]},"short":{"quantity":"1",
                    "avg_px_open":"101","unrealized_pnl":null,"position_ids":["Q"]}});
            }
            if state == "open" {
                value["side"] = "long".into();
                value["quantity"] = "1".into();
                value["avg_px_open"] = "100".into();
                value["unrealized_pnl"] = "2".into();
            }
            if state == "mixed" {
                value["position_ids"] = serde_json::json!(["P", "Q"]);
            }
            if state == "closed" {
                value["avg_px_open"] = "100".into();
                value["ts_closed"] = 2.into();
            }
            let message = decode_engine(&value.to_string()).unwrap();
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&encode_engine(&message).unwrap())
                    .unwrap(),
                value
            );
        }
    }
}

#[cfg(test)]
mod netting_tests {
    use super::*;
    #[test]
    fn netting_plan_chunks_round_trip_and_only_the_final_chunk_is_last() {
        let legs: Vec<_> = (0..200)
            .map(|n| NettingLeg {
                client_order_id: format!("O-{n}"),
                kind: NettingLegKind::Close,
                side: Side::Sell,
                position_id: Some("p".repeat(500)),
                quantity: "0.01".into(),
                after_closes: false,
            })
            .collect();
        let messages = netting_plan_lines(EngineMessage::NettingPlan {
            command_id: "command".into(),
            account: "SIM-001".into(),
            symbol: "SYN".into(),
            virtual_id: "virtual-SYN".into(),
            origin: "submit".into(),
            side: Some(Side::Sell),
            quantity: "2".into(),
            legs: legs.clone(),
            cut: None,
            last: true,
            ts_event: 42,
        });
        assert!(messages.len() > 1);
        let mut restored = vec![];
        for (n, message) in messages.iter().enumerate() {
            let line = encode(message).unwrap();
            assert!(line.len() <= MAX_LINE_BYTES);
            let decoded = decode_engine(&line).unwrap();
            assert_eq!(&decoded, message);
            if let EngineMessage::NettingPlan { legs, last, .. } = decoded {
                assert_eq!(last, n + 1 == messages.len());
                restored.extend(legs);
            }
        }
        assert_eq!(restored, legs);
    }
    #[test]
    fn netting_status_omits_absent_stop_and_uses_wire_names() {
        let message = EngineMessage::NettingStatus {
            command_id: "command".into(),
            account: "SIM-001".into(),
            legs: vec![NettingStatusLeg {
                client_order_id: "O-1".into(),
                status: NettingLegStatus::Unknown,
            }],
            stopped: None,
            ts_event: 42,
        };
        let line = encode(&message).unwrap();
        assert!(!line.contains("stopped"));
        assert!(line.contains("\"status\":\"unknown\""));
        assert_eq!(decode_engine(&line).unwrap(), message);
        let error = EngineMessage::Error {
            command_id: None,
            code: ErrorCode::MixedPosition,
            message: "mixed".into(),
        };
        assert!(encode(&error).unwrap().contains("mixed_position"));
    }
    #[test]
    fn keep_side_round_trips_both_sides() {
        for side in [PositionSide::Long, PositionSide::Short] {
            let message = GatewayMessage::KeepSide {
                expires_at: None,
                command_id: "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b10".into(),
                account: "SIM-001".into(),
                virtual_id: "virtual-SYN".into(),
                side,
            };
            let line = encode_gateway(&message).unwrap();
            assert_eq!(decode_gateway(&line).unwrap(), message);
        }
    }
    #[test]
    fn keep_side_validates_structure_before_values() {
        for (patch, code, text) in [
            (
                serde_json::json!({"side":"flat", "account":null}),
                ErrorCode::Malformed,
                "invalid type: null",
            ),
            (
                serde_json::json!({"side":"flat"}),
                ErrorCode::InvalidValue,
                "side",
            ),
            (
                serde_json::json!({"virtual_id":" "}),
                ErrorCode::InvalidValue,
                "virtual_id",
            ),
        ] {
            let mut value = serde_json::json!({"v":1,"type":"keep_side","command_id":"0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b10","account":"SIM-001","virtual_id":"virtual-SYN","side":"long"});
            value
                .as_object_mut()
                .unwrap()
                .extend(patch.as_object().unwrap().clone());
            let error = decode_gateway(&value.to_string()).unwrap_err();
            assert_eq!(error.code, code);
            assert!(error.message.contains(text), "{error:?}");
        }
    }

    #[test]
    fn hello_requires_run_id() {
        let missing = r#"{"v":1,"type":"hello","engine":"tickbrew-engine","version":"0.2.0","nautilus":"0.69.0","accounts":[],"instruments":[]}"#;
        let err = decode_engine(missing).unwrap_err();
        assert_eq!(err.code, ErrorCode::Malformed);
        assert!(err.message.contains("run_id"), "{err:?}");
    }

    #[test]
    fn replay_done_wire_shape_round_trips() {
        let line = r#"{"v":1,"type":"replay_done"}"#;
        let decoded = decode_engine(line).unwrap();
        assert_eq!(decoded, EngineMessage::ReplayDone);
        assert_eq!(encode_engine(&decoded).unwrap(), line);
    }

    #[test]
    fn query_command_round_trips_and_validates() {
        const ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b6a";
        for id in [ID.to_owned(), format!("{ID}{MARKET_ORDER_SUFFIX}")] {
            let msg = GatewayMessage::QueryCommand {
                command_id: id.clone(),
                account: "SIM-001".into(),
            };
            let line = encode_gateway(&msg).unwrap();
            assert_eq!(
                line,
                format!(
                    r#"{{"v":1,"type":"query_command","command_id":"{id}","account":"SIM-001"}}"#
                )
            );
            assert_eq!(decode_gateway(&line).unwrap(), msg);
        }
        let bad_id = decode_gateway(
            r#"{"v":1,"type":"query_command","command_id":"not-a-uuid","account":"SIM-001"}"#,
        )
        .unwrap_err();
        assert_eq!(bad_id.code, ErrorCode::InvalidValue);
        assert_eq!(bad_id.command_id.as_deref(), Some("not-a-uuid"));

        let empty_account = decode_gateway(&format!(
            r#"{{"v":1,"type":"query_command","command_id":"{ID}","account":""}}"#
        ))
        .unwrap_err();
        assert_eq!(empty_account.code, ErrorCode::InvalidValue);
        assert_eq!(empty_account.command_id.as_deref(), Some(ID));

        let missing_account = decode_gateway(&format!(
            r#"{{"v":1,"type":"query_command","command_id":"{ID}"}}"#
        ))
        .unwrap_err();
        assert_eq!(missing_account.code, ErrorCode::Malformed);
    }

    #[test]
    fn command_status_wire_shapes_and_round_trip() {
        const ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b6a";
        for (state, wire) in [
            (CommandState::InProgress, "in_progress"),
            (CommandState::Done, "done"),
            (CommandState::NotReceived, "not_received"),
        ] {
            let msg = EngineMessage::CommandStatus {
                command_id: ID.into(),
                account: "SIM-001".into(),
                state,
                code: None,
                message: None,
            };
            let line = encode_engine(&msg).unwrap();
            assert_eq!(
                line,
                format!(
                    r#"{{"v":1,"type":"command_status","command_id":"{ID}","account":"SIM-001","state":"{wire}"}}"#
                )
            );
            assert_eq!(decode_engine(&line).unwrap(), msg);
        }
        let refused = EngineMessage::CommandStatus {
            command_id: ID.into(),
            account: "SIM-001".into(),
            state: CommandState::Refused,
            code: Some(ErrorCode::UnknownSymbol),
            message: Some("symbol BAD is not configured".into()),
        };
        let line = encode_engine(&refused).unwrap();
        assert_eq!(
            line,
            format!(
                r#"{{"v":1,"type":"command_status","command_id":"{ID}","account":"SIM-001","state":"refused","code":"unknown_symbol","message":"symbol BAD is not configured"}}"#
            )
        );
        assert_eq!(decode_engine(&line).unwrap(), refused);
    }

    #[test]
    fn order_snapshot_reason_is_optional_and_omitted_when_none() {
        const ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b6a";
        let base = format!(
            r#"{{"v":1,"type":"order_snapshot","command_id":"{ID}","account":"SIM-001","symbol":"SYN","client_order_id":"O-1","venue_order_id":null,"side":"buy","order_type":"stop","quantity":"1","price":null,"trigger_price":"100.25","status":"rejected","filled_qty":"0","avg_px":null,"custody":"venue","stop_in_market":"reject","reduce_only":false,"closes_position":null,"ts_event":1,"ts_init":2}}"#
        );
        let decoded = decode_engine(&base).unwrap();
        assert!(matches!(
            decoded,
            EngineMessage::OrderSnapshot { reason: None, .. }
        ));
        assert!(!encode_engine(&decoded).unwrap().contains("\"reason\""));

        let mut with_reason = decoded;
        if let EngineMessage::OrderSnapshot { reason, .. } = &mut with_reason {
            *reason = Some("stop in market".into());
        }
        let line = encode_engine(&with_reason).unwrap();
        assert!(line.contains(r#""reason":"stop in market""#), "{line}");
        assert_eq!(decode_engine(&line).unwrap(), with_reason);
    }

    #[test]
    fn hello_optional_identity_fields_round_trip_and_decode_old_lines() {
        const ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b6a";
        let old = format!(
            r#"{{"v":1,"type":"hello","engine":"tickbrew-engine","version":"0.2.0","nautilus":"0.69.0","run_id":"{ID}","accounts":[],"instruments":[]}}"#
        );
        let decoded = decode_engine(&old).unwrap();
        assert_eq!(
            decoded,
            EngineMessage::Hello {
                engine: "tickbrew-engine".into(),
                version: "0.2.0".into(),
                nautilus: "0.69.0".into(),
                run_id: ID.into(),
                accounts: Vec::new(),
                instruments: Vec::new(),
                outlives: None,
                started_at: None,
                config_digest: None,
            }
        );
        let encoded_old = encode_engine(&decoded).unwrap();
        assert!(!encoded_old.contains("\"outlives\""), "{encoded_old}");
        assert!(!encoded_old.contains("\"started_at\""), "{encoded_old}");
        assert!(!encoded_old.contains("\"config_digest\""), "{encoded_old}");

        let full = EngineMessage::Hello {
            engine: "tickbrew-engine".into(),
            version: "0.2.0".into(),
            nautilus: "0.69.0".into(),
            run_id: ID.into(),
            accounts: Vec::new(),
            instruments: Vec::new(),
            outlives: Some(true),
            started_at: Some(1_765_000_000_000_000_123),
            config_digest: Some("0123456789abcdef".into()),
        };
        let line = encode_engine(&full).unwrap();
        assert!(line.contains(r#""outlives":true"#), "{line}");
        assert!(
            line.contains(r#""started_at":1765000000000000123"#),
            "{line}"
        );
        assert!(
            line.contains(r#""config_digest":"0123456789abcdef""#),
            "{line}"
        );
        assert_eq!(decode_engine(&line).unwrap(), full);
    }
}
