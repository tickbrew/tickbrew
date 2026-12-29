//! Typed Gateway JSON (`docs/gateway-api-v1.md`). Prices, sizes and quantities stay decimal strings; timestamps are
//! integer nanoseconds. Gateway words (states, sides, order types, custody, owners) stay `String` so a new word is
//! shown instead of failing decode. Absent and `null` optional fields are tolerated.

use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer};

fn null_default<'de, D: Deserializer<'de>, T: Default + Deserialize<'de>>(
    d: D,
) -> Result<T, D::Error> {
    Ok(Option::deserialize(d)?.unwrap_or_default())
}

fn default_venue() -> String {
    "venue".to_owned()
}

fn null_or_venue<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    Ok(Option::<String>::deserialize(d)?.unwrap_or_else(default_venue))
}

/// `users:/me`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Whoami {
    pub user: String,
}

/// One child of a listing level.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Child {
    pub name: String,
    pub path: String,
}

/// A listing level (`adapter:/`, `adapter:/sim`, ...).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Listing {
    pub path: String,
    #[serde(default, deserialize_with = "null_default")]
    pub children: Vec<Child>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Grant {
    pub user: String,
    #[serde(default, deserialize_with = "null_default")]
    pub rights: Vec<String>,
}

/// `<account>/link` (read, `link` watch message, and the embedded `link` field of read bodies).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Link {
    #[serde(default, deserialize_with = "null_default")]
    pub path: String,
    pub state: String,
    pub connected: bool,
    pub ts_event: u64,
}

impl Link {
    /// Decodes a `link` watch frame: either a reported [`Link`] or explicit `null` values for
    /// `state`, `connected`, and `ts_event` (taking back a link-loss mark on an account without a
    /// venue link).
    pub(crate) fn from_watch_value(value: serde_json::Value) -> Result<Option<Self>, String> {
        if let Some(obj) = value.as_object()
            && obj.get("state") == Some(&serde_json::Value::Null)
            && obj.get("connected") == Some(&serde_json::Value::Null)
            && obj.get("ts_event") == Some(&serde_json::Value::Null)
        {
            return Ok(None);
        }
        serde_json::from_value(value)
            .map(Some)
            .map_err(|e| e.to_string())
    }
}

/// `adapter:/<adapter>/<broker>/<environment>/<account>`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Account {
    pub path: String,
    pub adapter: String,
    pub broker: String,
    pub environment: String,
    pub account: String,
    pub owner: String,
    pub oms: String,
    pub currency: String,
    /// Only for the owner.
    #[serde(default)]
    pub grants: Option<Vec<Grant>>,
    #[serde(default)]
    pub link: Option<Link>,
}

/// `<account>/balance` (read, and the `balance` watch message).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Balance {
    pub path: String,
    pub currency: String,
    pub balance: String,
    pub ts_event: u64,
}

/// `<account>/instruments/<kind>/<symbol>`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct InstrumentEntry {
    pub path: String,
    pub symbol: String,
    pub kind: String,
    pub quote_currency: String,
    pub price_precision: u8,
    pub tick_size: String,
    pub size_increment: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub lot_size: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub attributes: BTreeMap<String, String>,
}

/// `<account>/instruments`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Instruments {
    #[serde(default, deserialize_with = "null_default")]
    pub instruments: Vec<InstrumentEntry>,
}

/// `<instrument>/quotes` (read, and the `quote` watch message).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Quote {
    pub path: String,
    pub bid: String,
    pub ask: String,
    #[serde(default)]
    pub bid_size: Option<String>,
    #[serde(default)]
    pub ask_size: Option<String>,
    pub ts_event: u64,
    #[serde(default)]
    pub ts_init: Option<u64>,
    #[serde(default)]
    pub conflated: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Fill {
    pub price: String,
    pub quantity: String,
    #[serde(default)]
    pub trade_id: Option<String>,
    #[serde(default)]
    pub position_id: Option<String>,
    pub ts_event: u64,
}

/// One entry of an order's or a command's `history`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct HistoryEntry {
    pub state: String,
    #[serde(default)]
    pub ts_gateway: Option<u64>,
    #[serde(default)]
    pub ts_event: Option<u64>,
}

/// Values requested by a `modify` command.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct CommandRequested {
    #[serde(default)]
    pub quantity: Option<String>,
    #[serde(default)]
    pub price: Option<String>,
    #[serde(default)]
    pub trigger_price: Option<String>,
    #[serde(default)]
    pub stop_in_market: Option<String>,
}

/// A cancel or modify of an order (`docs/gateway-api-v1.md` § `<command>`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Command {
    pub command_id: String,
    pub op: String,
    #[serde(default)]
    pub requested: Option<CommandRequested>,
    pub state: String,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub unknown_reason: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub late: bool,
    #[serde(default, deserialize_with = "null_default")]
    pub history: Vec<HistoryEntry>,
}

/// One leg in a `netting_plan`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct NettingPlanLeg {
    pub client_order_id: String,
    pub kind: String,
    #[serde(default)]
    pub side: Option<String>,
    #[serde(default)]
    pub position_id: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub quantity: String,
    #[serde(default, deserialize_with = "null_default")]
    pub after_closes: bool,
}

/// The `netting.plan` announced by the engine for a netting intent.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct NettingPlan {
    pub command_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub account: String,
    #[serde(default, deserialize_with = "null_default")]
    pub symbol: String,
    #[serde(default, deserialize_with = "null_default")]
    pub virtual_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub origin: String,
    #[serde(default)]
    pub side: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub quantity: String,
    #[serde(default, deserialize_with = "null_default")]
    pub legs: Vec<NettingPlanLeg>,
    #[serde(default)]
    pub cut: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub ts_event: u64,
    #[serde(default)]
    pub stopped: Option<String>,
}

/// One child order leg tracked in `order.netting.legs`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct NettingLeg {
    pub client_order_id: String,
    pub kind: String,
    #[serde(default)]
    pub side: Option<String>,
    #[serde(default)]
    pub position_id: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub quantity: String,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub filled_quantity: Option<String>,
    #[serde(default)]
    pub avg_px: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
}

/// Netting intent state carried on `<order>`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Netting {
    #[serde(default)]
    pub plan: Option<NettingPlan>,
    #[serde(default, deserialize_with = "null_default")]
    pub legs: Vec<NettingLeg>,
    pub status: String,
}

/// Where a working order lives (`docs/client-core-contract.md` § Order custody).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrderCustody {
    Venue,
    Local,
    LocalInactive,
    Other(String),
}

impl OrderCustody {
    pub fn from_raw(raw: &str) -> Self {
        match raw {
            "venue" => Self::Venue,
            "local" => Self::Local,
            "local_inactive" => Self::LocalInactive,
            other => Self::Other(other.to_owned()),
        }
    }

    pub fn label(&self) -> Option<&str> {
        match self {
            Self::Venue => None,
            Self::Local => Some("Local"),
            Self::LocalInactive => Some("Local inactive"),
            Self::Other(other) => Some(other.as_str()),
        }
    }
}

/// Command outcome overlay derived from an order and its commands (`docs/client-core-contract.md` § Order custody).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderOutcome {
    Pending,
    Unknown,
}

impl OrderOutcome {
    pub fn label(self) -> &'static str {
        match self {
            Self::Pending => "Pending",
            Self::Unknown => "Unknown",
        }
    }
}

/// `<account>/orders/<order command_id>`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Order {
    pub command_id: String,
    pub path: String,
    pub symbol: String,
    /// `None` only on a close of both sides of a mixed virtual position.
    #[serde(default)]
    pub side: Option<String>,
    pub order_type: String,
    #[serde(default, deserialize_with = "null_default")]
    pub quantity: String,
    #[serde(default)]
    pub price: Option<String>,
    #[serde(default)]
    pub trigger_price: Option<String>,
    pub state: String,
    #[serde(default)]
    pub client_order_id: Option<String>,
    #[serde(default)]
    pub venue_order_id: Option<String>,
    #[serde(default)]
    pub filled_quantity: Option<String>,
    #[serde(default)]
    pub avg_px: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub fills: Vec<Fill>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub unknown_reason: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub late: bool,
    #[serde(default)]
    pub stop_in_market: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub reduce_only: bool,
    #[serde(default)]
    pub closes_position: Option<String>,
    #[serde(default)]
    pub converted_from: Option<String>,
    #[serde(default)]
    pub converted_to: Option<String>,
    #[serde(default = "default_venue", deserialize_with = "null_or_venue")]
    pub custody: String,
    #[serde(default, deserialize_with = "null_default")]
    pub commands: Vec<Command>,
    #[serde(default, deserialize_with = "null_default")]
    pub history: Vec<HistoryEntry>,
    #[serde(default)]
    pub netting: Option<Netting>,
}

impl Order {
    pub fn is_unknown(&self) -> bool {
        self.state == "unknown"
    }

    pub fn custody_mark(&self) -> OrderCustody {
        OrderCustody::from_raw(&self.custody)
    }

    /// Outcome overlay from the order's state and its commands; `Unknown` wins over `Pending`.
    pub fn outcome_mark(&self) -> Option<OrderOutcome> {
        if self.state == "unknown" || self.commands.iter().any(|c| c.state == "unknown") {
            return Some(OrderOutcome::Unknown);
        }
        if matches!(
            self.state.as_str(),
            "forwarded" | "received" | "pending_update" | "pending_cancel"
        ) || self
            .commands
            .iter()
            .any(|c| matches!(c.state.as_str(), "forwarded" | "received" | "pending"))
        {
            return Some(OrderOutcome::Pending);
        }
        None
    }
}

/// `<account>/orders`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Orders {
    #[serde(default, deserialize_with = "null_default")]
    pub orders: Vec<Order>,
    #[serde(default)]
    pub link: Option<Link>,
}

/// Last cancel requested on an external order.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ExternalCancel {
    pub command_id: String,
    pub state: String,
    #[serde(default)]
    pub reason: Option<String>,
}

/// `<account>/external_orders/<order_id>`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ExternalOrder {
    pub path: String,
    pub symbol: String,
    pub order_id: String,
    #[serde(default)]
    pub venue_order_id: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub owner: String,
    #[serde(default, deserialize_with = "null_default")]
    pub side: String,
    #[serde(default, deserialize_with = "null_default")]
    pub order_type: String,
    #[serde(default, deserialize_with = "null_default")]
    pub quantity: String,
    #[serde(default, deserialize_with = "null_default")]
    pub filled_qty: String,
    #[serde(default)]
    pub price: Option<String>,
    #[serde(default)]
    pub trigger_price: Option<String>,
    pub state: String,
    #[serde(default, deserialize_with = "null_default")]
    pub reduce_only: bool,
    #[serde(default)]
    pub cancel: Option<ExternalCancel>,
    #[serde(default)]
    pub unknown_reason: Option<String>,
    pub ts_event: u64,
}

/// `<account>/external_orders`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ExternalOrders {
    #[serde(default, deserialize_with = "null_default")]
    pub external_orders: Vec<ExternalOrder>,
}

/// One side of a `mixed` virtual position.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct VirtualSide {
    #[serde(default, deserialize_with = "null_default")]
    pub quantity: String,
    #[serde(default)]
    pub avg_px_open: Option<String>,
    #[serde(default)]
    pub unrealized_pnl: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub position_ids: Vec<String>,
}

/// Both sides of a `mixed` virtual position.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct VirtualSides {
    pub long: VirtualSide,
    pub short: VirtualSide,
}

/// One real or virtual position cycle, keyed by `(position_id, ts_opened)`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Position {
    #[serde(rename = "virtual", default, deserialize_with = "null_default")]
    pub is_virtual: bool,
    pub position_id: String,
    pub path: String,
    pub symbol: String,
    pub state: String,
    #[serde(default, deserialize_with = "null_default")]
    pub side: String,
    #[serde(default, deserialize_with = "null_default")]
    pub quantity: String,
    #[serde(default)]
    pub avg_px_open: Option<String>,
    #[serde(default)]
    pub venue_avg_px_open: Option<String>,
    #[serde(default)]
    pub owner: Option<String>,
    #[serde(default)]
    pub avg_px_close: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub realized_pnl: String,
    #[serde(default)]
    pub unrealized_pnl: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub currency: String,
    #[serde(default, deserialize_with = "null_default")]
    pub position_ids: Vec<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub owners: BTreeMap<String, String>,
    #[serde(default, deserialize_with = "null_default")]
    pub unknown: bool,
    #[serde(default)]
    pub unknown_reason: Option<String>,
    #[serde(default)]
    pub sides: Option<VirtualSides>,
    pub ts_opened: u64,
    #[serde(default)]
    pub ts_closed: Option<u64>,
    pub ts_event: u64,
}

impl Position {
    pub fn key(&self) -> (&str, u64) {
        (self.position_id.as_str(), self.ts_opened)
    }
}

/// `<account>/positions`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Positions {
    #[serde(default, deserialize_with = "null_default")]
    pub positions: Vec<Position>,
    #[serde(default)]
    pub link: Option<Link>,
}

/// One `search:` result.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct SearchResult {
    pub path: String,
    pub kind: String,
    pub title: String,
    #[serde(default)]
    pub adapter: Option<String>,
    #[serde(default)]
    pub broker: Option<String>,
    #[serde(default)]
    pub environment: Option<String>,
}

/// `search:?...`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct SearchResults {
    #[serde(default, deserialize_with = "null_default")]
    pub results: Vec<SearchResult>,
    #[serde(default, deserialize_with = "null_default")]
    pub truncated: bool,
}

/// Lifecycle state reported by `engine:/` (`docs/gateway-api-v1.md` § `engine:/`).
/// Any unrecognized value is kept verbatim as `Other` and never treated as `Running`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EngineState {
    Running,
    Starting,
    Stopped,
    External,
    Other(String),
}

impl EngineState {
    pub fn from_raw(raw: &str) -> Self {
        match raw {
            "running" => Self::Running,
            "starting" => Self::Starting,
            "stopped" => Self::Stopped,
            "external" => Self::External,
            other => Self::Other(other.to_owned()),
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Running => "running",
            Self::Starting => "starting",
            Self::Stopped => "stopped",
            Self::External => "external",
            Self::Other(other) => other.as_str(),
        }
    }

    pub fn is_running(&self) -> bool {
        matches!(self, Self::Running)
    }
}

impl<'de> Deserialize<'de> for EngineState {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(d)?;
        Ok(Self::from_raw(&raw))
    }
}

/// One recorded engine exit within the restart window (`engine:/`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct EngineExit {
    pub at: u64,
    pub status: String,
}

/// Snapshot of `engine:/` (`docs/gateway-api-v1.md` § `engine:/`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct EngineStatus {
    #[serde(default, deserialize_with = "null_default")]
    pub path: String,
    pub state: EngineState,
    #[serde(default)]
    pub cause: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub exits: Vec<EngineExit>,
    #[serde(default)]
    pub next_start_at: Option<u64>,
    #[serde(default, deserialize_with = "null_default")]
    pub can_start: bool,
}
