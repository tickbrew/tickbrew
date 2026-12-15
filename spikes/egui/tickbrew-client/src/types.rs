//! Typed Gateway JSON (`docs/gateway-api-v1.md`). `tickbrew-proto` has no type for these Gateway bodies, so the
//! structs follow the documented shapes. Prices, sizes and quantities stay decimal strings; timestamps are integer
//! nanoseconds. Unknown fields are ignored. Order and position `state` stay strings on purpose: `unknown` is a
//! Gateway state that `tickbrew_proto::OrderStatus` does not have, and a state is never mapped to another.

use serde::{Deserialize, Deserializer};
use tickbrew_proto::{OrderType, PositionSide, Side, StopInMarket};

fn side<'de, D: Deserializer<'de>>(d: D) -> Result<Side, D::Error> {
    let s = String::deserialize(d)?;
    Side::parse(&s).ok_or_else(|| serde::de::Error::custom(format!("unknown side {s:?}")))
}

fn order_type<'de, D: Deserializer<'de>>(d: D) -> Result<OrderType, D::Error> {
    let s = String::deserialize(d)?;
    OrderType::parse(&s)
        .ok_or_else(|| serde::de::Error::custom(format!("unknown order_type {s:?}")))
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
    pub children: Vec<Child>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Grant {
    pub user: String,
    pub rights: Vec<String>,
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
    #[serde(default)]
    pub attributes: std::collections::BTreeMap<String, String>,
}

/// `<account>/instruments`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Instruments {
    pub instruments: Vec<InstrumentEntry>,
}

/// `<instrument>/quotes` (read, and the `quote` watch message; its `type` field is ignored). A size is absent when
/// the source provides none (cTrader spots carry none); `ts_init` is absent from an engine older than that field;
/// `conflated` is present on a conflated watch only.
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

/// One entry of an order's or a command's `history`: `ts_gateway` for a state the Gateway set, `ts_event` for one
/// the engine reported.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct HistoryEntry {
    pub state: String,
    #[serde(default)]
    pub ts_gateway: Option<u64>,
    #[serde(default)]
    pub ts_event: Option<u64>,
}

/// A cancel or modify of an order.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Command {
    pub command_id: String,
    pub op: String,
    #[serde(default)]
    pub requested: Option<serde_json::Value>,
    pub state: String,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub unknown_reason: Option<String>,
    #[serde(default)]
    pub late: bool,
    #[serde(default)]
    pub history: Vec<HistoryEntry>,
}

/// `<account>/orders/<order command_id>`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Order {
    pub command_id: String,
    pub path: String,
    pub symbol: String,
    #[serde(deserialize_with = "side")]
    pub side: Side,
    #[serde(deserialize_with = "order_type")]
    pub order_type: OrderType,
    pub quantity: String,
    #[serde(default)]
    pub price: Option<String>,
    #[serde(default)]
    pub trigger_price: Option<String>,
    /// The Gateway state, verbatim (`forwarded`, `received`, `accepted`, ..., `unknown`).
    pub state: String,
    #[serde(default)]
    pub client_order_id: Option<String>,
    #[serde(default)]
    pub venue_order_id: Option<String>,
    #[serde(default)]
    pub filled_quantity: Option<String>,
    #[serde(default)]
    pub avg_px: Option<String>,
    #[serde(default)]
    pub fills: Vec<Fill>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub unknown_reason: Option<String>,
    #[serde(default)]
    pub late: bool,
    #[serde(default)]
    pub stop_in_market: Option<StopInMarket>,
    #[serde(default)]
    pub reduce_only: bool,
    #[serde(default)]
    pub converted_from: Option<String>,
    #[serde(default)]
    pub converted_to: Option<String>,
    #[serde(default)]
    pub commands: Vec<Command>,
    #[serde(default)]
    pub history: Vec<HistoryEntry>,
}

impl Order {
    /// `true` when the outcome cannot be established (state `unknown`): it must stay visible as unknown.
    pub fn is_unknown(&self) -> bool {
        self.state == "unknown"
    }
}

/// `<account>/orders`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Orders {
    pub orders: Vec<Order>,
}

/// One position cycle. Key records by (`position_id`, `ts_opened`), never by `position_id` alone.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Position {
    pub position_id: String,
    pub path: String,
    pub symbol: String,
    /// `open`, `closed` or `unknown`, verbatim.
    pub state: String,
    pub side: PositionSide,
    pub quantity: String,
    pub avg_px_open: String,
    #[serde(default)]
    pub avg_px_close: Option<String>,
    pub realized_pnl: String,
    pub currency: String,
    pub ts_opened: u64,
    #[serde(default)]
    pub ts_closed: Option<u64>,
    pub ts_event: u64,
}

/// `<account>/positions`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Positions {
    pub positions: Vec<Position>,
}

/// One `search:` result.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct SearchResult {
    pub path: String,
    /// `account` or `instrument`.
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
    pub results: Vec<SearchResult>,
    #[serde(default)]
    pub truncated: bool,
}
