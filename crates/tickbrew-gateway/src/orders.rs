//! Order tracking. The Gateway records what it forwarded and what the engine reported; every state other than
//! `forwarded`, `refused` and `unknown` comes from an engine message. Nothing is ever resent.

use std::{collections::HashMap, sync::Mutex};

use serde::Serialize;
use serde_json::{Value, json};
use tickbrew_proto::{EngineMessage, OrderStatus};

use crate::module::Hub;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Forwarded,
    Received,
    Submitted,
    Accepted,
    Triggered,
    PendingUpdate,
    PendingCancel,
    PartiallyFilled,
    Filled,
    Canceled,
    Expired,
    Denied,
    Rejected,
    Refused,
    Unknown,
}

impl State {
    /// No further engine event is expected for the order.
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Filled
                | Self::Canceled
                | Self::Expired
                | Self::Denied
                | Self::Rejected
                | Self::Refused
        )
    }
}

/// The Gateway copies the engine's `status`; it computes no order transitions of its own.
impl From<OrderStatus> for State {
    fn from(status: OrderStatus) -> Self {
        match status {
            OrderStatus::Submitted => Self::Submitted,
            OrderStatus::Accepted => Self::Accepted,
            OrderStatus::Triggered => Self::Triggered,
            OrderStatus::PendingUpdate => Self::PendingUpdate,
            OrderStatus::PendingCancel => Self::PendingCancel,
            OrderStatus::PartiallyFilled => Self::PartiallyFilled,
            OrderStatus::Filled => Self::Filled,
            OrderStatus::Canceled => Self::Canceled,
            OrderStatus::Expired => Self::Expired,
            OrderStatus::Denied => Self::Denied,
            OrderStatus::Rejected => Self::Rejected,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum UnknownReason {
    EngineLinkLost,
    DeadlineExpired,
}

#[derive(Debug, Clone, Serialize)]
pub struct Fill {
    pub price: String,
    pub quantity: String,
    pub trade_id: Option<String>,
    pub position_id: Option<String>,
    pub ts_event: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct HistoryEntry {
    pub state: State,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ts_gateway: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ts_event: Option<u64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Order {
    pub command_id: String,
    pub account: String,
    pub symbol: String,
    pub side: String,
    pub order_type: String,
    pub quantity: String,
    pub price: Option<String>,
    pub trigger_price: Option<String>,
    pub state: State,
    pub client_order_id: Option<String>,
    pub venue_order_id: Option<String>,
    /// NautilusTrader's cumulative filled quantity and average price, from the last event that carried them.
    pub filled_quantity: Option<String>,
    pub avg_px: Option<String>,
    /// Every fill, in order.
    pub fills: Vec<Fill>,
    pub reason: Option<String>,
    pub unknown_reason: Option<UnknownReason>,
    pub late: bool,
    pub history: Vec<HistoryEntry>,
}

/// The validated parameters of a submit.
#[derive(Debug, Clone)]
pub struct NewOrder {
    pub command_id: String,
    pub account: String,
    pub symbol: String,
    pub side: String,
    pub order_type: String,
    pub quantity: String,
    pub price: Option<String>,
    pub trigger_price: Option<String>,
}

pub fn now_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

/// Outcome of [`OrderBook::submit`].
pub enum Submitted {
    /// Recorded as `forwarded`; the caller must now write it to the engine.
    New(Box<Order>),
    /// The `command_id` (case-insensitive) was seen before; nothing is forwarded.
    Duplicate(Box<Order>),
    /// The `command_id` is already used on a different account; nothing is returned or forwarded.
    Conflict,
    /// The engine link is down; nothing was recorded.
    LinkDown,
}

struct Inner {
    orders: Vec<Order>,
    by_command: HashMap<String, usize>,
    link_up: bool,
}

pub struct OrderBook {
    inner: Mutex<Inner>,
    hub: Hub,
}

fn topic(account: &str) -> String {
    format!("orders:{account}")
}

fn update_message(order: &Order) -> Value {
    json!({"type": "order_update", "order": order})
}

impl Inner {
    /// Applies an engine-sourced state. A terminal order ignores it; an `unknown` order takes it and is
    /// marked late. Returns the changed order.
    fn resolve(&mut self, idx: usize, state: State, ts_event: Option<u64>) -> Option<&mut Order> {
        let order = &mut self.orders[idx];
        if order.state.is_terminal() {
            return None;
        }
        if order.state == State::Unknown {
            order.late = true;
        }
        order.state = state;
        order.history.push(HistoryEntry {
            state,
            ts_gateway: None,
            ts_event,
        });
        Some(order)
    }

    fn mark_unknown(&mut self, idx: usize, reason: UnknownReason) -> Option<&mut Order> {
        let order = &mut self.orders[idx];
        if order.state.is_terminal() || order.state == State::Unknown {
            return None;
        }
        order.state = State::Unknown;
        order.unknown_reason = Some(reason);
        order.history.push(HistoryEntry {
            state: State::Unknown,
            ts_gateway: Some(now_ns()),
            ts_event: None,
        });
        Some(order)
    }
}

impl OrderBook {
    pub fn new(hub: Hub) -> Self {
        Self {
            inner: Mutex::new(Inner {
                orders: Vec::new(),
                by_command: HashMap::new(),
                link_up: false,
            }),
            hub,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn publish(&self, order: &Order) {
        self.hub
            .publish(&topic(&order.account), update_message(order));
    }

    pub fn set_link_up(&self) {
        self.lock().link_up = true;
    }

    pub fn link_is_up(&self) -> bool {
        self.lock().link_up
    }

    /// Records a new order as `forwarded`, returns the existing one for a repeated `command_id` on the same
    /// account, or reports a conflict when another account already used it.
    pub fn submit(&self, new: NewOrder) -> Submitted {
        let mut inner = self.lock();
        let key = new.command_id.to_ascii_lowercase();
        if let Some(&idx) = inner.by_command.get(&key) {
            // Idempotency is per account: a foreign order is never returned, only refused.
            return if inner.orders[idx].account == new.account {
                Submitted::Duplicate(Box::new(inner.orders[idx].clone()))
            } else {
                Submitted::Conflict
            };
        }
        if !inner.link_up {
            return Submitted::LinkDown;
        }
        let order = Order {
            command_id: new.command_id,
            account: new.account,
            symbol: new.symbol,
            side: new.side,
            order_type: new.order_type,
            quantity: new.quantity,
            price: new.price,
            trigger_price: new.trigger_price,
            state: State::Forwarded,
            client_order_id: None,
            venue_order_id: None,
            filled_quantity: None,
            avg_px: None,
            fills: Vec::new(),
            reason: None,
            unknown_reason: None,
            late: false,
            history: vec![HistoryEntry {
                state: State::Forwarded,
                ts_gateway: Some(now_ns()),
                ts_event: None,
            }],
        };
        let idx = inner.orders.len();
        inner.by_command.insert(key, idx);
        inner.orders.push(order.clone());
        self.publish(&order);
        Submitted::New(Box::new(order))
    }

    /// Orders of `account` in submission order.
    pub fn orders_of(&self, account: &str) -> Vec<Order> {
        self.lock()
            .orders
            .iter()
            .filter(|o| o.account == account)
            .cloned()
            .collect()
    }

    /// Subscribes and snapshots under one lock so no update is lost or duplicated between them.
    pub fn snapshot_and_subscribe(
        &self,
        account: &str,
    ) -> (
        Vec<Order>,
        tokio::sync::broadcast::Receiver<std::sync::Arc<Value>>,
    ) {
        let inner = self.lock();
        let rx = self.hub.subscribe(&topic(account));
        let orders = inner
            .orders
            .iter()
            .filter(|o| o.account == account)
            .cloned()
            .collect();
        (orders, rx)
    }

    /// The engine did not answer a forwarded order in time.
    pub fn deadline_expired(&self, command_id: &str) {
        let mut inner = self.lock();
        let Some(&idx) = inner.by_command.get(&command_id.to_ascii_lowercase()) else {
            return;
        };
        // `received` is not an order state: only submitted/denied/rejected/refused satisfy the deadline.
        if matches!(inner.orders[idx].state, State::Forwarded | State::Received)
            && let Some(order) = inner.mark_unknown(idx, UnknownReason::DeadlineExpired)
        {
            let order = order.clone();
            self.publish(&order);
        }
    }

    /// The engine connection closed: every order that is not terminal becomes unknown.
    pub fn link_lost(&self) {
        let mut inner = self.lock();
        inner.link_up = false;
        for idx in 0..inner.orders.len() {
            if let Some(order) = inner.mark_unknown(idx, UnknownReason::EngineLinkLost) {
                let order = order.clone();
                self.publish(&order);
            }
        }
    }

    /// Maps an engine message about an order (`command_received`, `order_event`, `error`).
    pub fn apply_engine(&self, msg: &EngineMessage) {
        let mut inner = self.lock();
        let lookup =
            |inner: &Inner, id: &str| inner.by_command.get(&id.to_ascii_lowercase()).copied();
        let changed = match msg {
            EngineMessage::CommandReceived {
                command_id,
                client_order_id,
                ..
            } => {
                let Some(idx) = lookup(&inner, command_id) else {
                    return;
                };
                inner.orders[idx].client_order_id = Some(client_order_id.clone());
                // Not an order state: it never resolves `unknown` and never moves a later state backwards.
                if inner.orders[idx].state == State::Forwarded {
                    inner.resolve(idx, State::Received, None).cloned()
                } else {
                    Some(inner.orders[idx].clone())
                }
            }
            EngineMessage::OrderEvent {
                status,
                command_id,
                client_order_id,
                venue_order_id,
                last_px,
                last_qty,
                trade_id,
                position_id,
                filled_qty,
                avg_px,
                reason,
                ts_event,
                ..
            } => {
                let Some(idx) = lookup(&inner, command_id) else {
                    return;
                };
                let state = State::from(*status);
                let Some(order) = inner.resolve(idx, state, Some(*ts_event)) else {
                    return;
                };
                order.client_order_id = Some(client_order_id.clone());
                if venue_order_id.is_some() {
                    order.venue_order_id = venue_order_id.clone();
                }
                if let (Some(price), Some(quantity)) = (last_px, last_qty) {
                    order.fills.push(Fill {
                        price: price.clone(),
                        quantity: quantity.clone(),
                        trade_id: trade_id.clone(),
                        position_id: position_id.clone(),
                        ts_event: *ts_event,
                    });
                }
                if filled_qty.is_some() {
                    order.filled_quantity = filled_qty.clone();
                }
                if avg_px.is_some() {
                    order.avg_px = avg_px.clone();
                }
                if reason.is_some() {
                    order.reason = reason.clone();
                }
                Some(order.clone())
            }
            EngineMessage::Error {
                command_id: Some(command_id),
                code,
                message,
            } => {
                let Some(idx) = lookup(&inner, command_id) else {
                    return;
                };
                let Some(order) = inner.resolve(idx, State::Refused, None) else {
                    return;
                };
                let code = serde_json::to_value(code)
                    .ok()
                    .and_then(|v| v.as_str().map(str::to_owned))
                    .unwrap_or_default();
                order.reason = Some(format!("{code}: {message}"));
                Some(order.clone())
            }
            _ => None,
        };
        if let Some(order) = changed {
            self.publish(&order);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tickbrew_proto::OrderEventKind;

    fn new_order(id: &str) -> NewOrder {
        NewOrder {
            command_id: id.into(),
            account: "SIM-001".into(),
            symbol: "SYN".into(),
            side: "buy".into(),
            order_type: "limit".into(),
            quantity: "1".into(),
            price: Some("99.75".into()),
            trigger_price: None,
        }
    }

    fn event(kind: OrderEventKind, status: OrderStatus, id: &str) -> EngineMessage {
        EngineMessage::OrderEvent {
            event: kind,
            status,
            command_id: id.into(),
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
            reason: None,
            ts_event: 5,
            ts_init: 5,
        }
    }

    #[test]
    fn late_event_resolves_unknown_and_marks_late() {
        let book = OrderBook::new(Hub::default());
        book.set_link_up();
        assert!(matches!(book.submit(new_order("AA")), Submitted::New(_)));
        book.link_lost();
        let o = &book.orders_of("SIM-001")[0];
        assert_eq!(o.state, State::Unknown);
        assert_eq!(o.unknown_reason, Some(UnknownReason::EngineLinkLost));
        book.apply_engine(&event(
            OrderEventKind::Accepted,
            OrderStatus::Accepted,
            "aa",
        ));
        let o = &book.orders_of("SIM-001")[0];
        assert_eq!((o.state, o.late), (State::Accepted, true));
    }

    #[test]
    fn a_command_id_on_another_account_is_a_conflict_that_returns_nothing() {
        let book = OrderBook::new(Hub::default());
        book.set_link_up();
        assert!(matches!(book.submit(new_order("aa")), Submitted::New(_)));
        let mut other = new_order("AA");
        other.account = "SIM-002".into();
        assert!(matches!(book.submit(other), Submitted::Conflict));
        assert!(book.orders_of("SIM-002").is_empty());
    }

    #[test]
    fn duplicate_is_case_insensitive_and_link_down_records_nothing() {
        let book = OrderBook::new(Hub::default());
        assert!(matches!(book.submit(new_order("aa")), Submitted::LinkDown));
        book.set_link_up();
        assert!(matches!(book.submit(new_order("aa")), Submitted::New(_)));
        assert!(matches!(
            book.submit(new_order("AA")),
            Submitted::Duplicate(_)
        ));
        assert_eq!(book.orders_of("SIM-001").len(), 1);
    }

    #[test]
    fn partial_fills_are_kept_in_order_and_the_order_stays_working() {
        let book = OrderBook::new(Hub::default());
        book.set_link_up();
        assert!(matches!(book.submit(new_order("aa")), Submitted::New(_)));
        let fill = |kind, status, qty: &str, filled: &str, leaves: &str, trade: &str, ts| {
            let EngineMessage::OrderEvent {
                event,
                status: st,
                command_id,
                account,
                symbol,
                client_order_id,
                ..
            } = event(kind, status, "aa")
            else {
                unreachable!()
            };
            EngineMessage::OrderEvent {
                event,
                status: st,
                command_id,
                account,
                symbol,
                client_order_id,
                venue_order_id: Some("SIM1-0-1".into()),
                last_px: Some("99.75".into()),
                last_qty: Some(qty.into()),
                trade_id: Some(trade.into()),
                position_id: Some("SYN.SIM1-TICKBREW-001".into()),
                filled_qty: Some(filled.into()),
                leaves_qty: Some(leaves.into()),
                avg_px: Some("99.75".into()),
                reason: None,
                ts_event: ts,
                ts_init: ts,
            }
        };
        book.apply_engine(&fill(
            OrderEventKind::PartiallyFilled,
            OrderStatus::PartiallyFilled,
            "4",
            "4",
            "6",
            "T-1",
            10,
        ));
        let o = &book.orders_of("SIM-001")[0];
        assert_eq!(o.state, State::PartiallyFilled);
        assert!(!o.state.is_terminal());
        assert_eq!(o.fills.len(), 1);
        assert_eq!(o.filled_quantity.as_deref(), Some("4"));
        book.apply_engine(&fill(
            OrderEventKind::Filled,
            OrderStatus::Filled,
            "6",
            "10",
            "0",
            "T-2",
            20,
        ));
        let o = &book.orders_of("SIM-001")[0];
        assert_eq!(o.state, State::Filled);
        let fills: Vec<_> = o
            .fills
            .iter()
            .map(|f| (f.quantity.as_str(), f.trade_id.as_deref(), f.ts_event))
            .collect();
        assert_eq!(fills, [("4", Some("T-1"), 10), ("6", Some("T-2"), 20)]);
        assert_eq!(o.filled_quantity.as_deref(), Some("10"));
        assert_eq!(o.avg_px.as_deref(), Some("99.75"));
    }

    #[test]
    fn the_engine_status_is_copied_for_triggered_orders() {
        let book = OrderBook::new(Hub::default());
        book.set_link_up();
        assert!(matches!(book.submit(new_order("aa")), Submitted::New(_)));
        book.apply_engine(&event(
            OrderEventKind::Triggered,
            OrderStatus::Triggered,
            "aa",
        ));
        assert_eq!(book.orders_of("SIM-001")[0].state, State::Triggered);
    }
}
