//! Order tracking. The Gateway records what it forwarded and what the engine reported; every state other than
//! `forwarded`, `refused`, `superseded` and `unknown` comes from an engine message. Nothing is ever resent.
//! A cancel or modify is a `<command>` of its order (`docs/gateway-api-v1.md`) with a state of its own.

use std::{collections::HashMap, sync::Mutex};

use serde::Serialize;
use serde_json::{Value, json};
use tickbrew_proto::{EngineMessage, OrderEventKind, OrderStatus};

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

/// What a command asks of its order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandOp {
    Cancel,
    Modify,
}

impl CommandOp {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Cancel => "cancel",
            Self::Modify => "modify",
        }
    }
}

/// State of a cancel or modify (`docs/gateway-api-v1.md` § `<command>`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandState {
    Forwarded,
    Received,
    Pending,
    Applied,
    Rejected,
    Refused,
    Superseded,
    Unknown,
}

impl CommandState {
    /// Still waiting for an authoritative answer, and not given up on.
    fn is_open(self) -> bool {
        matches!(self, Self::Forwarded | Self::Received | Self::Pending)
    }
}

/// The values a modify asks for; absent ones are `null`.
#[derive(Debug, Clone, Serialize)]
pub struct Requested {
    pub quantity: Option<String>,
    pub price: Option<String>,
    pub trigger_price: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CommandHistoryEntry {
    pub state: CommandState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ts_gateway: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ts_event: Option<u64>,
}

/// A cancel or modify of an order.
#[derive(Debug, Clone, Serialize)]
pub struct Command {
    pub command_id: String,
    pub op: CommandOp,
    /// A modify's values; `null` for a cancel.
    pub requested: Option<Requested>,
    pub state: CommandState,
    pub reason: Option<String>,
    pub unknown_reason: Option<UnknownReason>,
    pub late: bool,
    pub history: Vec<CommandHistoryEntry>,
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
    /// Every cancel and modify of the order, in the order they were sent.
    pub commands: Vec<Command>,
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
    /// The `command_id` (case-insensitive) was seen before as this submit; nothing is forwarded.
    Duplicate(Box<Order>),
    /// The `command_id` is already used on a different account, or for a cancel or modify; nothing is returned
    /// or forwarded.
    Conflict,
    /// The engine link is down; nothing was recorded.
    LinkDown,
}

/// Outcome of [`OrderBook::dispatch`].
pub enum Dispatched {
    /// Recorded as `forwarded`; the caller must now write it to the engine.
    New(Box<Order>, Box<Command>),
    /// The same `command_id` was already used for this operation on this order; nothing is forwarded.
    Duplicate(Box<Order>, Box<Command>),
    /// The `command_id` is already used for anything else; nothing is returned or forwarded.
    Conflict,
    /// The account has no such order.
    NotFound,
    /// The order's state forbids the command; the message says why. Nothing is forwarded.
    Refused(String),
    /// The engine link is down; nothing was recorded.
    LinkDown,
}

struct Inner {
    orders: Vec<Order>,
    /// Lower-case `command_id` of a submit -> its order.
    by_command: HashMap<String, usize>,
    /// Lower-case `command_id` of a cancel or modify -> (its order, its place in the order's `commands`).
    by_sub_command: HashMap<String, (usize, usize)>,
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

fn key(command_id: &str) -> String {
    command_id.to_ascii_lowercase()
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

    /// Moves a command to a state the engine or the Gateway decided. A command settled by an authoritative
    /// answer (`applied`, `rejected`, `refused`) or by supersession never moves again; `received` only follows
    /// `forwarded` (it is not an answer: it never resolves `unknown` and never moves `pending` back); `unknown`
    /// follows `forwarded` or `received` (a command that is `pending` was sent to the venue, so the deadline
    /// never doubts it) and, only when the engine link is lost, `pending` too. An authoritative answer after `unknown` marks the command `late`. Returns
    /// whether the command changed.
    fn move_command(
        &mut self,
        at: (usize, usize),
        state: CommandState,
        reason: Option<String>,
        unknown_reason: Option<UnknownReason>,
        ts_event: Option<u64>,
    ) -> bool {
        let command = &mut self.orders[at.0].commands[at.1];
        let allowed = match state {
            CommandState::Received => command.state == CommandState::Forwarded,
            CommandState::Unknown => {
                matches!(
                    command.state,
                    CommandState::Forwarded | CommandState::Received
                ) || (command.state == CommandState::Pending
                    && matches!(unknown_reason, Some(UnknownReason::EngineLinkLost)))
            }
            CommandState::Pending => {
                command.state.is_open() && command.state != CommandState::Pending
                    || command.state == CommandState::Unknown
            }
            CommandState::Applied | CommandState::Rejected | CommandState::Refused => {
                command.state.is_open() || command.state == CommandState::Unknown
            }
            CommandState::Superseded => command.state.is_open(),
            CommandState::Forwarded => false,
        };
        if !allowed {
            return false;
        }
        if command.state == CommandState::Unknown {
            command.late = true;
        }
        command.state = state;
        if reason.is_some() {
            command.reason = reason;
        }
        if unknown_reason.is_some() {
            command.unknown_reason = unknown_reason;
        }
        command.history.push(CommandHistoryEntry {
            state,
            ts_gateway: ts_event.is_none().then(now_ns),
            ts_event,
        });
        true
    }

    /// An order that reached a terminal state: its commands still waiting for an answer had no effect the
    /// Gateway can observe.
    fn supersede_open_commands(&mut self, idx: usize, ts_event: Option<u64>) {
        for c in 0..self.orders[idx].commands.len() {
            if self.orders[idx].commands[c].state.is_open() {
                self.move_command((idx, c), CommandState::Superseded, None, None, ts_event);
            }
        }
    }

    fn command_at(&self, command_id: &str) -> Option<(usize, usize)> {
        self.by_sub_command.get(&key(command_id)).copied()
    }
}

impl OrderBook {
    pub fn new(hub: Hub) -> Self {
        Self {
            inner: Mutex::new(Inner {
                orders: Vec::new(),
                by_command: HashMap::new(),
                by_sub_command: HashMap::new(),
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
    /// account, or reports a conflict when another account, or a cancel or modify, already used it.
    pub fn submit(&self, new: NewOrder) -> Submitted {
        let mut inner = self.lock();
        let key = key(&new.command_id);
        if inner.by_sub_command.contains_key(&key) {
            return Submitted::Conflict;
        }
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
            commands: Vec::new(),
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

    /// The order `account` submitted with `command_id` (case-insensitive).
    pub fn order_of_account(&self, account: &str, command_id: &str) -> Option<Order> {
        let inner = self.lock();
        let idx = *inner.by_command.get(&key(command_id))?;
        (inner.orders[idx].account == account).then(|| inner.orders[idx].clone())
    }

    /// Records a cancel or modify of the order `account` submitted with `order_command_id`, subject to the
    /// rules of `docs/gateway-api-v1.md` (§ Command ids and § `/accounts/<id>/orders/<order command_id>`):
    /// a repeat of the same operation on the same order is returned; any other use of the `command_id` is a
    /// conflict; a terminal order, a modify of an `unknown` order and a second command of the same operation
    /// still `forwarded` or `received` are refused. Everything is decided under one lock, so two racing
    /// commands cannot both be forwarded.
    pub fn dispatch(
        &self,
        account: &str,
        order_command_id: &str,
        op: CommandOp,
        command_id: &str,
        requested: Option<Requested>,
    ) -> Dispatched {
        let mut inner = self.lock();
        let Some(&idx) = inner.by_command.get(&key(order_command_id)) else {
            return Dispatched::NotFound;
        };
        if inner.orders[idx].account != account {
            return Dispatched::NotFound;
        }
        let id_key = key(command_id);
        if inner.by_command.contains_key(&id_key) {
            return Dispatched::Conflict;
        }
        if let Some((o, c)) = inner.by_sub_command.get(&id_key).copied() {
            // Idempotent only for the same operation on the same order of this account.
            return if o == idx && inner.orders[o].commands[c].op == op {
                Dispatched::Duplicate(
                    Box::new(inner.orders[o].clone()),
                    Box::new(inner.orders[o].commands[c].clone()),
                )
            } else {
                Dispatched::Conflict
            };
        }
        let order = &inner.orders[idx];
        if order.state.is_terminal() {
            return Dispatched::Refused(format!(
                "the order is {}: it cannot be {}",
                serde_json::to_value(order.state)
                    .ok()
                    .and_then(|v| v.as_str().map(str::to_owned))
                    .unwrap_or_default(),
                if op == CommandOp::Cancel {
                    "canceled"
                } else {
                    "modified"
                }
            ));
        }
        if op == CommandOp::Modify && order.state == State::Unknown {
            return Dispatched::Refused(
                "the order is unknown: it cannot be modified until its state is established".into(),
            );
        }
        if order.commands.iter().any(|c| {
            c.op == op && matches!(c.state, CommandState::Forwarded | CommandState::Received)
        }) {
            return Dispatched::Refused(format!(
                "a {} of this order is already in flight",
                op.as_str()
            ));
        }
        if !inner.link_up {
            return Dispatched::LinkDown;
        }
        let command = Command {
            command_id: command_id.to_owned(),
            op,
            requested,
            state: CommandState::Forwarded,
            reason: None,
            unknown_reason: None,
            late: false,
            history: vec![CommandHistoryEntry {
                state: CommandState::Forwarded,
                ts_gateway: Some(now_ns()),
                ts_event: None,
            }],
        };
        let c = inner.orders[idx].commands.len();
        inner.orders[idx].commands.push(command.clone());
        inner.by_sub_command.insert(id_key, (idx, c));
        let order = inner.orders[idx].clone();
        self.publish(&order);
        Dispatched::New(Box::new(order), Box::new(command))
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
        let Some(&idx) = inner.by_command.get(&key(command_id)) else {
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

    /// The engine did not answer a forwarded cancel or modify in time: the command is `unknown`; the order
    /// keeps the last state the engine reported.
    pub fn command_deadline_expired(&self, command_id: &str) {
        let mut inner = self.lock();
        let Some(at) = inner.command_at(command_id) else {
            return;
        };
        if inner.move_command(
            at,
            CommandState::Unknown,
            None,
            Some(UnknownReason::DeadlineExpired),
            None,
        ) {
            let order = inner.orders[at.0].clone();
            self.publish(&order);
        }
    }

    /// The engine connection closed: every order that is not terminal becomes unknown, and so does every
    /// command still waiting for an answer.
    pub fn link_lost(&self) {
        let mut inner = self.lock();
        inner.link_up = false;
        for idx in 0..inner.orders.len() {
            let mut changed = inner
                .mark_unknown(idx, UnknownReason::EngineLinkLost)
                .is_some();
            for c in 0..inner.orders[idx].commands.len() {
                if inner.orders[idx].commands[c].state.is_open() {
                    changed |= inner.move_command(
                        (idx, c),
                        CommandState::Unknown,
                        None,
                        Some(UnknownReason::EngineLinkLost),
                        None,
                    );
                }
            }
            if changed {
                let order = inner.orders[idx].clone();
                self.publish(&order);
            }
        }
    }

    /// Maps an engine message about an order or one of its commands (`command_received`, `order_event`,
    /// `error`).
    pub fn apply_engine(&self, msg: &EngineMessage) {
        let mut inner = self.lock();
        let changed = match msg {
            EngineMessage::CommandReceived {
                command_id,
                client_order_id,
                ..
            } => {
                if let Some(&idx) = inner.by_command.get(&key(command_id)) {
                    inner.orders[idx].client_order_id = Some(client_order_id.clone());
                    // Not an order state: it never resolves `unknown` and never moves a later state backwards.
                    if inner.orders[idx].state == State::Forwarded {
                        inner.resolve(idx, State::Received, None).cloned()
                    } else {
                        Some(inner.orders[idx].clone())
                    }
                } else if let Some(at) = inner.command_at(command_id) {
                    inner
                        .move_command(at, CommandState::Received, None, None, None)
                        .then(|| inner.orders[at.0].clone())
                } else {
                    return;
                }
            }
            EngineMessage::OrderEvent {
                event,
                status,
                command_id,
                cause_command_id,
                client_order_id,
                venue_order_id,
                last_px,
                last_qty,
                trade_id,
                position_id,
                filled_qty,
                avg_px,
                quantity,
                price,
                trigger_price,
                reason,
                ts_event,
                ..
            } => {
                let Some(&idx) = inner.by_command.get(&key(command_id)) else {
                    return;
                };
                let state = State::from(*status);
                if inner.resolve(idx, state, Some(*ts_event)).is_none() {
                    return;
                }
                let order = &mut inner.orders[idx];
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
                // A refused cancel or modify is the command's reason, never the order's.
                let command_refusal = matches!(
                    event,
                    OrderEventKind::ModifyRejected | OrderEventKind::CancelRejected
                );
                if reason.is_some() && !command_refusal {
                    order.reason = reason.clone();
                }
                if *event == OrderEventKind::Updated {
                    if let Some(quantity) = quantity {
                        order.quantity = quantity.clone();
                    }
                    if price.is_some() {
                        order.price = price.clone();
                    }
                    if trigger_price.is_some() {
                        order.trigger_price = trigger_price.clone();
                    }
                }
                if let Some(at) = cause_command_id
                    .as_deref()
                    .and_then(|cause| inner.command_at(cause))
                {
                    let (to, why) = match event {
                        OrderEventKind::PendingCancel | OrderEventKind::PendingUpdate => {
                            (CommandState::Pending, None)
                        }
                        OrderEventKind::Canceled | OrderEventKind::Updated => {
                            (CommandState::Applied, None)
                        }
                        OrderEventKind::CancelRejected | OrderEventKind::ModifyRejected => {
                            (CommandState::Rejected, reason.clone())
                        }
                        _ => (CommandState::Pending, None),
                    };
                    if !matches!(
                        event,
                        OrderEventKind::PendingCancel
                            | OrderEventKind::PendingUpdate
                            | OrderEventKind::Canceled
                            | OrderEventKind::Updated
                            | OrderEventKind::CancelRejected
                            | OrderEventKind::ModifyRejected
                    ) {
                        // An event that answers no command (a fill, say) never moves one.
                    } else {
                        inner.move_command(at, to, why, None, Some(*ts_event));
                    }
                }
                if inner.orders[idx].state.is_terminal() {
                    inner.supersede_open_commands(idx, Some(*ts_event));
                }
                Some(inner.orders[idx].clone())
            }
            EngineMessage::Error {
                command_id: Some(command_id),
                code,
                message,
            } => {
                let code = serde_json::to_value(code)
                    .ok()
                    .and_then(|v| v.as_str().map(str::to_owned))
                    .unwrap_or_default();
                if let Some(&idx) = inner.by_command.get(&key(command_id)) {
                    let Some(order) = inner.resolve(idx, State::Refused, None) else {
                        return;
                    };
                    order.reason = Some(format!("{code}: {message}"));
                    Some(order.clone())
                } else if let Some(at) = inner.command_at(command_id) {
                    // The command never reached NautilusTrader; the order is exactly as it was.
                    inner
                        .move_command(
                            at,
                            CommandState::Refused,
                            Some(format!("{code}: {message}")),
                            None,
                            None,
                        )
                        .then(|| inner.orders[at.0].clone())
                } else {
                    return;
                }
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
            cause_command_id: None,
            quantity: None,
            price: None,
            trigger_price: None,
            ts_event: 5,
            ts_init: 5,
        }
    }

    fn cause(
        kind: OrderEventKind,
        status: OrderStatus,
        cause: &str,
        reason: Option<&str>,
    ) -> EngineMessage {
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
            venue_order_id: None,
            last_px: None,
            last_qty: None,
            trade_id: None,
            position_id: None,
            filled_qty: None,
            leaves_qty: None,
            avg_px: None,
            reason: reason.map(str::to_owned),
            cause_command_id: Some(cause.into()),
            quantity: (kind == OrderEventKind::Updated).then(|| "5".into()),
            price: (kind == OrderEventKind::Updated).then(|| "99.50".into()),
            trigger_price: None,
            ts_event: 9,
            ts_init: 9,
        }
    }

    fn working(book: &OrderBook) {
        book.set_link_up();
        assert!(matches!(book.submit(new_order("aa")), Submitted::New(_)));
        book.apply_engine(&event(
            OrderEventKind::Accepted,
            OrderStatus::Accepted,
            "aa",
        ));
    }

    fn cancel(book: &OrderBook, id: &str) -> Dispatched {
        book.dispatch("SIM-001", "AA", CommandOp::Cancel, id, None)
    }

    fn modify(book: &OrderBook, id: &str) -> Dispatched {
        let requested = Requested {
            quantity: Some("5".into()),
            price: Some("99.50".into()),
            trigger_price: None,
        };
        book.dispatch("SIM-001", "aa", CommandOp::Modify, id, Some(requested))
    }

    fn the_command(book: &OrderBook, i: usize) -> Command {
        book.orders_of("SIM-001")[0].commands[i].clone()
    }

    #[test]
    fn a_cancel_is_forwarded_then_applied_by_the_canceled_event() {
        let book = OrderBook::new(Hub::default());
        working(&book);
        assert!(matches!(cancel(&book, "c1"), Dispatched::New(..)));
        assert!(matches!(cancel(&book, "C1"), Dispatched::Duplicate(..)));
        assert_eq!(the_command(&book, 0).state, CommandState::Forwarded);
        book.apply_engine(&EngineMessage::CommandReceived {
            command_id: "c1".into(),
            client_order_id: "O-1".into(),
            duplicate: false,
        });
        assert_eq!(the_command(&book, 0).state, CommandState::Received);
        book.apply_engine(&cause(
            OrderEventKind::Canceled,
            OrderStatus::Canceled,
            "c1",
            None,
        ));
        let o = &book.orders_of("SIM-001")[0];
        assert_eq!(o.state, State::Canceled);
        let states: Vec<_> = o.commands[0].history.iter().map(|h| h.state).collect();
        assert_eq!(
            states,
            [
                CommandState::Forwarded,
                CommandState::Received,
                CommandState::Applied
            ]
        );
        assert!(!o.commands[0].late);
        // A terminal order refuses everything, a repeat of the same command still answers.
        assert!(matches!(cancel(&book, "c2"), Dispatched::Refused(_)));
        assert!(matches!(modify(&book, "m1"), Dispatched::Refused(_)));
        assert!(matches!(cancel(&book, "c1"), Dispatched::Duplicate(..)));
    }

    #[test]
    fn command_ids_are_unique_across_submit_cancel_and_modify() {
        let book = OrderBook::new(Hub::default());
        working(&book);
        assert!(matches!(cancel(&book, "c1"), Dispatched::New(..)));
        assert!(matches!(modify(&book, "c1"), Dispatched::Conflict));
        assert!(matches!(cancel(&book, "AA"), Dispatched::Conflict));
        assert!(matches!(book.submit(new_order("c1")), Submitted::Conflict));
        let other = book.dispatch("SIM-002", "aa", CommandOp::Cancel, "c9", None);
        assert!(matches!(other, Dispatched::NotFound));
        assert_eq!(book.orders_of("SIM-001")[0].commands.len(), 1);
    }

    #[test]
    fn a_second_command_of_the_same_op_waits_until_the_first_is_answered() {
        let book = OrderBook::new(Hub::default());
        working(&book);
        assert!(matches!(modify(&book, "m1"), Dispatched::New(..)));
        assert!(matches!(modify(&book, "m2"), Dispatched::Refused(_)));
        assert!(matches!(cancel(&book, "c1"), Dispatched::New(..)));
        book.apply_engine(&cause(
            OrderEventKind::Updated,
            OrderStatus::Accepted,
            "m1",
            None,
        ));
        let o = &book.orders_of("SIM-001")[0];
        assert_eq!(o.commands[0].state, CommandState::Applied);
        assert_eq!(
            (o.quantity.as_str(), o.price.as_deref()),
            ("5", Some("99.50"))
        );
        assert!(matches!(modify(&book, "m2"), Dispatched::New(..)));
    }

    #[test]
    fn a_rejected_modify_keeps_the_order_state_and_its_reason_out_of_the_order() {
        let book = OrderBook::new(Hub::default());
        working(&book);
        assert!(matches!(modify(&book, "m1"), Dispatched::New(..)));
        book.apply_engine(&cause(
            OrderEventKind::ModifyRejected,
            OrderStatus::Accepted,
            "m1",
            Some("in the market"),
        ));
        let o = &book.orders_of("SIM-001")[0];
        assert_eq!(o.state, State::Accepted);
        assert_eq!(o.reason, None);
        assert_eq!(o.commands[0].state, CommandState::Rejected);
        assert_eq!(o.commands[0].reason.as_deref(), Some("in the market"));
    }

    #[test]
    fn an_engine_error_refuses_the_command_and_leaves_the_order() {
        let book = OrderBook::new(Hub::default());
        working(&book);
        assert!(matches!(cancel(&book, "c1"), Dispatched::New(..)));
        book.apply_engine(&EngineMessage::Error {
            command_id: Some("c1".into()),
            code: tickbrew_proto::ErrorCode::InvalidState,
            message: "closed".into(),
        });
        let o = &book.orders_of("SIM-001")[0];
        assert_eq!(o.state, State::Accepted);
        assert_eq!(o.commands[0].state, CommandState::Refused);
        assert!(o.commands[0].reason.as_deref().unwrap().contains("closed"));
    }

    #[test]
    fn deadline_and_link_loss_make_a_command_unknown_and_the_order_keeps_its_state() {
        let book = OrderBook::new(Hub::default());
        working(&book);
        assert!(matches!(cancel(&book, "c1"), Dispatched::New(..)));
        book.command_deadline_expired("C1");
        let o = &book.orders_of("SIM-001")[0];
        assert_eq!(o.state, State::Accepted);
        assert_eq!(o.commands[0].state, CommandState::Unknown);
        assert_eq!(
            o.commands[0].unknown_reason,
            Some(UnknownReason::DeadlineExpired)
        );
        // A cancel of an order that is not unknown but has an unknown cancel may be sent again; modify too.
        assert!(matches!(modify(&book, "m1"), Dispatched::New(..)));
        book.link_lost();
        let o = &book.orders_of("SIM-001")[0];
        assert_eq!(o.state, State::Unknown);
        assert_eq!(o.commands[1].state, CommandState::Unknown);
        assert_eq!(
            o.commands[1].unknown_reason,
            Some(UnknownReason::EngineLinkLost)
        );
        // Late authoritative answer: the command takes it and is marked late.
        book.apply_engine(&cause(
            OrderEventKind::Canceled,
            OrderStatus::Canceled,
            "c1",
            None,
        ));
        let o = &book.orders_of("SIM-001")[0];
        assert_eq!(o.commands[0].state, CommandState::Applied);
        assert!(o.commands[0].late);
        assert_eq!(o.state, State::Canceled);
    }

    #[test]
    fn a_pending_command_becomes_unknown_on_link_loss_but_never_on_the_deadline() {
        let book = OrderBook::new(Hub::default());
        working(&book);
        assert!(matches!(cancel(&book, "c1"), Dispatched::New(..)));
        book.apply_engine(&cause(
            OrderEventKind::PendingCancel,
            OrderStatus::PendingCancel,
            "c1",
            None,
        ));
        assert_eq!(the_command(&book, 0).state, CommandState::Pending);
        book.command_deadline_expired("c1");
        assert_eq!(the_command(&book, 0).state, CommandState::Pending);
        book.link_lost();
        let c = the_command(&book, 0);
        assert_eq!(c.state, CommandState::Unknown);
        assert_eq!(c.unknown_reason, Some(UnknownReason::EngineLinkLost));
    }

    #[test]
    fn a_late_command_received_that_changes_nothing_publishes_nothing() {
        let hub = Hub::default();
        let book = OrderBook::new(hub.clone());
        working(&book);
        assert!(matches!(cancel(&book, "c1"), Dispatched::New(..)));
        book.apply_engine(&cause(
            OrderEventKind::PendingCancel,
            OrderStatus::PendingCancel,
            "c1",
            None,
        ));
        let mut watcher = hub.subscribe(&topic("SIM-001"));
        book.apply_engine(&EngineMessage::CommandReceived {
            command_id: "c1".into(),
            client_order_id: "O-1".into(),
            duplicate: false,
        });
        assert_eq!(the_command(&book, 0).state, CommandState::Pending);
        assert!(watcher.try_recv().is_err());
    }

    #[test]
    fn a_cancel_of_an_unknown_order_is_forwarded_and_a_modify_is_refused() {
        let book = OrderBook::new(Hub::default());
        working(&book);
        book.link_lost();
        book.set_link_up();
        assert!(matches!(modify(&book, "m1"), Dispatched::Refused(_)));
        assert!(matches!(cancel(&book, "c1"), Dispatched::New(..)));
    }

    #[test]
    fn an_order_that_ends_for_another_cause_supersedes_its_open_commands() {
        let book = OrderBook::new(Hub::default());
        working(&book);
        assert!(matches!(cancel(&book, "c1"), Dispatched::New(..)));
        book.apply_engine(&event(OrderEventKind::Filled, OrderStatus::Filled, "aa"));
        let c = the_command(&book, 0);
        assert_eq!(c.state, CommandState::Superseded);
        assert_eq!(c.history.last().unwrap().state, CommandState::Superseded);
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
                cause_command_id: None,
                quantity: None,
                price: None,
                trigger_price: None,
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
