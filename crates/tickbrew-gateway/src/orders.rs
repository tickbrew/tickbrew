//! Order tracking. The Gateway records what it forwarded and what the engine reported; every state other than
//! `forwarded`, `refused`, `superseded` and `unknown` comes from an engine message. Nothing is ever resent.
//! A cancel or modify is a `<command>` of its order (`docs/gateway-api-v1.md`) with a state of its own.

use std::{
    collections::{HashMap, HashSet},
    sync::Mutex,
};

use serde::Serialize;
use serde_json::{Value, json};
use tickbrew_proto::{
    ConversionRoute, ConversionStage, Custody, EngineMessage, NettingLeg, NettingLegKind,
    NettingLegStatus, OrderEventKind, OrderStatus, PositionSide, Side, StopInMarket,
};

use crate::module::Hub;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Forwarded,
    Received,
    Submitted,
    Accepted,
    Triggered,
    /// Held by the engine's `OrderEmulator` (local custody).
    Emulated,
    /// Released by the emulator to the venue.
    Released,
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
    /// A netting intent with a leg that has not ended.
    Working,
    /// A netting intent that ended without doing all of its plan.
    Incomplete,
    /// A leg of a netting intent that the engine never sent; never the state of an order.
    NotSent,
}

impl State {
    /// A working close reserves its position; an unknown outcome allows a manual retry.
    fn is_working(self) -> bool {
        !self.is_terminal() && self != Self::Unknown
    }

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
                | Self::Incomplete
                | Self::NotSent
        )
    }

    /// The venue's or NautilusTrader's final word on an order.
    fn has_ended(self) -> bool {
        matches!(
            self,
            Self::Filled | Self::Canceled | Self::Expired | Self::Denied | Self::Rejected
        )
    }

    /// A leg nothing more is waited for.
    fn is_settled(self) -> bool {
        self.has_ended() || matches!(self, Self::Unknown | Self::NotSent)
    }
}

/// The Gateway copies the engine's `status`; it computes no order transitions of its own.
impl From<OrderStatus> for State {
    fn from(status: OrderStatus) -> Self {
        match status {
            OrderStatus::Submitted => Self::Submitted,
            OrderStatus::Accepted => Self::Accepted,
            OrderStatus::Triggered => Self::Triggered,
            OrderStatus::Emulated => Self::Emulated,
            OrderStatus::Released => Self::Released,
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
    EngineRestarted,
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
    /// A modify that moved a stop's trigger into the market and began converting the order.
    Converted,
    Superseded,
    Unknown,
}

impl CommandState {
    /// Still waiting for an authoritative answer, and not given up on.
    fn is_open(self) -> bool {
        matches!(self, Self::Forwarded | Self::Received | Self::Pending)
    }
}

/// The values a modify asks for; absent ones are `null`, and the `stop_in_market` that applies to it.
#[derive(Debug, Clone, Serialize)]
pub struct Requested {
    pub quantity: Option<String>,
    pub price: Option<String>,
    pub trigger_price: Option<String>,
    pub stop_in_market: StopInMarket,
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

/// The `netting_plan` of an intent, as the engine announced it, and why it stopped if it did.
#[derive(Debug, Clone, Serialize)]
pub struct Plan {
    pub command_id: String,
    pub account: String,
    pub symbol: String,
    pub virtual_id: String,
    pub origin: String,
    pub side: Option<Side>,
    pub quantity: String,
    pub legs: Vec<NettingLeg>,
    pub cut: Option<String>,
    pub ts_event: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stopped: Option<String>,
}

/// One real order of an intent with what the engine reported about it.
#[derive(Debug, Clone, Serialize)]
pub struct Leg {
    pub client_order_id: String,
    pub kind: NettingLegKind,
    /// `None` only for a child order without a plan whose lines never named it.
    pub side: Option<Side>,
    pub position_id: Option<String>,
    pub quantity: String,
    pub status: Option<State>,
    pub filled_quantity: Option<String>,
    pub avg_px: Option<String>,
    pub reason: Option<String>,
    /// Why the leg is `unknown`, so that the record can say it again.
    #[serde(skip)]
    unknown_reason: Option<UnknownReason>,
}

impl Leg {
    fn is_settled(&self) -> bool {
        self.status.is_some_and(State::is_settled)
    }
}

/// The netting part of an intent's record.
#[derive(Debug, Clone, Serialize)]
pub struct Netting {
    /// `None` when the Gateway was never given the intent's plan (several child orders or a
    /// stopped `netting_status` after restart without a remembered plan).
    pub plan: Option<Plan>,
    pub legs: Vec<Leg>,
    pub status: State,
    /// Why the plan stopped when `plan` is `None` (no plan is fabricated).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stopped: Option<String>,
}

impl Netting {
    fn leg(&mut self, client_order_id: &str) -> Option<&mut Leg> {
        self.legs
            .iter_mut()
            .find(|l| l.client_order_id == client_order_id)
    }

    /// The legs that decide the outcome: a `cut` leg never counts.
    fn counted(&self) -> impl Iterator<Item = &Leg> {
        self.legs.iter().filter(|l| l.kind != NettingLegKind::Cut)
    }

    fn outcome(&self) -> State {
        if !self.counted().all(Leg::is_settled) {
            State::Working
        } else if self.counted().any(|l| l.status == Some(State::Unknown)) {
            State::Unknown
        } else if self.stopped.is_some()
            || self.plan.as_ref().is_some_and(|p| p.stopped.is_some())
            || self.counted().any(|l| l.status != Some(State::Filled))
        {
            State::Incomplete
        } else {
            State::Filled
        }
    }
}

/// The virtual position a `close` or `keep` command acts on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VirtualTarget {
    pub virtual_id: String,
    /// The side a `keep` keeps; `None` for a close.
    pub keep: Option<PositionSide>,
}

impl VirtualTarget {
    /// A close closes the virtual position; a keep leaves it open.
    pub fn closes_position(&self) -> Option<String> {
        self.keep.is_none().then(|| self.virtual_id.clone())
    }
}

/// The exact sum of two decimal strings, with the decimals of the longer one.
fn add_decimals(a: &str, b: &str) -> String {
    let split = |s: &str| {
        let (whole, fraction) = s.split_once('.').unwrap_or((s, ""));
        (whole.to_owned(), fraction.to_owned())
    };
    let ((a_whole, a_fraction), (b_whole, b_fraction)) = (split(a), split(b));
    let scale = a_fraction.len().max(b_fraction.len());
    let units = |whole: &str, fraction: &str| {
        format!("{whole}{fraction:0<scale$}")
            .parse::<u128>()
            .unwrap_or_default()
    };
    let sum = units(&a_whole, &a_fraction).saturating_add(units(&b_whole, &b_fraction));
    if scale == 0 {
        return sum.to_string();
    }
    let digits = format!("{sum:0>width$}", width = scale + 1);
    let (whole, fraction) = digits.split_at(digits.len() - scale);
    format!("{whole}.{fraction}")
}

#[derive(Debug, Clone, Serialize)]
pub struct Order {
    pub command_id: String,
    /// The canonical name of the order's account (`adapter:/...`); the key the book files orders under.
    #[serde(rename = "path")]
    pub account: String,
    pub symbol: String,
    /// The NautilusTrader kind of the order's instrument (`cfd`, `currency_pair`, ...): with the symbol it names
    /// the instrument. Internal: the order record on the wire has no such field.
    #[serde(skip)]
    pub kind: String,
    /// `null` for a close of both sides of a mixed virtual position.
    pub side: Option<String>,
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
    /// The choice resolved for the submit (for a market order a conversion created, the choice that made it);
    /// `null` for a local order or a position close, to which it does not apply.
    pub stop_in_market: Option<StopInMarket>,
    /// `true` for a closing order or a market order created by a `together` conversion.
    pub reduce_only: bool,
    /// The `position_id` of the position this order closes.
    pub closes_position: Option<String>,
    /// The `command_id` of the stop this market order replaced.
    pub converted_from: Option<String>,
    /// The `command_id` of the market order this stop became.
    pub converted_to: Option<String>,
    /// `local` while the engine holds the order, `venue` otherwise: the submit's value at first, then the
    /// `custody` of the engine's last `order_event` (kept when the order becomes `unknown`).
    pub custody: Custody,
    /// Every cancel and modify of the order, in the order they were sent.
    pub commands: Vec<Command>,
    pub history: Vec<HistoryEntry>,
    /// Present once a netting intent has its plan.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub netting: Option<Netting>,
    #[serde(skip)]
    virtual_target: Option<VirtualTarget>,
    /// Whether the order appears in `<account>/orders`; `false` after a simulated engine restart
    /// settled it as gone (`engine_restarted`), while `<account>/orders/<command_id>` still reads it.
    #[serde(skip)]
    listed: bool,
    /// `run_id` of the engine connection in which this record was created or last reported.
    #[serde(skip)]
    run_id: Option<String>,
}

impl Order {
    /// What the record says about its only child order, as a leg.
    fn own_leg(&self, client_order_id: &str) -> Leg {
        Leg {
            client_order_id: client_order_id.to_owned(),
            kind: if self.closes_position.is_some() {
                NettingLegKind::Close
            } else {
                NettingLegKind::Entry
            },
            side: self.side.as_deref().and_then(parse_side),
            position_id: self.closes_position.clone(),
            quantity: self.quantity.clone(),
            status: (!matches!(self.state, State::Forwarded | State::Received))
                .then_some(self.state),
            filled_quantity: self.filled_quantity.clone(),
            avg_px: self.avg_px.clone(),
            reason: self.reason.clone(),
            unknown_reason: self.unknown_reason.filter(|_| self.state == State::Unknown),
        }
    }

    /// Whether a close of the real position `position_id` must wait for this record.
    fn reserves(&self, position_id: &str) -> bool {
        if !self.listed {
            return false;
        }
        match &self.netting {
            Some(netting) => {
                self.state != State::Refused
                    && netting.legs.iter().any(|leg| {
                        leg.kind == NettingLegKind::Close
                            && leg.position_id.as_deref() == Some(position_id)
                            && !leg.is_settled()
                    })
            }
            None => self.closes_position.as_deref() == Some(position_id) && self.state.is_working(),
        }
    }
}

fn parse_side(side: &str) -> Option<Side> {
    match side {
        "buy" => Some(Side::Buy),
        "sell" => Some(Side::Sell),
        _ => None,
    }
}

fn side_name(side: Side) -> &'static str {
    match side {
        Side::Buy => "buy",
        Side::Sell => "sell",
    }
}

/// An order event may only report the quantities filled and remaining: one of them is the order's quantity
/// when it is the whole of it, otherwise it is left unspecified.
fn reported_quantity(
    quantity: Option<&String>,
    state: State,
    filled_qty: Option<&String>,
    leaves_qty: Option<&String>,
) -> String {
    if let Some(quantity) = quantity {
        quantity.clone()
    } else if state == State::Filled {
        filled_qty.cloned().unwrap_or_default()
    } else if filled_qty.is_some_and(|q| !q.is_empty() && q.chars().all(|c| c == '0' || c == '.')) {
        leaves_qty.cloned().unwrap_or_default()
    } else {
        String::new()
    }
}

/// The validated parameters of a submit or a close.
#[derive(Debug, Clone)]
pub struct NewOrder {
    pub command_id: String,
    pub account: String,
    pub symbol: String,
    /// The instrument's kind; see [`Order::kind`].
    pub kind: String,
    pub side: String,
    pub order_type: String,
    pub quantity: String,
    pub price: Option<String>,
    pub trigger_price: Option<String>,
    /// `None` for a local order or position close: the choice does not apply to it.
    pub stop_in_market: Option<StopInMarket>,
    pub custody: Custody,
    pub closes_position: Option<String>,
}

impl NewOrder {
    fn into_order(self, initial: HistoryEntry) -> Order {
        Order {
            command_id: self.command_id,
            account: self.account,
            symbol: self.symbol,
            kind: self.kind,
            side: Some(self.side),
            order_type: self.order_type,
            quantity: self.quantity,
            price: self.price,
            trigger_price: self.trigger_price,
            state: initial.state,
            client_order_id: None,
            venue_order_id: None,
            filled_quantity: None,
            avg_px: None,
            fills: Vec::new(),
            reason: None,
            unknown_reason: None,
            late: false,
            stop_in_market: self.stop_in_market,
            reduce_only: self.closes_position.is_some(),
            closes_position: self.closes_position,
            converted_from: None,
            converted_to: None,
            custody: self.custody,
            commands: Vec::new(),
            history: vec![initial],
            netting: None,
            virtual_target: None,
            listed: true,
            run_id: None,
        }
    }
}

pub fn now_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

/// Outcome of reserving a `command_id` for an external-order cancel in the shared registry.
pub(crate) enum ExternalCancelReservation {
    Reserved,
    Duplicate,
    Conflict,
}

/// Runs `on_expire` once after `deadline`: the Gateway's shared deadline mechanism for orders and commands.
pub(crate) fn schedule_deadline(
    deadline: std::time::Duration,
    on_expire: impl FnOnce() + Send + 'static,
) {
    tokio::spawn(async move {
        tokio::time::sleep(deadline).await;
        on_expire();
    });
}

/// Outcome of [`OrderBook::submit`].
pub enum Submitted {
    /// Recorded as `forwarded`; the caller must now write it to the engine.
    New(Box<Order>),
    /// The `command_id` (case-insensitive) was seen before on this account and target; nothing is forwarded.
    Duplicate(Box<Order>),
    /// The `command_id` is already used for a different command; nothing is returned or forwarded.
    Conflict,
    /// Another close of this position is in flight.
    CloseInFlight,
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
    // CLX command ids share the order command namespace, independently of the bounded reply cache.
    /// Lower-case `command_id` of a panic close -> account keys in its scope.
    clx_ids: HashMap<String, Vec<String>>,
    /// Lower-case `command_id` of a settings update -> its account key.
    settings_ids: HashMap<String, String>,
    /// Lower-case `command_id` of an external-order cancel -> `(account_key, order_id)`.
    external_cancel_ids: HashMap<String, (String, String)>,
    /// Legs of the `netting_plan` lines received so far of a plan still incomplete.
    plan_legs: HashMap<String, Vec<NettingLeg>>,
    /// Lines that wait for the last line of their command's `netting_plan`.
    early: HashMap<String, Vec<(EngineMessage, Option<NewOrder>)>>,
    link_up: bool,
    current_run_id: Option<String>,
}

/// Complete answer assembled for one `query_command`, applied atomically at `command_status`.
pub(crate) struct QueryAnswer {
    pub command_id: String,
    pub is_simulated: bool,
    pub from_read: bool,
    pub plans: Vec<EngineMessage>,
    pub conversions: Vec<EngineMessage>,
    pub live_before: Vec<(EngineMessage, Option<NewOrder>)>,
    pub snapshots: Vec<(EngineMessage, Option<NewOrder>)>,
    pub netting_statuses: Vec<EngineMessage>,
    pub live_during: Vec<(EngineMessage, Option<NewOrder>)>,
    pub state: tickbrew_proto::CommandState,
    pub code: Option<tickbrew_proto::ErrorCode>,
    pub message: Option<String>,
}

pub struct OrderBook {
    inner: Mutex<Inner>,
    hub: Hub,
}

fn topic(account: &str) -> String {
    format!("orders:{account}")
}

fn order_topic(account: &str, command_id: &str) -> String {
    format!("order:{account}/{}", key(command_id))
}

fn update_message(order: &Order) -> Value {
    json!({"type": "order_update", "order": order})
}

fn key(command_id: &str) -> String {
    command_id.to_ascii_lowercase()
}

impl Inner {
    fn insert_order(&mut self, order: Order) -> usize {
        let idx = self.orders.len();
        self.by_command.insert(key(&order.command_id), idx);
        self.orders.push(order);
        idx
    }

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
            // The conversion follows the `modify_rejected` that NautilusTrader answered first.
            CommandState::Converted => {
                command.state.is_open()
                    || matches!(
                        command.state,
                        CommandState::Unknown | CommandState::Rejected
                    )
            }
            CommandState::Superseded => {
                command.state.is_open() || command.state == CommandState::Unknown
            }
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

    /// An order that reached a terminal state: its commands still waiting for an answer (including
    /// `unknown` commands) had no effect the Gateway can observe.
    fn supersede_open_commands(&mut self, idx: usize, ts_event: Option<u64>) {
        for c in 0..self.orders[idx].commands.len() {
            if self.orders[idx].commands[c].state.is_open()
                || self.orders[idx].commands[c].state == CommandState::Unknown
            {
                self.move_command((idx, c), CommandState::Superseded, None, None, ts_event);
            }
        }
    }

    /// Records the market order of a conversion of the stop at `stop` as `received`, at `<stop command_id>.m`,
    /// and links the two. Returns the new order; `None` when it already exists (a repeated line changes nothing).
    fn create_market(
        &mut self,
        stop: usize,
        market_command_id: &str,
        quantity: &str,
        reduce_only: bool,
    ) -> Option<Order> {
        let market_key = key(market_command_id);
        if let Some(&market_idx) = self.by_command.get(&market_key) {
            let stop_id = self.orders[stop].command_id.clone();
            if self.orders[stop].converted_to.is_none() {
                self.orders[stop].converted_to = Some(market_command_id.to_owned());
            }
            if self.orders[market_idx].converted_from.is_none() {
                self.orders[market_idx].converted_from = Some(stop_id);
            }
            return None;
        }
        let from = &mut self.orders[stop];
        from.converted_to = Some(market_command_id.to_owned());
        let order = Order {
            command_id: market_command_id.to_owned(),
            account: from.account.clone(),
            symbol: from.symbol.clone(),
            kind: from.kind.clone(),
            side: from.side.clone(),
            order_type: "market".to_owned(),
            quantity: quantity.to_owned(),
            price: None,
            trigger_price: None,
            state: State::Received,
            client_order_id: None,
            venue_order_id: None,
            filled_quantity: None,
            avg_px: None,
            fills: Vec::new(),
            reason: None,
            unknown_reason: None,
            late: false,
            stop_in_market: Some(StopInMarket::Market),
            reduce_only,
            closes_position: None,
            converted_from: Some(from.command_id.clone()),
            converted_to: None,
            custody: Custody::Venue,
            commands: Vec::new(),
            history: vec![HistoryEntry {
                state: State::Received,
                ts_gateway: Some(now_ns()),
                ts_event: None,
            }],
            netting: None,
            virtual_target: None,
            listed: true,
            run_id: self.current_run_id.clone(),
        };
        self.by_command.insert(market_key, self.orders.len());
        self.orders.push(order.clone());
        Some(order)
    }

    fn command_at(&self, command_id: &str) -> Option<(usize, usize)> {
        self.by_sub_command.get(&key(command_id)).copied()
    }

    /// Moves the cancel or modify that an order event answers. An event that answers no command (a fill, say)
    /// never moves one.
    fn answer_command(
        &mut self,
        cause: Option<&str>,
        event: OrderEventKind,
        reason: Option<&String>,
        ts_event: u64,
    ) -> bool {
        let Some(at) = cause.and_then(|cause| self.command_at(cause)) else {
            return false;
        };
        let (to, why) = match event {
            OrderEventKind::PendingCancel | OrderEventKind::PendingUpdate => {
                (CommandState::Pending, None)
            }
            OrderEventKind::Canceled | OrderEventKind::Updated => (CommandState::Applied, None),
            OrderEventKind::CancelRejected | OrderEventKind::ModifyRejected => {
                (CommandState::Rejected, reason.cloned())
            }
            _ => return false,
        };
        self.move_command(at, to, why, None, Some(ts_event))
    }

    /// Whether the record follows its child orders one by one.
    fn has_legs(&self, command_id: &str) -> bool {
        self.by_command
            .get(&key(command_id))
            .is_some_and(|&idx| self.orders[idx].netting.is_some())
    }

    /// Joins the lines of a `netting_plan`; with the last one the record takes the plan.
    fn apply_plan(&mut self, msg: &EngineMessage) -> Option<Order> {
        let EngineMessage::NettingPlan {
            command_id,
            account,
            symbol,
            virtual_id,
            origin,
            side,
            quantity,
            legs,
            cut,
            last,
            ts_event,
        } = msg
        else {
            return None;
        };
        let id = key(command_id);
        let &idx = self.by_command.get(&id)?;
        // A record takes one plan, and never after it ended.
        let order = &self.orders[idx];
        if order.netting.as_ref().is_some_and(|n| n.plan.is_some()) || order.state.is_terminal() {
            self.plan_legs.remove(&id);
            self.early.remove(&id);
            return None;
        }
        self.plan_legs
            .entry(id.clone())
            .or_default()
            .extend_from_slice(legs);
        if !*last {
            return None;
        }
        let legs = self.plan_legs.remove(&id).unwrap_or_default();
        let order = &mut self.orders[idx];
        // What was already reported about these orders, a held primary's own events included.
        let (known, prev_stopped): (Vec<Leg>, Option<String>) = match order.netting.take() {
            Some(netting) => (netting.legs, netting.stopped),
            None => (
                order
                    .client_order_id
                    .as_deref()
                    .map(|id| order.own_leg(id))
                    .filter(|leg| leg.status.is_some_and(|s| s != State::Unknown))
                    .into_iter()
                    .collect(),
                None,
            ),
        };
        order.side = side.map(|side| side_name(side).to_owned());
        order.quantity = quantity.clone();
        order.netting = Some(Netting {
            legs: legs
                .iter()
                .map(|leg| {
                    let before = known
                        .iter()
                        .find(|k| k.client_order_id == leg.client_order_id);
                    Leg {
                        client_order_id: leg.client_order_id.clone(),
                        kind: leg.kind,
                        side: Some(leg.side),
                        position_id: leg.position_id.clone(),
                        quantity: leg.quantity.clone(),
                        status: before.and_then(|k| k.status),
                        filled_quantity: before.and_then(|k| k.filled_quantity.clone()),
                        avg_px: before.and_then(|k| k.avg_px.clone()),
                        reason: before.and_then(|k| k.reason.clone()),
                        unknown_reason: before.and_then(|k| k.unknown_reason),
                    }
                })
                .collect(),
            plan: Some(Plan {
                command_id: command_id.clone(),
                account: account.clone(),
                symbol: symbol.clone(),
                virtual_id: virtual_id.clone(),
                origin: origin.clone(),
                side: *side,
                quantity: quantity.clone(),
                legs,
                cut: cut.clone(),
                ts_event: *ts_event,
                stopped: prev_stopped,
            }),
            status: State::Working,
            stopped: None,
        });
        self.settle(idx, Some(*ts_event));
        Some(self.orders[idx].clone())
    }

    /// Updates a leg from its order. An ended leg never moves again.
    #[allow(clippy::too_many_arguments)]
    fn apply_leg(
        &mut self,
        command_id: &str,
        client_order_id: &str,
        status: State,
        filled_quantity: Option<&str>,
        avg_px: Option<&str>,
        reason: Option<&str>,
        ts_event: u64,
    ) -> Option<Order> {
        let &idx = self.by_command.get(&key(command_id))?;
        let leg = self.orders[idx].netting.as_mut()?.leg(client_order_id)?;
        if leg.status.is_some_and(State::has_ended) {
            return None;
        }
        leg.status = Some(status);
        leg.unknown_reason = None;
        if let Some(filled) = filled_quantity {
            leg.filled_quantity = Some(filled.to_owned());
        }
        if let Some(avg_px) = avg_px {
            leg.avg_px = Some(avg_px.to_owned());
        }
        if let Some(reason) = reason {
            leg.reason = Some(reason.to_owned());
        }
        self.settle(idx, Some(ts_event));
        Some(self.orders[idx].clone())
    }

    /// The first line of a second child order turns a record into one with a leg per child, without a plan.
    /// Later lines add their own leg, and may name the position it closes.
    fn adopt_child(&mut self, msg: &EngineMessage, reported: Option<&NewOrder>) {
        let (command_id, client_order_id) = match msg {
            EngineMessage::OrderSnapshot {
                command_id,
                client_order_id,
                ..
            }
            | EngineMessage::OrderEvent {
                command_id,
                client_order_id,
                ..
            } => (command_id, client_order_id),
            _ => return,
        };
        let Some(&idx) = self.by_command.get(&key(command_id)) else {
            return;
        };
        let order = &mut self.orders[idx];
        let snapshot = matches!(msg, EngineMessage::OrderSnapshot { .. });
        // A snapshot of an unconfigured or another account is refused by the arm that applies it.
        if client_order_id.is_empty()
            || (snapshot && reported.is_none_or(|r| r.account != order.account))
        {
            return;
        }
        if order.netting.is_none() {
            let Some(first) = order.client_order_id.as_deref() else {
                return;
            };
            if first == client_order_id {
                return;
            }
            let first = order.own_leg(first);
            order.netting = Some(Netting {
                plan: None,
                legs: vec![first],
                status: order.state,
                stopped: None,
            });
            // The price was the first child's; each leg has its own.
            order.avg_px = None;
        }
        let Some(netting) = order.netting.as_mut().filter(|n| n.plan.is_none()) else {
            return;
        };
        let (side, quantity) = match msg {
            EngineMessage::OrderSnapshot { side, quantity, .. } => (Some(*side), quantity.clone()),
            EngineMessage::OrderEvent {
                status,
                quantity,
                filled_qty,
                leaves_qty,
                ..
            } => (
                reported.and_then(|r| parse_side(&r.side)),
                reported_quantity(
                    quantity.as_ref(),
                    State::from(*status),
                    filled_qty.as_ref(),
                    leaves_qty.as_ref(),
                ),
            ),
            _ => return,
        };
        let position_id = reported.and_then(|r| r.closes_position.clone());
        let kind = if position_id.is_some() {
            NettingLegKind::Close
        } else {
            NettingLegKind::Entry
        };
        match netting.leg(client_order_id) {
            Some(leg) => {
                if leg.position_id.is_none() && position_id.is_some() {
                    leg.position_id = position_id;
                    leg.kind = kind;
                }
            }
            None => netting.legs.push(Leg {
                client_order_id: client_order_id.clone(),
                kind,
                side,
                position_id,
                quantity,
                status: None,
                filled_quantity: None,
                avg_px: None,
                reason: None,
                unknown_reason: None,
            }),
        }
    }

    /// Gives a record with legs the state they add up to.
    fn settle(&mut self, idx: usize, ts_event: Option<u64>) {
        let order = &mut self.orders[idx];
        let Some(netting) = order.netting.as_mut() else {
            return;
        };
        netting.status = netting.outcome();
        let state = netting.status;
        // Without a plan, the side and quantity of the record are what its children add up to.
        if netting.plan.is_none() {
            let side = netting.legs.first().and_then(|l| l.side);
            order.side = side
                .filter(|side| netting.legs.iter().all(|l| l.side == Some(*side)))
                .map(|side| side_name(side).to_owned());
            order.quantity = if netting.legs.iter().all(|l| !l.quantity.is_empty()) {
                netting
                    .legs
                    .iter()
                    .fold("0".to_owned(), |sum, l| add_decimals(&sum, &l.quantity))
            } else {
                String::new()
            };
        }
        let lost = netting.counted().any(|l| {
            l.status == Some(State::Unknown)
                && l.unknown_reason == Some(UnknownReason::EngineLinkLost)
        });
        order.filled_quantity = Some(
            netting
                .counted()
                .filter_map(|l| l.filled_quantity.as_deref())
                .fold("0".to_owned(), |sum, q| add_decimals(&sum, q)),
        );
        if order.state != state {
            if order.state == State::Unknown {
                order.late = true;
            }
            if state == State::Unknown {
                order.unknown_reason = Some(if lost {
                    UnknownReason::EngineLinkLost
                } else {
                    UnknownReason::DeadlineExpired
                });
            }
            order.state = state;
            order.history.push(HistoryEntry {
                state,
                ts_gateway: None,
                ts_event,
            });
        }
        if state.is_terminal() {
            self.supersede_open_commands(idx, ts_event);
        }
    }

    /// The link was lost: every leg that has not ended is unknown, and so is the intent when one of them counts
    /// or it had not finished. Returns whether the record changed.
    fn lose_legs(&mut self, idx: usize) -> bool {
        let order = &mut self.orders[idx];
        let terminal = order.state.is_terminal();
        let Some(netting) = order.netting.as_mut() else {
            return false;
        };
        let unfinished = !terminal || !netting.counted().all(Leg::is_settled);
        let mut changed = false;
        for leg in &mut netting.legs {
            if !leg.is_settled() {
                leg.status = Some(State::Unknown);
                leg.unknown_reason = Some(UnknownReason::EngineLinkLost);
                changed = true;
            }
        }
        if unfinished {
            netting.status = State::Unknown;
            changed |= self
                .mark_unknown(idx, UnknownReason::EngineLinkLost)
                .is_some();
        }
        changed
    }

    /// A reused id resolves to its order only for the same operation and target.
    fn existing_submission(
        &self,
        key: &str,
        account: &str,
        closes_position: Option<&str>,
        target: Option<&VirtualTarget>,
    ) -> Option<Submitted> {
        if self.by_sub_command.contains_key(key)
            || self.clx_ids.contains_key(key)
            || self.settings_ids.contains_key(key)
            || self.external_cancel_ids.contains_key(key)
        {
            return Some(Submitted::Conflict);
        }
        let order = &self.orders[*self.by_command.get(key)?];
        Some(
            if order.account == account
                && order.closes_position.as_deref() == closes_position
                && order.virtual_target.as_ref() == target
            {
                Submitted::Duplicate(Box::new(order.clone()))
            } else {
                Submitted::Conflict
            },
        )
    }
}

impl OrderBook {
    pub fn new(hub: Hub) -> Self {
        Self {
            inner: Mutex::new(Inner {
                orders: Vec::new(),
                by_command: HashMap::new(),
                by_sub_command: HashMap::new(),
                clx_ids: HashMap::new(),
                settings_ids: HashMap::new(),
                external_cancel_ids: HashMap::new(),
                plan_legs: HashMap::new(),
                early: HashMap::new(),
                link_up: false,
                current_run_id: None,
            }),
            hub,
        }
    }

    /// Records the `run_id` of the current engine connection after a matching `hello`.
    pub(crate) fn set_run_id(&self, run_id: String) {
        self.lock().current_run_id = Some(run_id);
    }

    /// Listed orders still `unknown` (or carrying an `unknown` netting leg) that need `query_command`
    /// after `replay_done`, returned as `(command_id, account_key)` in submission order.
    pub(crate) fn unknown_commands(&self) -> Vec<(String, String)> {
        self.lock()
            .orders
            .iter()
            .filter(|o| {
                o.listed
                    && (o.state == State::Unknown
                        || o.netting.as_ref().is_some_and(|n| {
                            n.legs.iter().any(|l| l.status == Some(State::Unknown))
                        }))
            })
            .map(|o| (o.command_id.clone(), o.account.clone()))
            .collect()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn publish(&self, order: &Order) {
        if order.listed {
            self.hub
                .publish(&topic(&order.account), update_message(order));
        }
        self.hub.publish(
            &order_topic(&order.account, &order.command_id),
            update_message(order),
        );
    }

    pub fn set_link_up(&self) {
        self.lock().link_up = true;
    }

    /// From here new commands are refused as with the link down. Nothing is marked or published: that is
    /// [`OrderBook::link_lost`]. Calling it again changes nothing.
    pub fn set_link_down(&self) {
        self.lock().link_up = false;
    }

    pub fn link_is_up(&self) -> bool {
        self.lock().link_up
    }

    /// Reserve a previously unused CLX id atomically against all order commands and other CLX ids.
    pub(crate) fn reserve_clx(&self, id: &str, accounts: Vec<String>) -> bool {
        let mut inner = self.lock();
        let id = key(id);
        if inner.by_command.contains_key(&id)
            || inner.by_sub_command.contains_key(&id)
            || inner.clx_ids.contains_key(&id)
            || inner.settings_ids.contains_key(&id)
            || inner.external_cancel_ids.contains_key(&id)
        {
            return false;
        }
        inner.clx_ids.insert(id, accounts);
        true
    }

    /// Settings ids remain reserved for the command registry's lifetime, including unknown outcomes.
    pub(crate) fn reserve_settings(&self, id: &str, account: &str) -> bool {
        let mut inner = self.lock();
        let id = key(id);
        if inner.by_command.contains_key(&id)
            || inner.by_sub_command.contains_key(&id)
            || inner.clx_ids.contains_key(&id)
            || inner.settings_ids.contains_key(&id)
            || inner.external_cancel_ids.contains_key(&id)
        {
            return false;
        }
        inner.settings_ids.insert(id, account.to_owned());
        true
    }

    /// Checks whether `id` is already present in the shared command-id registry before reserving it.
    pub(crate) fn existing_external_cancel(
        &self,
        id: &str,
        account: &str,
        order_id: &str,
    ) -> Option<ExternalCancelReservation> {
        let inner = self.lock();
        let id = key(id);
        if let Some((a, o)) = inner.external_cancel_ids.get(&id) {
            return Some(if a == account && o == order_id {
                ExternalCancelReservation::Duplicate
            } else {
                ExternalCancelReservation::Conflict
            });
        }
        if inner.by_command.contains_key(&id)
            || inner.by_sub_command.contains_key(&id)
            || inner.clx_ids.contains_key(&id)
            || inner.settings_ids.contains_key(&id)
        {
            return Some(ExternalCancelReservation::Conflict);
        }
        None
    }

    /// Atomically reserves `id` for an external-order cancel on `(account, order_id)` in the shared registry.
    pub(crate) fn reserve_external_cancel(
        &self,
        id: &str,
        account: &str,
        order_id: &str,
    ) -> ExternalCancelReservation {
        let mut inner = self.lock();
        let id = key(id);
        if let Some((a, o)) = inner.external_cancel_ids.get(&id) {
            return if a == account && o == order_id {
                ExternalCancelReservation::Duplicate
            } else {
                ExternalCancelReservation::Conflict
            };
        }
        if inner.by_command.contains_key(&id)
            || inner.by_sub_command.contains_key(&id)
            || inner.clx_ids.contains_key(&id)
            || inner.settings_ids.contains_key(&id)
        {
            return ExternalCancelReservation::Conflict;
        }
        inner
            .external_cancel_ids
            .insert(id, (account.to_owned(), order_id.to_owned()));
        ExternalCancelReservation::Reserved
    }

    pub(crate) fn release_settings(&self, id: &str) {
        self.lock().settings_ids.remove(&key(id));
    }

    pub(crate) fn release_clx(&self, id: &str) {
        self.lock().clx_ids.remove(&key(id));
    }

    /// Resolves a previously used command id before a caller checks the target's current state. `submit`
    /// repeats this check atomically with reservation if the id was unused here.
    pub(crate) fn existing_submission(
        &self,
        command_id: &str,
        account: &str,
        closes_position: Option<&str>,
    ) -> Option<Submitted> {
        self.lock()
            .existing_submission(&key(command_id), account, closes_position, None)
    }

    /// [`OrderBook::existing_submission`] for a `close` or `keep` of a virtual position.
    pub(crate) fn existing_virtual_submission(
        &self,
        command_id: &str,
        account: &str,
        target: &VirtualTarget,
    ) -> Option<Submitted> {
        self.lock().existing_submission(
            &key(command_id),
            account,
            target.closes_position().as_deref(),
            Some(target),
        )
    }

    /// Records a new order as `forwarded`, returns the existing one for a repeated `command_id` on the same
    /// account and target, or reports a conflict. Close reservations are checked under the same lock as creation.
    pub fn submit(&self, new: NewOrder) -> Submitted {
        self.record(new, None)
    }

    /// [`OrderBook::submit`] for a `close` or `keep` of a virtual position: one at a time per virtual position.
    pub fn submit_virtual(&self, new: NewOrder, target: VirtualTarget) -> Submitted {
        self.record(new, Some(target))
    }

    fn record(&self, new: NewOrder, target: Option<VirtualTarget>) -> Submitted {
        let mut inner = self.lock();
        let key = key(&new.command_id);
        if let Some(existing) = inner.existing_submission(
            &key,
            &new.account,
            new.closes_position.as_deref(),
            target.as_ref(),
        ) {
            return existing;
        }
        if let Some(position_id) = &new.closes_position
            && inner
                .orders
                .iter()
                .any(|order| order.account == new.account && order.reserves(position_id))
        {
            return Submitted::CloseInFlight;
        }
        if let Some(target) = &target
            && inner.orders.iter().any(|order| {
                order.listed
                    && order.account == new.account
                    && order
                        .virtual_target
                        .as_ref()
                        .is_some_and(|t| t.virtual_id == target.virtual_id)
                    && order.state.is_working()
            })
        {
            return Submitted::CloseInFlight;
        }
        if !inner.link_up {
            return Submitted::LinkDown;
        }
        let mut order = new.into_order(HistoryEntry {
            state: State::Forwarded,
            ts_gateway: Some(now_ns()),
            ts_event: None,
        });
        order.run_id = inner.current_run_id.clone();
        if let Some(target) = target {
            order.reduce_only = true;
            order.side = order.side.filter(|side| !side.is_empty());
            order.virtual_target = Some(target);
        }
        inner.insert_order(order.clone());
        self.publish(&order);
        Submitted::New(Box::new(order))
    }

    /// The order `account` submitted with `command_id` (case-insensitive).
    pub fn order_of_account(&self, account: &str, command_id: &str) -> Option<Order> {
        let inner = self.lock();
        let idx = *inner.by_command.get(&key(command_id))?;
        (inner.orders[idx].account == account).then(|| inner.orders[idx].clone())
    }

    /// Account key owning `command_id` if an order with that command id is in the book.
    pub(crate) fn order_account(&self, command_id: &str) -> Option<String> {
        let inner = self.lock();
        let idx = *inner.by_command.get(&key(command_id))?;
        Some(inner.orders[idx].account.clone())
    }

    /// Whether `command_id` is recorded as a non-order command (cancel, modify, panic close,
    /// settings, or external-order cancel) belonging to `account`.
    pub(crate) fn is_non_order_command_of_account(&self, account: &str, command_id: &str) -> bool {
        let inner = self.lock();
        let id = key(command_id);
        inner
            .by_sub_command
            .get(&id)
            .is_some_and(|&(idx, _)| inner.orders[idx].account == account)
            || inner
                .clx_ids
                .get(&id)
                .is_some_and(|accounts| accounts.iter().any(|a| a == account))
            || inner.settings_ids.get(&id).is_some_and(|a| a == account)
            || inner
                .external_cancel_ids
                .get(&id)
                .is_some_and(|(a, _)| a == account)
    }

    /// Whether `command_id` is known by this server in any form (order or non-order command,
    /// of any account).
    pub(crate) fn knows_command(&self, command_id: &str) -> bool {
        let inner = self.lock();
        let id = key(command_id);
        inner.by_command.contains_key(&id)
            || inner.by_sub_command.contains_key(&id)
            || inner.clx_ids.contains_key(&id)
            || inner.settings_ids.contains_key(&id)
            || inner.external_cancel_ids.contains_key(&id)
    }

    /// Subscribes to one order and snapshots it under the same lock as its updates.
    pub fn order_snapshot_and_subscribe(
        &self,
        account: &str,
        command_id: &str,
    ) -> Option<(
        Order,
        tokio::sync::broadcast::Receiver<std::sync::Arc<Value>>,
    )> {
        let inner = self.lock();
        let idx = *inner.by_command.get(&key(command_id))?;
        let order = &inner.orders[idx];
        if order.account != account {
            return None;
        }
        let rx = self.hub.subscribe(&order_topic(account, command_id));
        Some((order.clone(), rx))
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
        if inner.by_command.contains_key(&id_key)
            || inner.clx_ids.contains_key(&id_key)
            || inner.settings_ids.contains_key(&id_key)
            || inner.external_cancel_ids.contains_key(&id_key)
        {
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
        if !order.listed {
            return Dispatched::Refused(format!(
                "the order is no longer listed: it cannot be {}",
                if op == CommandOp::Cancel {
                    "canceled"
                } else {
                    "modified"
                }
            ));
        }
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
            .filter(|o| o.listed && o.account == account)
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
            .filter(|o| o.listed && o.account == account)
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
        // A plan that will never complete: its records take the lines that waited for it.
        let collecting: Vec<String> = inner.plan_legs.drain().map(|(id, _)| id).collect();
        for id in collecting {
            for (line, reported) in inner.early.remove(&id).unwrap_or_default() {
                self.apply_line(&mut inner, &line, reported);
            }
        }
        inner.early.clear();
        for idx in 0..inner.orders.len() {
            if !inner.orders[idx].listed {
                continue;
            }
            let mut changed = if inner.orders[idx].netting.is_some() {
                inner.lose_legs(idx)
            } else {
                inner
                    .mark_unknown(idx, UnknownReason::EngineLinkLost)
                    .is_some()
            };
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
    /// `conversion`, `error`). Returns the `command_id` of every market order the message created: each one
    /// needs the same deadline as a submit, counted from its creation (see [`OrderBook::deadline_expired`]).
    pub fn apply_engine(&self, msg: &EngineMessage) -> Vec<String> {
        self.apply_engine_with_close(msg, None)
    }

    /// A reported order supplies the canonical account and instrument kind for a restored snapshot,
    /// or the target and close parameters for an engine-created CLX order's first event.
    pub(crate) fn apply_engine_with_close(
        &self,
        msg: &EngineMessage,
        reported_order: Option<NewOrder>,
    ) -> Vec<String> {
        self.apply_line(&mut self.lock(), msg, reported_order)
    }

    /// Applies a complete `query_command` answer (`netting_plan`, `conversion`, `order_snapshot`,
    /// `netting_status`, any interleaved live events, and `command_status`) atomically under one
    /// lock so no reader or watcher sees a partial state and a first leg `filled` never ends the
    /// record. Reuses `apply_plan`, `apply_leg`, `settle`, and `resolve`.
    pub(crate) fn apply_query_answer(&self, answer: QueryAnswer) -> Vec<String> {
        let mut inner = self.lock();
        let mut changed = Vec::new();
        let mut created = Vec::new();

        // Collect every leg client_order_id and stopped reason reported by this answer for
        // `answer.command_id` before consuming the vectors.
        let mut answered_legs: HashSet<String> = HashSet::new();
        let mut last_answer_ts: Option<u64> = None;
        for msg in &answer.plans {
            if let EngineMessage::NettingPlan {
                command_id,
                ts_event,
                ..
            } = msg
                && command_id.eq_ignore_ascii_case(&answer.command_id)
            {
                last_answer_ts = Some(*ts_event);
            }
        }
        for (msg, _) in answer
            .live_before
            .iter()
            .chain(answer.snapshots.iter())
            .chain(answer.live_during.iter())
        {
            match msg {
                EngineMessage::OrderSnapshot {
                    command_id,
                    client_order_id,
                    ts_event,
                    ..
                }
                | EngineMessage::OrderEvent {
                    command_id,
                    client_order_id,
                    ts_event,
                    ..
                } if command_id.eq_ignore_ascii_case(&answer.command_id)
                    && !client_order_id.is_empty() =>
                {
                    answered_legs.insert(client_order_id.clone());
                    last_answer_ts = Some(*ts_event);
                }
                _ => {}
            }
        }
        let mut answer_stopped: Option<String> = None;
        for msg in &answer.netting_statuses {
            if let EngineMessage::NettingStatus {
                command_id,
                legs,
                stopped,
                ts_event,
                ..
            } = msg
                && command_id.eq_ignore_ascii_case(&answer.command_id)
            {
                for leg in legs {
                    answered_legs.insert(leg.client_order_id.clone());
                }
                if stopped.is_some() {
                    answer_stopped = stopped.clone();
                }
                last_answer_ts = Some(*ts_event);
            }
        }

        let existed_before = inner.by_command.contains_key(&key(&answer.command_id));
        let max_snap_ts = answer
            .snapshots
            .iter()
            .filter_map(|(msg, _)| match msg {
                EngineMessage::OrderSnapshot {
                    command_id,
                    ts_event,
                    ..
                } if command_id.eq_ignore_ascii_case(&answer.command_id) => Some(*ts_event),
                _ => None,
            })
            .max();

        // When a queried order is not yet in `OrderBook` and carries a netting plan or multiple
        // child snapshots (or a stopped netting status), seed a non-terminal base record first so
        // `apply_plan` and multi-leg pre-seeding work without a first `filled` leg prematurely
        // ending the record.
        if !existed_before {
            let matching_snaps: Vec<(&EngineMessage, &NewOrder)> = answer
                .snapshots
                .iter()
                .filter_map(|(msg, reported)| match (msg, reported) {
                    (EngineMessage::OrderSnapshot { command_id, .. }, Some(seed))
                        if command_id.eq_ignore_ascii_case(&answer.command_id) =>
                    {
                        Some((msg, seed))
                    }
                    _ => None,
                })
                .collect();
            let distinct_legs: HashSet<&str> = matching_snaps
                .iter()
                .filter_map(|(msg, _)| match msg {
                    EngineMessage::OrderSnapshot {
                        client_order_id, ..
                    } if !client_order_id.is_empty() => Some(client_order_id.as_str()),
                    _ => None,
                })
                .collect();
            let needs_netting_seed = !matching_snaps.is_empty()
                && (!answer.plans.is_empty()
                    || distinct_legs.len() >= 2
                    || (!distinct_legs.is_empty() && answer_stopped.is_some()));
            if needs_netting_seed {
                let first_seed = matching_snaps[0].1;
                let mut seeded = first_seed.clone().into_order(HistoryEntry {
                    state: State::Working,
                    ts_gateway: None,
                    ts_event: None,
                });
                seeded.run_id = inner.current_run_id.clone();
                let idx = inner.insert_order(seeded);
                changed.push(idx);
            }
        }

        // When no `netting_plan` accompanies multiple child snapshots, or a single child snapshot
        // with a stopped `netting_status` (for example after a restart with `cache_database`),
        // pre-seed the leg table so applying a `filled` leg never temporarily marks the record
        // `filled` or supersedes open commands prematurely.
        if answer.plans.is_empty()
            && let Some(&idx) = inner.by_command.get(&key(&answer.command_id))
        {
            if inner.orders[idx].netting.is_none() {
                let mut legs = Vec::new();
                let mut seen_ids = HashSet::new();
                for (msg, reported) in &answer.snapshots {
                    if let EngineMessage::OrderSnapshot {
                        command_id,
                        client_order_id,
                        side,
                        quantity,
                        ..
                    } = msg
                        && command_id.eq_ignore_ascii_case(&answer.command_id)
                        && !client_order_id.is_empty()
                        && reported
                            .as_ref()
                            .is_some_and(|r| r.account == inner.orders[idx].account)
                        && seen_ids.insert(client_order_id.clone())
                    {
                        let position_id = reported.as_ref().and_then(|r| r.closes_position.clone());
                        let kind = if position_id.is_some() {
                            NettingLegKind::Close
                        } else {
                            NettingLegKind::Entry
                        };
                        legs.push(Leg {
                            client_order_id: client_order_id.clone(),
                            kind,
                            side: Some(*side),
                            position_id,
                            quantity: quantity.clone(),
                            status: None,
                            filled_quantity: None,
                            avg_px: None,
                            reason: None,
                            unknown_reason: None,
                        });
                    }
                }
                if let Some(first_id) = inner.orders[idx].client_order_id.clone()
                    && !first_id.is_empty()
                    && seen_ids.insert(first_id.clone())
                {
                    legs.insert(0, inner.orders[idx].own_leg(&first_id));
                }
                if legs.len() >= 2 || (!legs.is_empty() && answer_stopped.is_some()) {
                    let order = &mut inner.orders[idx];
                    order.netting = Some(Netting {
                        plan: None,
                        legs,
                        status: order.state,
                        stopped: answer_stopped.clone(),
                    });
                    order.avg_px = None;
                }
            } else if let Some(reason) = &answer_stopped
                && let Some(netting) = inner.orders[idx].netting.as_mut()
                && netting.plan.is_none()
            {
                netting.stopped = Some(reason.clone());
            }
        }

        let mut run_step = |inner: &mut Inner, msg: &EngineMessage, reported: Option<NewOrder>| {
            let (step_changed, step_created) = inner.apply_message(msg, reported);
            for idx in step_changed {
                if !changed.contains(&idx) {
                    changed.push(idx);
                }
            }
            created.extend(step_created);
        };

        for msg in &answer.plans {
            run_step(&mut inner, msg, None);
        }
        if existed_before {
            for msg in &answer.conversions {
                run_step(&mut inner, msg, None);
            }
            for (msg, reported) in answer.live_before {
                run_step(&mut inner, &msg, reported);
            }
            for (msg, reported) in answer.snapshots {
                run_step(&mut inner, &msg, reported);
            }
            for msg in &answer.netting_statuses {
                run_step(&mut inner, msg, None);
            }
        } else {
            if answer.conversions.is_empty() {
                for (msg, reported) in answer.snapshots {
                    run_step(&mut inner, &msg, reported);
                }
            } else {
                let mut rest = Vec::new();
                for (msg, reported) in answer.snapshots {
                    let is_primary = matches!(
                        &msg,
                        EngineMessage::OrderSnapshot { command_id, .. }
                            if command_id.eq_ignore_ascii_case(&answer.command_id)
                    );
                    if is_primary {
                        run_step(&mut inner, &msg, reported);
                    } else {
                        rest.push((msg, reported));
                    }
                }
                for msg in &answer.conversions {
                    run_step(&mut inner, msg, None);
                }
                for (msg, reported) in rest {
                    run_step(&mut inner, &msg, reported);
                }
            }
            for msg in &answer.netting_statuses {
                run_step(&mut inner, msg, None);
            }
            for (msg, reported) in answer.live_before {
                let keep = match &msg {
                    EngineMessage::OrderEvent {
                        status, ts_event, ..
                    } => {
                        State::from(*status).is_terminal()
                            || max_snap_ts.is_none_or(|snap_ts| *ts_event >= snap_ts)
                    }
                    _ => true,
                };
                if keep {
                    run_step(&mut inner, &msg, reported);
                }
            }
        }
        for (msg, reported) in answer.live_during {
            run_step(&mut inner, &msg, reported);
        }

        // Discard deadline timers for any conversion market order that already ended in the answer.
        created.retain(|id| {
            inner
                .by_command
                .get(&key(id))
                .is_some_and(|&i| !inner.orders[i].state.is_terminal())
        });

        let mut dropped_account: Option<String> = None;
        if let Some(&idx) = inner.by_command.get(&key(&answer.command_id)) {
            match answer.state {
                tickbrew_proto::CommandState::InProgress | tickbrew_proto::CommandState::Done => {
                    inner.orders[idx].run_id = inner.current_run_id.clone();
                    if answer.plans.is_empty() && answer_stopped.is_some() {
                        // When the record already had the plan and an `in_progress` or `done`
                        // answer carries `stopped` with no `netting_plan` (for example after a
                        // restart with `cache_database`), any leg absent from this answer that has
                        // not already ended was never sent.
                        if let Some(netting) = inner.orders[idx].netting.as_mut()
                            && netting.plan.as_ref().is_some_and(|p| p.stopped.is_some())
                        {
                            let mut leg_changed = false;
                            for leg in &mut netting.legs {
                                if !answered_legs.contains(&leg.client_order_id)
                                    && !leg.status.is_some_and(State::has_ended)
                                    && leg.status != Some(State::NotSent)
                                {
                                    leg.status = Some(State::NotSent);
                                    leg.unknown_reason = None;
                                    leg_changed = true;
                                }
                            }
                            if leg_changed {
                                inner.settle(idx, last_answer_ts);
                                if !changed.contains(&idx) {
                                    changed.push(idx);
                                }
                            }
                        }
                    } else if answer.state == tickbrew_proto::CommandState::InProgress
                        && !answer.plans.is_empty()
                        && let Some(netting) = inner.orders[idx].netting.as_mut()
                        && netting.plan.is_some()
                    {
                        // In an `in_progress` answer carrying a plan the record already had, any
                        // leg held by the plan that was not reported in this answer and was left
                        // `unknown` by link loss is waiting to be sent: reset it to the unsent
                        // state (`None`) that `apply_plan` gives.
                        let mut leg_changed = false;
                        for leg in &mut netting.legs {
                            if !answered_legs.contains(&leg.client_order_id)
                                && leg.status == Some(State::Unknown)
                            {
                                leg.status = None;
                                leg.unknown_reason = None;
                                leg_changed = true;
                            }
                        }
                        if leg_changed {
                            inner.settle(idx, last_answer_ts);
                            if !changed.contains(&idx) {
                                changed.push(idx);
                            }
                        }
                    }
                }
                tickbrew_proto::CommandState::Refused if !answer.from_read => {
                    let code = answer
                        .code
                        .and_then(|c| serde_json::to_value(c).ok())
                        .and_then(|v| v.as_str().map(str::to_owned))
                        .unwrap_or_default();
                    let message = answer.message.as_deref().unwrap_or_default();
                    let reason = if code.is_empty() {
                        message.to_owned()
                    } else {
                        format!("{code}: {message}")
                    };
                    let current_run_id = inner.current_run_id.clone();
                    if let Some(order) = inner.resolve(idx, State::Refused, None) {
                        order.reason = Some(reason);
                        order.run_id = current_run_id;
                        if let Some(netting) = order.netting.as_mut() {
                            netting.status = State::Refused;
                        }
                        inner.supersede_open_commands(idx, None);
                        if !changed.contains(&idx) {
                            changed.push(idx);
                        }
                    }
                }
                tickbrew_proto::CommandState::NotReceived if !answer.from_read => {
                    let still_unknown = inner.orders[idx].listed
                        && (inner.orders[idx].state == State::Unknown
                            || inner.orders[idx].netting.as_ref().is_some_and(|n| {
                                n.legs.iter().any(|l| l.status == Some(State::Unknown))
                            }));
                    if still_unknown {
                        let same_run = inner.current_run_id.is_some()
                            && inner.orders[idx].run_id == inner.current_run_id;
                        if same_run {
                            if let Some(order) = inner.resolve(idx, State::Refused, None) {
                                order.reason = Some("not_received".into());
                                if let Some(netting) = order.netting.as_mut() {
                                    netting.status = State::Refused;
                                }
                                inner.supersede_open_commands(idx, None);
                                if !changed.contains(&idx) {
                                    changed.push(idx);
                                }
                            }
                        } else if answer.is_simulated {
                            let order = &mut inner.orders[idx];
                            order.state = State::Unknown;
                            order.unknown_reason = Some(UnknownReason::EngineRestarted);
                            if let Some(netting) = order.netting.as_mut() {
                                netting.status = State::Unknown;
                                for leg in &mut netting.legs {
                                    if leg.status == Some(State::Unknown) {
                                        leg.unknown_reason = Some(UnknownReason::EngineRestarted);
                                    }
                                }
                            }
                            let snapshot_order = order.clone();
                            order.listed = false;
                            dropped_account = Some(snapshot_order.account.clone());
                            self.publish(&snapshot_order);
                            changed.retain(|&i| i != idx);
                        }
                        // cTrader + new run_id: stays listed as `unknown`, keeping its original `run_id`.
                    }
                }
                tickbrew_proto::CommandState::Refused
                | tickbrew_proto::CommandState::NotReceived => {}
            }
        }

        for idx in changed {
            let order = inner.orders[idx].clone();
            self.publish(&order);
        }
        if let Some(account) = dropped_account {
            let remaining: Vec<Order> = inner
                .orders
                .iter()
                .filter(|o| o.listed && o.account == account)
                .cloned()
                .collect();
            self.hub.publish(
                &topic(&account),
                json!({"type": "snapshot", "orders": remaining}),
            );
        }
        created
    }

    fn apply_line(
        &self,
        inner: &mut Inner,
        msg: &EngineMessage,
        reported_order: Option<NewOrder>,
    ) -> Vec<String> {
        let (changed, created) = inner.apply_message(msg, reported_order);
        for idx in changed {
            let order = inner.orders[idx].clone();
            self.publish(&order);
        }
        created
    }
}

impl Inner {
    fn apply_message(
        &mut self,
        msg: &EngineMessage,
        reported_order: Option<NewOrder>,
    ) -> (Vec<usize>, Vec<String>) {
        if let EngineMessage::OrderSnapshot { command_id, .. }
        | EngineMessage::OrderEvent { command_id, .. } = msg
        {
            let id = key(command_id);
            if self.plan_legs.contains_key(&id) {
                self.early
                    .entry(id)
                    .or_default()
                    .push((msg.clone(), reported_order));
                return (Vec::new(), Vec::new());
            }
        }
        self.adopt_child(msg, reported_order.as_ref());
        let mut changed_indices = Vec::new();
        let mut created = Vec::new();
        let push_changed = |list: &mut Vec<usize>, idx: usize| {
            if !list.contains(&idx) {
                list.push(idx);
            }
        };
        match msg {
            EngineMessage::NettingPlan { command_id, .. } => {
                if self.apply_plan(msg).is_some()
                    && let Some(&idx) = self.by_command.get(&key(command_id))
                {
                    self.orders[idx].run_id = self.current_run_id.clone();
                    push_changed(&mut changed_indices, idx);
                    for (line, reported) in self.early.remove(&key(command_id)).unwrap_or_default()
                    {
                        let (sub_changed, sub_created) = self.apply_message(&line, reported);
                        for i in sub_changed {
                            push_changed(&mut changed_indices, i);
                        }
                        created.extend(sub_created);
                    }
                }
            }
            EngineMessage::NettingStatus {
                command_id,
                legs,
                stopped,
                ts_event,
                ..
            } => {
                let Some(&idx) = self.by_command.get(&key(command_id)) else {
                    return (Vec::new(), Vec::new());
                };
                let order = &self.orders[idx];
                // Its plan is still to come: the line applies to the legs the plan names.
                if order.netting.as_ref().is_none_or(|n| n.plan.is_none())
                    && !order.state.is_terminal()
                {
                    self.early
                        .entry(key(command_id))
                        .or_default()
                        .push((msg.clone(), None));
                }
                if self.orders[idx].netting.is_none() {
                    if stopped.is_some()
                        && !self.plan_legs.contains_key(&key(command_id))
                        && let Some(first_id) = self.orders[idx].client_order_id.clone()
                    {
                        let order = &mut self.orders[idx];
                        let first = order.own_leg(&first_id);
                        order.netting = Some(Netting {
                            plan: None,
                            legs: vec![first],
                            status: order.state,
                            stopped: None,
                        });
                        order.avg_px = None;
                    } else {
                        return (Vec::new(), Vec::new());
                    }
                }
                let Some(netting) = self.orders[idx].netting.as_mut() else {
                    return (Vec::new(), Vec::new());
                };
                for reported in legs {
                    let Some(leg) = netting.leg(&reported.client_order_id) else {
                        continue;
                    };
                    if !leg.status.is_some_and(State::has_ended) {
                        if reported.status == NettingLegStatus::Unknown
                            && leg.status != Some(State::Unknown)
                        {
                            leg.unknown_reason = Some(UnknownReason::DeadlineExpired);
                        }
                        leg.status = Some(match reported.status {
                            NettingLegStatus::Unknown => State::Unknown,
                            NettingLegStatus::NotSent => State::NotSent,
                        });
                    }
                }
                if let Some(reason) = stopped {
                    if let Some(plan) = netting.plan.as_mut() {
                        plan.stopped = Some(reason.clone());
                    } else {
                        netting.stopped = Some(reason.clone());
                    }
                }
                self.orders[idx].run_id = self.current_run_id.clone();
                self.settle(idx, Some(*ts_event));
                push_changed(&mut changed_indices, idx);
            }
            EngineMessage::OrderSnapshot {
                command_id,
                client_order_id,
                status,
                filled_qty,
                avg_px,
                venue_order_id,
                custody,
                reason,
                ts_event,
                ..
            } if self.has_legs(command_id) => {
                let Some(seed) = reported_order else {
                    eprintln!("ignored order_snapshot {command_id}: account is not configured");
                    return (Vec::new(), Vec::new());
                };
                let idx = self.by_command[&key(command_id)];
                let order = &mut self.orders[idx];
                if order.account != seed.account {
                    eprintln!(
                        "ignored order_snapshot {command_id}: order belongs to another account"
                    );
                    return (Vec::new(), Vec::new());
                }
                order.run_id = self.current_run_id.clone();
                let open_leg = order
                    .netting
                    .as_mut()
                    .and_then(|netting| netting.leg(client_order_id))
                    .is_some_and(|leg| !leg.status.is_some_and(State::has_ended));
                if open_leg && order.client_order_id.as_ref() == Some(client_order_id) {
                    order.custody = *custody;
                    if venue_order_id.is_some() {
                        order.venue_order_id = venue_order_id.clone();
                    }
                }
                if self
                    .apply_leg(
                        command_id,
                        client_order_id,
                        State::from(*status),
                        Some(filled_qty),
                        avg_px.as_deref(),
                        reason.as_deref(),
                        *ts_event,
                    )
                    .is_some()
                {
                    push_changed(&mut changed_indices, idx);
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
                reason,
                custody,
                ts_event,
                ..
            } if self.has_legs(command_id) => {
                let idx = self.by_command[&key(command_id)];
                self.orders[idx].run_id = self.current_run_id.clone();
                let order = &mut self.orders[idx];
                let Some(ended) = order
                    .netting
                    .as_mut()
                    .and_then(|netting| netting.leg(client_order_id))
                    .map(|leg| leg.status.is_some_and(State::has_ended))
                else {
                    return (Vec::new(), Vec::new());
                };
                // The leg moves no more, but the event still answers its cancel or modify.
                if ended {
                    if self.answer_command(
                        cause_command_id.as_deref(),
                        *event,
                        reason.as_ref(),
                        *ts_event,
                    ) {
                        push_changed(&mut changed_indices, idx);
                    }
                    return (changed_indices, created);
                }
                // A held order is the primary of its intent: its record still says where it is held.
                if order.client_order_id.as_ref() == Some(client_order_id) {
                    order.custody = *custody;
                    if venue_order_id.is_some() {
                        order.venue_order_id = venue_order_id.clone();
                    }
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
                let command_refusal = matches!(
                    event,
                    OrderEventKind::ModifyRejected | OrderEventKind::CancelRejected
                );
                self.answer_command(
                    cause_command_id.as_deref(),
                    *event,
                    reason.as_ref(),
                    *ts_event,
                );
                if self
                    .apply_leg(
                        command_id,
                        client_order_id,
                        State::from(*status),
                        filled_qty.as_deref(),
                        avg_px.as_deref(),
                        reason.as_deref().filter(|_| !command_refusal),
                        *ts_event,
                    )
                    .is_some()
                {
                    push_changed(&mut changed_indices, idx);
                }
            }
            EngineMessage::OrderSnapshot {
                command_id,
                symbol,
                client_order_id,
                venue_order_id,
                side,
                order_type,
                quantity,
                price,
                trigger_price,
                status,
                filled_qty,
                avg_px,
                custody,
                stop_in_market,
                reduce_only,
                closes_position,
                reason,
                ts_event,
                ..
            } => {
                let Some(seed) = reported_order else {
                    eprintln!("ignored order_snapshot {command_id}: account is not configured");
                    return (Vec::new(), Vec::new());
                };
                let id = key(command_id);
                if self.by_sub_command.contains_key(&id)
                    || self.clx_ids.contains_key(&id)
                    || self.settings_ids.contains_key(&id)
                    || self.external_cancel_ids.contains_key(&id)
                {
                    eprintln!("ignored order_snapshot {command_id}: command id is reserved");
                    return (Vec::new(), Vec::new());
                }
                let state = State::from(*status);
                let idx = if let Some(&idx) = self.by_command.get(&id) {
                    if self.orders[idx].account != seed.account {
                        eprintln!(
                            "ignored order_snapshot {command_id}: order belongs to another account"
                        );
                        return (Vec::new(), Vec::new());
                    }
                    if self.orders[idx].state.is_terminal() {
                        return (Vec::new(), Vec::new());
                    }
                    if self.orders[idx].state != State::Unknown
                        && self.orders[idx]
                            .history
                            .iter()
                            .filter_map(|h| h.ts_event)
                            .max()
                            .is_some_and(|t| *ts_event < t)
                    {
                        return (Vec::new(), Vec::new());
                    }
                    if self.orders[idx].state != state {
                        self.resolve(idx, state, Some(*ts_event));
                    }
                    if self.orders[idx].state.is_terminal() {
                        self.supersede_open_commands(idx, Some(*ts_event));
                    }
                    idx
                } else {
                    let mut created_order = NewOrder {
                        command_id: command_id.clone(),
                        ..seed.clone()
                    }
                    .into_order(HistoryEntry {
                        state,
                        ts_gateway: None,
                        ts_event: Some(*ts_event),
                    });
                    created_order.run_id = self.current_run_id.clone();
                    self.insert_order(created_order)
                };
                let current_run_id = self.current_run_id.clone();
                let order = &mut self.orders[idx];
                order.run_id = current_run_id;
                order.command_id = command_id.clone();
                order.kind = seed.kind;
                order.symbol = symbol.clone();
                order.client_order_id = Some(client_order_id.clone());
                order.venue_order_id = venue_order_id.clone();
                order.side = Some(
                    match side {
                        tickbrew_proto::Side::Buy => "buy",
                        tickbrew_proto::Side::Sell => "sell",
                    }
                    .into(),
                );
                order.order_type = order_type.as_str().into();
                order.quantity = quantity.clone();
                order.price = price.clone();
                order.trigger_price = trigger_price.clone();
                order.filled_quantity = Some(filled_qty.clone());
                order.avg_px = avg_px.clone();
                order.custody = *custody;
                order.stop_in_market = *stop_in_market;
                order.reduce_only = *reduce_only;
                order.closes_position = closes_position.clone();
                if reason.is_some() {
                    order.reason = reason.clone();
                }
                push_changed(&mut changed_indices, idx);
            }
            EngineMessage::CommandReceived {
                command_id,
                client_order_id,
                ..
            } => {
                // An intent with no primary names no order.
                if client_order_id.is_empty() {
                    if let Some(&idx) = self.by_command.get(&key(command_id)) {
                        self.orders[idx].run_id = self.current_run_id.clone();
                        if self.orders[idx].state == State::Forwarded
                            && self.resolve(idx, State::Received, None).is_some()
                        {
                            push_changed(&mut changed_indices, idx);
                        }
                    }
                } else if let Some(&idx) = self.by_command.get(&key(command_id)) {
                    self.orders[idx].run_id = self.current_run_id.clone();
                    self.orders[idx].client_order_id = Some(client_order_id.clone());
                    // Not an order state: it never resolves `unknown` and never moves a later state backwards.
                    if self.orders[idx].state == State::Forwarded {
                        if self.resolve(idx, State::Received, None).is_some() {
                            push_changed(&mut changed_indices, idx);
                        }
                    } else {
                        push_changed(&mut changed_indices, idx);
                    }
                } else if let Some(at) = self.command_at(command_id)
                    && self.move_command(at, CommandState::Received, None, None, None)
                {
                    push_changed(&mut changed_indices, at.0);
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
                leaves_qty,
                avg_px,
                quantity,
                price,
                trigger_price,
                reason,
                custody,
                ts_event,
                ..
            } => {
                let state = State::from(*status);
                let idx = if let Some(&idx) = self.by_command.get(&key(command_id)) {
                    if self.resolve(idx, state, Some(*ts_event)).is_none() {
                        return (Vec::new(), Vec::new());
                    }
                    idx
                } else if let Some(close) = reported_order {
                    let idx = self.orders.len();
                    let mut order = close.into_order(HistoryEntry {
                        state,
                        ts_gateway: None,
                        ts_event: Some(*ts_event),
                    });
                    order.run_id = self.current_run_id.clone();
                    self.by_command.insert(key(command_id), idx);
                    self.orders.push(order);
                    idx
                } else {
                    return (Vec::new(), Vec::new());
                };
                let current_run_id = self.current_run_id.clone();
                let order = &mut self.orders[idx];
                order.run_id = current_run_id;
                // At creation the engine may only report quantities remaining and filled. Use an exact
                // reported value when it is the whole quantity; otherwise leave it unspecified.
                if order.quantity.is_empty() {
                    order.quantity = reported_quantity(
                        quantity.as_ref(),
                        state,
                        filled_qty.as_ref(),
                        leaves_qty.as_ref(),
                    );
                }
                order.client_order_id = Some(client_order_id.clone());
                order.custody = *custody;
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
                self.answer_command(
                    cause_command_id.as_deref(),
                    *event,
                    reason.as_ref(),
                    *ts_event,
                );
                if self.orders[idx].state.is_terminal() {
                    self.supersede_open_commands(idx, Some(*ts_event));
                }
                push_changed(&mut changed_indices, idx);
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
                if let Some(&idx) = self.by_command.get(&key(command_id)) {
                    let current_run_id = self.current_run_id.clone();
                    if let Some(order) = self.resolve(idx, State::Refused, None) {
                        order.reason = Some(format!("{code}: {message}"));
                        order.run_id = current_run_id;
                        self.supersede_open_commands(idx, None);
                        push_changed(&mut changed_indices, idx);
                    }
                } else if let Some(at) = self.command_at(command_id) {
                    // The command never reached NautilusTrader; the order is exactly as it was.
                    if self.move_command(
                        at,
                        CommandState::Refused,
                        Some(format!("{code}: {message}")),
                        None,
                        None,
                    ) {
                        push_changed(&mut changed_indices, at.0);
                    }
                }
            }
            EngineMessage::Conversion {
                stage,
                order_command_id,
                cause_command_id,
                market_command_id,
                route,
                quantity,
                reduce_only,
                reason,
                ..
            } => {
                let Some(&idx) = self.by_command.get(&key(order_command_id)) else {
                    return (Vec::new(), Vec::new());
                };
                self.orders[idx].run_id = self.current_run_id.clone();
                let market_now = matches!(
                    (stage, route),
                    (
                        ConversionStage::Started,
                        ConversionRoute::Direct | ConversionRoute::Together
                    ) | (ConversionStage::MarketSubmitted, _)
                );
                if market_now && let Some(quantity) = quantity {
                    // A repeated line creates nothing and so changes nothing.
                    if self
                        .create_market(idx, market_command_id, quantity, *reduce_only == Some(true))
                        .is_some()
                    {
                        push_changed(&mut changed_indices, self.orders.len() - 1);
                        push_changed(&mut changed_indices, idx);
                        created.push(market_command_id.clone());
                    }
                }
                // A converted modify is `converted` from the moment the engine begins; an `aborted` conversion
                // says why no market order follows.
                if let Some(at) = self.command_at(cause_command_id) {
                    let moved = match stage {
                        ConversionStage::Started => {
                            let moved =
                                self.move_command(at, CommandState::Converted, None, None, None);
                            if moved {
                                // The refusal NautilusTrader sent first is superseded: from here on `reason`
                                // is set only if the conversion is aborted.
                                self.orders[at.0].commands[at.1].reason = None;
                            }
                            moved
                        }
                        ConversionStage::Aborted => {
                            let command = &mut self.orders[at.0].commands[at.1];
                            let settled = command.state == CommandState::Converted
                                && command.reason.is_none();
                            if settled {
                                command.reason = reason.clone();
                            }
                            settled
                        }
                        ConversionStage::MarketSubmitted => false,
                    };
                    if moved {
                        push_changed(&mut changed_indices, at.0);
                    }
                }
            }
            _ => {}
        }
        (changed_indices, created)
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
            kind: "cfd".into(),
            side: "buy".into(),
            order_type: "limit".into(),
            quantity: "1".into(),
            price: Some("99.75".into()),
            trigger_price: None,
            stop_in_market: Some(StopInMarket::Reject),
            custody: Custody::Venue,
            closes_position: None,
        }
    }

    fn restored_snapshot(id: &str) -> EngineMessage {
        serde_json::from_value(json!({
            "v":1,"type":"order_snapshot","command_id":id,"account":"SIM-001",
            "symbol":"RESTORED","client_order_id":"O-1","venue_order_id":"V-restored",
            "side":"sell","order_type":"stop_limit","quantity":"10","price":"102",
            "trigger_price":"101","status":"partially_filled","filled_qty":"2","avg_px":"100",
            "custody":"local","stop_in_market":null,"reduce_only":true,"closes_position":"P-1",
            "ts_event":42,"ts_init":43
        }))
        .unwrap()
    }

    fn restore(book: &OrderBook, msg: &EngineMessage, account: Option<&str>) {
        book.apply_engine_with_close(
            msg,
            account.map(|account| NewOrder {
                account: account.into(),
                ..new_order("unused")
            }),
        );
    }

    #[test]
    fn restored_order_is_published_followed_and_cancelable() {
        let hub = Hub::default();
        let book = OrderBook::new(hub.clone());
        book.set_link_up();
        let (_, mut account_rx) = book.snapshot_and_subscribe("SIM-001");
        let mut order_rx = hub.subscribe(&order_topic("SIM-001", "aa"));
        restore(&book, &restored_snapshot("AA"), Some("SIM-001"));
        let order = book.order_of_account("SIM-001", "aa").unwrap();
        let value = serde_json::to_value(&order).unwrap();
        assert_eq!(
            value,
            json!({
                "command_id":"AA","path":"SIM-001","symbol":"RESTORED","side":"sell",
                "order_type":"stop_limit","quantity":"10","price":"102","trigger_price":"101",
                "state":"partially_filled","client_order_id":"O-1","venue_order_id":"V-restored",
                "filled_quantity":"2","avg_px":"100","fills":[],"reason":null,"unknown_reason":null,
                "late":false,"stop_in_market":null,"reduce_only":true,"closes_position":"P-1",
                "converted_from":null,"converted_to":null,"custody":"local","commands":[],
                "history":[{"state":"partially_filled","ts_event":42}]
            })
        );
        assert_eq!(order.kind, "cfd");
        assert_eq!(*account_rx.try_recv().unwrap(), update_message(&order));
        assert_eq!(*order_rx.try_recv().unwrap(), update_message(&order));
        assert!(account_rx.try_recv().is_err());
        assert!(order_rx.try_recv().is_err());
        assert!(matches!(
            book.dispatch("SIM-001", "aa", CommandOp::Cancel, "cancel", None),
            Dispatched::New(_, _)
        ));
        assert_eq!(
            book.order_of_account("SIM-001", "aa")
                .unwrap()
                .commands
                .len(),
            1
        );
        book.apply_engine(&event(
            OrderEventKind::Canceled,
            OrderStatus::Canceled,
            "aa",
        ));
        assert_eq!(
            book.order_of_account("SIM-001", "aa").unwrap().state,
            State::Canceled
        );
        book.apply_engine(&event(
            OrderEventKind::Accepted,
            OrderStatus::Accepted,
            "unknown",
        ));
        assert_eq!(book.orders_of("SIM-001").len(), 1);
    }

    #[test]
    fn terminal_restored_snapshot_supersedes_open_commands() {
        for state in [
            CommandState::Forwarded,
            CommandState::Received,
            CommandState::Pending,
        ] {
            let hub = Hub::default();
            let book = OrderBook::new(hub.clone());
            working(&book);
            assert!(matches!(cancel(&book, "c1"), Dispatched::New(..)));
            assert!(matches!(modify(&book, "m1"), Dispatched::New(..)));
            for id in ["c1", "m1"] {
                if state == CommandState::Received {
                    book.apply_engine(&EngineMessage::CommandReceived {
                        command_id: id.into(),
                        client_order_id: "O-1".into(),
                        duplicate: false,
                    });
                } else if state == CommandState::Pending {
                    let (kind, status) = if id == "c1" {
                        (OrderEventKind::PendingCancel, OrderStatus::PendingCancel)
                    } else {
                        (OrderEventKind::PendingUpdate, OrderStatus::PendingUpdate)
                    };
                    book.apply_engine(&cause(kind, status, id, None));
                }
            }
            let before = book.order_of_account("SIM-001", "aa").unwrap();
            assert!(before.commands.iter().all(|c| c.state == state));
            let (_, mut rx) = book.order_snapshot_and_subscribe("SIM-001", "aa").unwrap();
            let mut value = serde_json::to_value(restored_snapshot("aa")).unwrap();
            value["status"] = json!("filled");
            let snapshot = serde_json::from_value(value).unwrap();
            restore(&book, &snapshot, Some("SIM-001"));
            let order = book.order_of_account("SIM-001", "aa").unwrap();
            assert_eq!(order.state, State::Filled);
            assert!(!order.late);
            assert_eq!(order.history.len(), before.history.len() + 1);
            for (command, old) in order.commands.iter().zip(&before.commands) {
                assert_eq!(command.state, CommandState::Superseded);
                assert_eq!(command.history.len(), old.history.len() + 1);
                assert_eq!(
                    command.history.last().unwrap().state,
                    CommandState::Superseded
                );
                assert_eq!(command.history.last().unwrap().ts_event, Some(42));
                assert!(!command.late);
                assert!(command.reason.is_none());
                assert!(command.unknown_reason.is_none());
            }
            assert_eq!(*rx.try_recv().unwrap(), update_message(&order));
            assert!(rx.try_recv().is_err());
            restore(&book, &snapshot, Some("SIM-001"));
            assert!(rx.try_recv().is_err());
            assert_eq!(
                serde_json::to_value(book.order_of_account("SIM-001", "aa").unwrap()).unwrap(),
                serde_json::to_value(order).unwrap()
            );
        }
    }

    #[test]
    fn restarted_primary_snapshot_then_denial_keeps_restart_reason() {
        let book = OrderBook::new(Hub::default());
        book.set_link_up();
        let mut snapshot = serde_json::to_value(restored_snapshot("aa")).unwrap();
        snapshot["status"] = json!("released");
        restore(
            &book,
            &serde_json::from_value(snapshot).unwrap(),
            Some("SIM-001"),
        );
        let mut denied = event(OrderEventKind::Denied, OrderStatus::Denied, "aa");
        if let EngineMessage::OrderEvent { reason, .. } = &mut denied {
            *reason = Some("stopped: restart".into());
        }
        book.apply_engine(&denied);
        let order = book.order_of_account("SIM-001", "aa").unwrap();
        assert_eq!(order.state, State::Denied);
        assert_eq!(order.reason.as_deref(), Some("stopped: restart"));
    }

    #[test]
    fn restored_snapshot_updates_working_order_and_notifies_watchers() {
        let hub = Hub::default();
        let book = OrderBook::new(hub.clone());
        working(&book);
        let before = book.order_of_account("SIM-001", "aa").unwrap();
        assert_eq!(before.state, State::Accepted);
        let (_, mut account_rx) = book.snapshot_and_subscribe("SIM-001");
        let (_, mut order_rx) = book.order_snapshot_and_subscribe("SIM-001", "aa").unwrap();
        restore(&book, &restored_snapshot("aa"), Some("SIM-001"));
        let order = book.order_of_account("SIM-001", "aa").unwrap();
        assert_eq!(order.state, State::PartiallyFilled);
        assert!(!order.late);
        assert_eq!(order.history.len(), before.history.len() + 1);
        assert_eq!(order.history.last().unwrap().state, State::PartiallyFilled);
        assert_eq!(order.history.last().unwrap().ts_event, Some(42));
        assert_eq!(*account_rx.try_recv().unwrap(), update_message(&order));
        assert_eq!(*order_rx.try_recv().unwrap(), update_message(&order));
        assert!(account_rx.try_recv().is_err());
        assert!(order_rx.try_recv().is_err());
    }

    #[test]
    fn restored_snapshot_preserves_stop_in_market() {
        for policy in ["reject", "market"] {
            let book = OrderBook::new(Hub::default());
            let mut value = serde_json::to_value(restored_snapshot("aa")).unwrap();
            value["stop_in_market"] = json!(policy);
            value["custody"] = json!("venue");
            value["closes_position"] = Value::Null;
            restore(
                &book,
                &serde_json::from_value(value).unwrap(),
                Some("SIM-001"),
            );
            let order = book.order_of_account("SIM-001", "aa").unwrap();
            assert_eq!(
                serde_json::to_value(order).unwrap()["stop_in_market"],
                policy
            );
        }
    }

    #[test]
    fn restored_snapshot_replaces_fields_and_resolves_unknown_only_once() {
        let book = OrderBook::new(Hub::default());
        book.set_link_up();
        book.submit(new_order("aa"));
        book.link_lost();
        let before = book.order_of_account("SIM-001", "aa").unwrap();
        restore(&book, &restored_snapshot("AA"), Some("SIM-001"));
        let order = book.order_of_account("SIM-001", "aa").unwrap();
        assert!(order.late);
        assert_eq!(order.history.len(), before.history.len() + 1);
        assert_eq!(order.history.last().unwrap().ts_event, Some(42));
        assert_eq!(order.state, State::PartiallyFilled);
        assert_eq!(order.symbol, "RESTORED");
        assert_eq!(order.side.as_deref(), Some("sell"));
        assert_eq!(order.order_type, "stop_limit");
        assert_eq!(order.quantity, "10");
        assert_eq!(order.price.as_deref(), Some("102"));
        assert_eq!(order.trigger_price.as_deref(), Some("101"));
        assert_eq!(order.client_order_id.as_deref(), Some("O-1"));
        assert_eq!(order.venue_order_id.as_deref(), Some("V-restored"));
        assert_eq!(order.filled_quantity.as_deref(), Some("2"));
        assert_eq!(order.avg_px.as_deref(), Some("100"));
        assert_eq!(order.custody, Custody::Local);
        assert_eq!(order.stop_in_market, None);
        assert!(order.reduce_only);
        assert_eq!(order.closes_position.as_deref(), Some("P-1"));
        let mut value = serde_json::to_value(restored_snapshot("aa")).unwrap();
        value["price"] = Value::Null;
        value["trigger_price"] = Value::Null;
        value["venue_order_id"] = Value::Null;
        value["avg_px"] = Value::Null;
        value["closes_position"] = Value::Null;
        value["reduce_only"] = json!(false);
        restore(
            &book,
            &serde_json::from_value(value).unwrap(),
            Some("SIM-001"),
        );
        let repeated = book.order_of_account("SIM-001", "AA").unwrap();
        assert_eq!(repeated.history.len(), order.history.len());
        assert!(repeated.price.is_none());
        assert!(repeated.trigger_price.is_none());
        assert!(repeated.venue_order_id.is_none());
        assert!(repeated.avg_px.is_none());
        assert!(repeated.closes_position.is_none());
        assert!(!repeated.reduce_only);
        assert!(repeated.late);
    }

    #[test]
    fn restored_snapshots_ignore_terminal_unknown_account_and_id_collisions() {
        let book = OrderBook::new(Hub::default());
        book.set_link_up();
        book.submit(new_order("aa"));
        book.apply_engine(&event(OrderEventKind::Filled, OrderStatus::Filled, "aa"));
        book.submit(new_order("bb"));
        assert!(matches!(
            book.dispatch("SIM-001", "bb", CommandOp::Cancel, "cancel", None),
            Dispatched::New(_, _)
        ));
        assert!(matches!(
            book.dispatch(
                "SIM-001",
                "bb",
                CommandOp::Modify,
                "modify",
                Some(Requested {
                    quantity: None,
                    price: Some("99".into()),
                    trigger_price: None,
                    stop_in_market: StopInMarket::Reject,
                })
            ),
            Dispatched::New(_, _)
        ));
        assert!(book.reserve_clx("panic", vec!["SIM-001".into()]));
        let before = serde_json::to_value(book.orders_of("SIM-001")).unwrap();
        let (_, mut rx) = book.snapshot_and_subscribe("SIM-001");
        for id in ["AA", "CANCEL", "MODIFY", "PANIC"] {
            restore(&book, &restored_snapshot(id), Some("SIM-001"));
        }
        restore(&book, &restored_snapshot("new"), None);
        restore(&book, &restored_snapshot("BB"), Some("OTHER"));
        assert_eq!(
            serde_json::to_value(book.orders_of("SIM-001")).unwrap(),
            before
        );
        assert!(book.orders_of("OTHER").is_empty());
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn a_snapshot_of_another_account_leaves_a_planned_record_alone() {
        let book = OrderBook::new(Hub::default());
        book.set_link_up();
        book.submit(new_order("aa"));
        let plan = serde_json::from_value(json!({
            "v":1,"type":"netting_plan","command_id":"aa","account":"SIM-001","symbol":"SYN",
            "virtual_id":"virtual-SYN","origin":"submit","side":"sell","quantity":"1",
            "legs":[{"client_order_id":"O-1","kind":"close","side":"sell","position_id":"P-1",
                "quantity":"1","after_closes":false}],
            "cut":null,"last":true,"ts_event":1
        }))
        .unwrap();
        book.apply_engine(&plan);
        let before = serde_json::to_value(book.orders_of("SIM-001")).unwrap();
        restore(&book, &restored_snapshot("aa"), Some("OTHER"));
        assert_eq!(
            serde_json::to_value(book.orders_of("SIM-001")).unwrap(),
            before
        );
    }

    #[test]
    fn close_reservation_covers_every_working_and_terminal_state() {
        for state in [
            "forwarded",
            "received",
            "submitted",
            "accepted",
            "triggered",
            "emulated",
            "released",
            "pending_update",
            "pending_cancel",
            "partially_filled",
            "filled",
            "canceled",
            "expired",
            "denied",
            "rejected",
            "refused",
            "unknown",
        ] {
            let book = OrderBook::new(Hub::default());
            book.set_link_up();
            let close = |id: &str| NewOrder {
                closes_position: Some("P-1".into()),
                ..new_order(id)
            };
            assert!(matches!(book.submit(close("aa")), Submitted::New(_)));
            match state {
                "forwarded" => {}
                "received" => {
                    book.apply_engine(&EngineMessage::CommandReceived {
                        command_id: "aa".into(),
                        client_order_id: "O-1".into(),
                        duplicate: false,
                    });
                }
                "unknown" => book.deadline_expired("aa"),
                "refused" => {
                    book.apply_engine(&EngineMessage::Error {
                        command_id: Some("aa".into()),
                        code: tickbrew_proto::ErrorCode::InvalidValue,
                        message: "refused".into(),
                    });
                }
                _ => {
                    let mut snapshot = serde_json::to_value(restored_snapshot("aa")).unwrap();
                    snapshot["status"] = json!(state);
                    restore(
                        &book,
                        &serde_json::from_value(snapshot).unwrap(),
                        Some("SIM-001"),
                    );
                }
            }
            let order = book.order_of_account("SIM-001", "aa").unwrap();
            assert_eq!(serde_json::to_value(order.state).unwrap(), state);
            let result = book.submit(close("bb"));
            let working = matches!(
                state,
                "forwarded"
                    | "received"
                    | "submitted"
                    | "accepted"
                    | "triggered"
                    | "emulated"
                    | "released"
                    | "pending_update"
                    | "pending_cancel"
                    | "partially_filled"
            );
            if working {
                assert!(matches!(result, Submitted::CloseInFlight), "{state}");
                assert!(book.order_of_account("SIM-001", "bb").is_none());
            } else {
                assert!(matches!(result, Submitted::New(_)), "{state}");
            }
        }
    }

    #[test]
    fn same_state_snapshot_updates_fields_without_history_or_late_change() {
        for late in [false, true] {
            let book = OrderBook::new(Hub::default());
            book.set_link_up();
            book.submit(new_order("aa"));
            if late {
                book.deadline_expired("aa");
            }
            restore(&book, &restored_snapshot("aa"), Some("SIM-001"));
            let before = book.order_of_account("SIM-001", "aa").unwrap();
            assert_eq!(before.late, late);
            let (_, mut rx) = book.snapshot_and_subscribe("SIM-001");
            let mut value = serde_json::to_value(restored_snapshot("aa")).unwrap();
            value["quantity"] = json!("20");
            value["price"] = json!("103");
            value["filled_qty"] = json!("3");
            value["ts_event"] = json!(99);
            restore(
                &book,
                &serde_json::from_value(value).unwrap(),
                Some("SIM-001"),
            );
            let after = book.order_of_account("SIM-001", "aa").unwrap();
            assert_eq!(
                serde_json::to_value(&after.history).unwrap(),
                serde_json::to_value(&before.history).unwrap()
            );
            assert_eq!(after.late, late);
            assert_eq!(after.quantity, "20");
            assert_eq!(after.price.as_deref(), Some("103"));
            assert_eq!(after.filled_quantity.as_deref(), Some("3"));
            assert_eq!(*rx.try_recv().unwrap(), update_message(&after));
            assert!(rx.try_recv().is_err());
        }
    }

    #[test]
    fn unknown_id_terminal_snapshot_is_stored_without_reservation_or_forwarding() {
        for state in ["filled", "canceled", "expired", "denied", "rejected"] {
            let book = OrderBook::new(Hub::default());
            book.set_link_up();
            let (_, mut rx) = book.snapshot_and_subscribe("SIM-001");
            let mut value = serde_json::to_value(restored_snapshot("aa")).unwrap();
            value["status"] = json!(state);
            let forwarded = book.apply_engine_with_close(
                &serde_json::from_value(value).unwrap(),
                Some(new_order("aa")),
            );
            assert!(forwarded.is_empty());
            let stored = book.order_of_account("SIM-001", "aa").unwrap();
            assert!(stored.state.is_terminal());
            assert_eq!(serde_json::to_value(stored.state).unwrap(), state);
            assert_eq!(stored.history.len(), 1);
            assert_eq!(*rx.try_recv().unwrap(), update_message(&stored));
            assert!(rx.try_recv().is_err());
            assert!(matches!(
                book.submit(NewOrder {
                    closes_position: Some("P-1".into()),
                    ..new_order("bb")
                }),
                Submitted::New(_)
            ));
            assert!(matches!(
                book.dispatch("SIM-001", "aa", CommandOp::Cancel, "cancel", None),
                Dispatched::Refused(_)
            ));
        }
    }

    #[test]
    fn restored_close_reserves_its_position() {
        let book = OrderBook::new(Hub::default());
        book.set_link_up();
        restore(&book, &restored_snapshot("aa"), Some("SIM-001"));
        assert!(matches!(
            book.submit(NewOrder {
                closes_position: Some("P-1".into()),
                ..new_order("bb")
            }),
            Submitted::CloseInFlight
        ));
    }

    #[test]
    fn closing_orders_reserve_the_position_while_in_flight() {
        let book = OrderBook::new(Hub::default());
        book.set_link_up();
        let close = |id: &str| NewOrder {
            closes_position: Some("P-1".into()),
            order_type: "market".into(),
            price: None,
            stop_in_market: None,
            ..new_order(id)
        };
        let Submitted::New(order) = book.submit(close("aa")) else {
            panic!("close not recorded");
        };
        assert_eq!(order.closes_position.as_deref(), Some("P-1"));
        assert!(order.reduce_only);
        assert!(matches!(book.submit(close("AA")), Submitted::Duplicate(_)));
        assert!(matches!(book.submit(new_order("aa")), Submitted::Conflict));
        assert!(matches!(book.submit(close("bb")), Submitted::CloseInFlight));
        book.apply_engine(&EngineMessage::CommandReceived {
            command_id: "aa".into(),
            client_order_id: "O-1".into(),
            duplicate: false,
        });
        assert!(matches!(book.submit(close("bb")), Submitted::CloseInFlight));
        book.apply_engine(&event(
            OrderEventKind::Submitted,
            OrderStatus::Submitted,
            "aa",
        ));
        assert!(matches!(book.submit(close("bb")), Submitted::CloseInFlight));
        book.apply_engine(&event(
            OrderEventKind::Accepted,
            OrderStatus::Accepted,
            "aa",
        ));
        assert!(matches!(book.submit(close("bb")), Submitted::CloseInFlight));
        book.apply_engine(&event(
            OrderEventKind::Rejected,
            OrderStatus::Rejected,
            "aa",
        ));
        assert!(matches!(book.submit(close("bb")), Submitted::New(_)));
        book.deadline_expired("bb");
        let order = book.order_of_account("SIM-001", "bb").unwrap();
        assert_eq!(order.unknown_reason, Some(UnknownReason::DeadlineExpired));
        book.apply_engine(&EngineMessage::Error {
            command_id: Some("bb".into()),
            code: tickbrew_proto::ErrorCode::NotOwned,
            message: "external position".into(),
        });
        let order = book.order_of_account("SIM-001", "bb").unwrap();
        assert_eq!(order.state, State::Refused);
        assert_eq!(
            order.reason.as_deref(),
            Some("not_owned: external position")
        );
        assert_eq!(order.closes_position.as_deref(), Some("P-1"));
        let Submitted::New(plain) = book.submit(new_order("cc")) else {
            panic!("submit not recorded");
        };
        let plain = serde_json::to_value(&*plain).unwrap();
        assert_eq!(plain.get("closes_position"), Some(&Value::Null));
    }

    #[test]
    fn closing_orders_keep_the_reservation_until_filled_but_allow_unknown_retries() {
        let book = OrderBook::new(Hub::default());
        book.set_link_up();
        let close = |id: &str| NewOrder {
            closes_position: Some("P-1".into()),
            order_type: "market".into(),
            price: None,
            stop_in_market: None,
            ..new_order(id)
        };
        assert!(matches!(book.submit(close("aa")), Submitted::New(_)));
        for (kind, status) in [
            (
                OrderEventKind::PartiallyFilled,
                OrderStatus::PartiallyFilled,
            ),
            (OrderEventKind::PendingCancel, OrderStatus::PendingCancel),
        ] {
            book.apply_engine(&event(kind, status, "aa"));
            assert!(
                matches!(book.submit(close("bb")), Submitted::CloseInFlight),
                "a close in {status:?} must reserve the position"
            );
            assert!(matches!(book.submit(close("aa")), Submitted::Duplicate(_)));
            assert!(book.order_of_account("SIM-001", "bb").is_none());
        }
        book.apply_engine(&event(OrderEventKind::Filled, OrderStatus::Filled, "aa"));
        assert!(matches!(book.submit(close("bb")), Submitted::New(_)));
        book.deadline_expired("bb");
        let unknown = book.order_of_account("SIM-001", "bb").unwrap();
        assert_eq!(unknown.state, State::Unknown);
        assert_eq!(unknown.unknown_reason, Some(UnknownReason::DeadlineExpired));
        assert!(matches!(book.submit(close("cc")), Submitted::New(_)));
        assert_eq!(
            serde_json::to_value(book.order_of_account("SIM-001", "bb").unwrap()).unwrap(),
            serde_json::to_value(unknown).unwrap()
        );
    }

    fn event(kind: OrderEventKind, status: OrderStatus, id: &str) -> EngineMessage {
        EngineMessage::OrderEvent {
            closes_position: None,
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
            custody: Custody::Venue,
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
            closes_position: None,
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
            custody: Custody::Venue,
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
            stop_in_market: StopInMarket::Reject,
        };
        book.dispatch("SIM-001", "aa", CommandOp::Modify, id, Some(requested))
    }

    fn the_command(book: &OrderBook, i: usize) -> Command {
        book.orders_of("SIM-001")[0].commands[i].clone()
    }

    #[test]
    fn settings_id_cannot_be_used_for_cancel() {
        let book = OrderBook::new(Hub::default());
        working(&book);
        assert!(book.reserve_settings("SET", "SIM-001"));
        let before = serde_json::to_value(book.orders_of("SIM-001")).unwrap();
        assert!(matches!(cancel(&book, "set"), Dispatched::Conflict));
        assert_eq!(
            serde_json::to_value(book.orders_of("SIM-001")).unwrap(),
            before
        );
    }

    #[test]
    fn settings_id_cannot_be_used_for_modify() {
        let book = OrderBook::new(Hub::default());
        working(&book);
        assert!(book.reserve_settings("SET", "SIM-001"));
        let before = serde_json::to_value(book.orders_of("SIM-001")).unwrap();
        assert!(matches!(modify(&book, "set"), Dispatched::Conflict));
        assert_eq!(
            serde_json::to_value(book.orders_of("SIM-001")).unwrap(),
            before
        );
    }

    #[test]
    fn settings_id_cannot_be_used_for_close() {
        let book = OrderBook::new(Hub::default());
        book.set_link_up();
        assert!(book.reserve_settings("SET", "SIM-001"));
        assert!(matches!(
            book.submit(NewOrder {
                closes_position: Some("P-1".into()),
                ..new_order("set")
            }),
            Submitted::Conflict
        ));
        assert!(book.orders_of("SIM-001").is_empty());
    }

    #[test]
    fn settings_id_snapshot_is_ignored_without_publishing() {
        let book = OrderBook::new(Hub::default());
        let (_, mut rx) = book.snapshot_and_subscribe("SIM-001");
        assert!(book.reserve_settings("SET", "SIM-001"));
        restore(&book, &restored_snapshot("set"), Some("SIM-001"));
        assert!(book.orders_of("SIM-001").is_empty());
        assert!(rx.try_recv().is_err());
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
                closes_position: None,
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
                custody: Custody::Venue,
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

    fn conversion(
        stage: ConversionStage,
        route: ConversionRoute,
        cause: &str,
        quantity: Option<&str>,
        reduce_only: Option<bool>,
        reason: Option<&str>,
    ) -> EngineMessage {
        EngineMessage::Conversion {
            stage,
            account: "SIM-001".into(),
            order_command_id: "aa".into(),
            cause_command_id: cause.into(),
            market_command_id: "aa.m".into(),
            route,
            quantity: quantity.map(str::to_owned),
            reduce_only,
            reason: reason.map(str::to_owned),
        }
    }

    fn modify_with_choice(book: &OrderBook, id: &str, choice: StopInMarket) {
        let requested = Requested {
            quantity: None,
            price: None,
            trigger_price: Some("100.00".into()),
            stop_in_market: choice,
        };
        assert!(matches!(
            book.dispatch("SIM-001", "aa", CommandOp::Modify, id, Some(requested)),
            Dispatched::New(..)
        ));
        book.apply_engine(&cause(
            OrderEventKind::ModifyRejected,
            OrderStatus::Accepted,
            id,
            Some("STOP_MARKET SELL order new stop px of 100.00 was in the market: bid=100.00, ask=100.25"),
        ));
    }

    fn order_of(book: &OrderBook, id: &str) -> Order {
        book.order_of_account("SIM-001", id).unwrap()
    }

    #[test]
    fn a_converted_submit_creates_the_market_order_as_received_and_links_both() {
        let book = OrderBook::new(Hub::default());
        book.set_link_up();
        let mut new = new_order("aa");
        new.order_type = "stop".into();
        new.price = None;
        new.trigger_price = Some("100.25".into());
        new.stop_in_market = Some(StopInMarket::Market);
        assert!(matches!(book.submit(new), Submitted::New(_)));
        book.apply_engine(&event(
            OrderEventKind::Rejected,
            OrderStatus::Rejected,
            "aa",
        ));
        assert_eq!(order_of(&book, "aa").state, State::Rejected);
        book.apply_engine(&conversion(
            ConversionStage::Started,
            ConversionRoute::Direct,
            "aa",
            Some("3"),
            Some(false),
            None,
        ));
        let stop = order_of(&book, "aa");
        assert_eq!(
            stop.state,
            State::Rejected,
            "the stop keeps NautilusTrader's answer"
        );
        assert_eq!(stop.converted_to.as_deref(), Some("aa.m"));
        assert_eq!(stop.stop_in_market, Some(StopInMarket::Market));
        let market = order_of(&book, "aa.m");
        assert_eq!(
            (
                market.state,
                market.order_type.as_str(),
                market.side.as_deref().unwrap(),
                market.symbol.as_str(),
                market.quantity.as_str(),
                market.reduce_only,
                market.converted_from.as_deref(),
                market.converted_to.as_deref()
            ),
            (
                State::Received,
                "market",
                "buy",
                "SYN",
                "3",
                false,
                Some("aa"),
                None
            )
        );
        assert_eq!(market.history.len(), 1);
        assert_eq!(
            book.orders_of("SIM-001")
                .iter()
                .map(|o| o.command_id.clone())
                .collect::<Vec<_>>(),
            ["aa", "aa.m"]
        );
        // The market order follows its own engine events, case-insensitively, and the stop is not touched.
        book.apply_engine(&event(
            OrderEventKind::Submitted,
            OrderStatus::Submitted,
            "aa.m",
        ));
        book.apply_engine(&event(OrderEventKind::Filled, OrderStatus::Filled, "AA.m"));
        assert_eq!(order_of(&book, "aa.m").state, State::Filled);
        assert_eq!(order_of(&book, "aa").state, State::Rejected);
        // A repeated line creates nothing more.
        book.apply_engine(&conversion(
            ConversionStage::Started,
            ConversionRoute::Direct,
            "aa",
            Some("3"),
            Some(false),
            None,
        ));
        assert_eq!(book.orders_of("SIM-001").len(), 2);
        assert_eq!(order_of(&book, "aa.m").state, State::Filled);
    }

    #[test]
    fn a_together_conversion_marks_the_market_order_reduce_only_and_the_modify_converted_after_rejected()
     {
        let book = OrderBook::new(Hub::default());
        working(&book);
        modify_with_choice(&book, "m1", StopInMarket::Market);
        assert_eq!(the_command(&book, 0).state, CommandState::Rejected);
        book.apply_engine(&conversion(
            ConversionStage::Started,
            ConversionRoute::Together,
            "m1",
            Some("4"),
            Some(true),
            None,
        ));
        let command = the_command(&book, 0);
        assert_eq!(command.state, CommandState::Converted);
        assert_eq!(
            command.history.iter().map(|h| h.state).collect::<Vec<_>>(),
            [
                CommandState::Forwarded,
                CommandState::Rejected,
                CommandState::Converted
            ]
        );
        assert_eq!(
            command.reason, None,
            "the refusal is superseded by the conversion"
        );
        assert!(order_of(&book, "aa.m").reduce_only);
        assert_eq!(order_of(&book, "aa").converted_to.as_deref(), Some("aa.m"));
        // The stop then follows the engine's own cancel; the converted command is terminal and stays so.
        book.apply_engine(&event(
            OrderEventKind::Canceled,
            OrderStatus::Canceled,
            "aa",
        ));
        let stop = order_of(&book, "aa");
        assert_eq!(stop.state, State::Canceled);
        assert_eq!(stop.commands[0].state, CommandState::Converted);
        assert!(!stop.commands[0].late);
    }

    #[test]
    fn a_cancel_first_conversion_links_the_orders_only_when_the_market_order_is_submitted() {
        let book = OrderBook::new(Hub::default());
        working(&book);
        modify_with_choice(&book, "m1", StopInMarket::Market);
        book.apply_engine(&conversion(
            ConversionStage::Started,
            ConversionRoute::CancelFirst,
            "m1",
            None,
            None,
            None,
        ));
        assert_eq!(the_command(&book, 0).state, CommandState::Converted);
        assert!(order_of(&book, "aa").converted_to.is_none());
        assert!(book.order_of_account("SIM-001", "aa.m").is_none());
        book.apply_engine(&event(
            OrderEventKind::Canceled,
            OrderStatus::Canceled,
            "aa",
        ));
        book.apply_engine(&conversion(
            ConversionStage::MarketSubmitted,
            ConversionRoute::CancelFirst,
            "m1",
            Some("6"),
            Some(false),
            None,
        ));
        let market = order_of(&book, "aa.m");
        assert_eq!(
            (market.state, market.quantity.as_str(), market.reduce_only),
            (State::Received, "6", false)
        );
        assert_eq!(order_of(&book, "aa").converted_to.as_deref(), Some("aa.m"));
        assert_eq!(the_command(&book, 0).state, CommandState::Converted);
    }

    #[test]
    fn an_aborted_conversion_leaves_the_modify_converted_with_a_reason_and_no_market_order() {
        let book = OrderBook::new(Hub::default());
        working(&book);
        modify_with_choice(&book, "m1", StopInMarket::Market);
        book.apply_engine(&conversion(
            ConversionStage::Started,
            ConversionRoute::CancelFirst,
            "m1",
            None,
            None,
            None,
        ));
        book.apply_engine(&event(OrderEventKind::Filled, OrderStatus::Filled, "aa"));
        book.apply_engine(&conversion(
            ConversionStage::Aborted,
            ConversionRoute::CancelFirst,
            "m1",
            None,
            None,
            Some("stop_filled"),
        ));
        let stop = order_of(&book, "aa");
        assert_eq!(stop.state, State::Filled);
        assert!(stop.converted_to.is_none());
        let command = &stop.commands[0];
        assert_eq!(
            (command.state, command.reason.as_deref()),
            (CommandState::Converted, Some("stop_filled"))
        );
        assert!(book.order_of_account("SIM-001", "aa.m").is_none());
    }

    /// Every `order_update` published so far to a subscriber of the account's orders.
    fn drain(rx: &mut tokio::sync::broadcast::Receiver<std::sync::Arc<Value>>) -> Vec<Value> {
        let mut out = Vec::new();
        while let Ok(update) = rx.try_recv() {
            out.push(update.as_ref().clone());
        }
        out
    }

    #[test]
    fn a_conversion_line_publishes_each_changed_order_once_with_every_change_applied() {
        let book = OrderBook::new(Hub::default());
        working(&book);
        modify_with_choice(&book, "m1", StopInMarket::Market);
        let (_, mut rx) = book.snapshot_and_subscribe("SIM-001");
        assert!(drain(&mut rx).is_empty());
        let line = conversion(
            ConversionStage::Started,
            ConversionRoute::Together,
            "m1",
            Some("4"),
            Some(true),
            None,
        );
        let created = book.apply_engine(&line);
        assert_eq!(created, ["aa.m"], "the market order that needs a deadline");
        // One update per changed order: the market order, then the stop, already linked and with its modify
        // `converted` (never a stop that is linked but whose command is still `rejected`).
        let updates = drain(&mut rx);
        let ids: Vec<_> = updates
            .iter()
            .map(|u| u["order"]["command_id"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(ids, ["aa.m", "aa"], "{updates:?}");
        assert_eq!(updates[0]["order"]["state"], "received");
        assert_eq!(updates[1]["order"]["converted_to"], "aa.m");
        assert_eq!(updates[1]["order"]["commands"][0]["state"], "converted");
        // A repeated line changes nothing, publishes nothing and creates nothing.
        assert!(book.apply_engine(&line).is_empty());
        assert!(drain(&mut rx).is_empty());
    }

    #[test]
    fn a_converted_submit_publishes_the_market_order_and_the_linked_stop_once_each() {
        let book = OrderBook::new(Hub::default());
        book.set_link_up();
        let mut new = new_order("aa");
        new.order_type = "stop".into();
        new.price = None;
        new.trigger_price = Some("100.25".into());
        new.stop_in_market = Some(StopInMarket::Market);
        assert!(matches!(book.submit(new), Submitted::New(_)));
        book.apply_engine(&event(
            OrderEventKind::Rejected,
            OrderStatus::Rejected,
            "aa",
        ));
        let (_, mut rx) = book.snapshot_and_subscribe("SIM-001");
        let line = conversion(
            ConversionStage::Started,
            ConversionRoute::Direct,
            "aa",
            Some("3"),
            Some(false),
            None,
        );
        assert_eq!(book.apply_engine(&line), ["aa.m"]);
        let updates = drain(&mut rx);
        assert_eq!(updates.len(), 2, "{updates:?}");
        assert_eq!(updates[1]["order"]["converted_to"], "aa.m");
        assert!(book.apply_engine(&line).is_empty());
        assert!(
            drain(&mut rx).is_empty(),
            "a repeated line publishes nothing"
        );
    }

    #[test]
    fn a_conversion_of_an_unknown_order_or_for_an_unknown_command_changes_nothing() {
        let book = OrderBook::new(Hub::default());
        working(&book);
        let lines = |cause: &str, order: &str| EngineMessage::Conversion {
            stage: ConversionStage::Started,
            account: "SIM-001".into(),
            order_command_id: order.into(),
            cause_command_id: cause.into(),
            market_command_id: format!("{order}.m"),
            route: ConversionRoute::Direct,
            quantity: Some("1".into()),
            reduce_only: Some(false),
            reason: None,
        };
        book.apply_engine(&lines("zz", "zz"));
        assert_eq!(book.orders_of("SIM-001").len(), 1);
        // A known stop whose cause is no command of the book still gets its market order.
        book.apply_engine(&lines("other", "aa"));
        assert_eq!(book.orders_of("SIM-001").len(), 2);
    }

    fn local_event(kind: OrderEventKind, status: OrderStatus, custody: Custody) -> EngineMessage {
        let mut msg = event(kind, status, "aa");
        if let EngineMessage::OrderEvent { custody: c, .. } = &mut msg {
            *c = custody;
        }
        msg
    }

    fn local_new_order() -> NewOrder {
        NewOrder {
            order_type: "stop".into(),
            price: None,
            trigger_price: Some("100.75".into()),
            stop_in_market: None,
            custody: Custody::Local,
            ..new_order("aa")
        }
    }

    #[test]
    fn a_local_order_starts_local_and_follows_the_custody_of_the_engines_last_event() {
        let book = OrderBook::new(Hub::default());
        book.set_link_up();
        let Submitted::New(order) = book.submit(local_new_order()) else {
            panic!("not recorded")
        };
        let json = serde_json::to_value(&*order).unwrap();
        assert_eq!(json["custody"], "local");
        assert_eq!(json["stop_in_market"], Value::Null);
        assert_eq!(json["state"], "forwarded");
        for (kind, status, custody, state, wire) in [
            (
                OrderEventKind::Emulated,
                OrderStatus::Emulated,
                Custody::Local,
                State::Emulated,
                "local",
            ),
            (
                OrderEventKind::Released,
                OrderStatus::Released,
                Custody::Venue,
                State::Released,
                "venue",
            ),
            (
                OrderEventKind::Submitted,
                OrderStatus::Submitted,
                Custody::Venue,
                State::Submitted,
                "venue",
            ),
        ] {
            book.apply_engine(&local_event(kind, status, custody));
            let order = book.orders_of("SIM-001").remove(0);
            assert_eq!(order.state, state);
            assert_eq!(serde_json::to_value(&order).unwrap()["custody"], wire);
            assert_eq!(
                serde_json::to_value(order.state).unwrap(),
                serde_json::to_value(status).unwrap(),
                "the state name is the engine's status name"
            );
        }
    }

    #[test]
    fn a_venue_order_has_custody_venue_and_a_stop_in_market_choice() {
        let book = OrderBook::new(Hub::default());
        book.set_link_up();
        let Submitted::New(order) = book.submit(new_order("aa")) else {
            panic!("not recorded")
        };
        let json = serde_json::to_value(&*order).unwrap();
        assert_eq!(
            (json["custody"].as_str(), json["stop_in_market"].as_str()),
            (Some("venue"), Some("reject"))
        );
    }

    #[test]
    fn an_unknown_local_order_keeps_its_last_custody_and_a_late_event_resolves_it() {
        let book = OrderBook::new(Hub::default());
        book.set_link_up();
        assert!(matches!(book.submit(local_new_order()), Submitted::New(_)));
        book.apply_engine(&local_event(
            OrderEventKind::Emulated,
            OrderStatus::Emulated,
            Custody::Local,
        ));
        book.link_lost();
        let order = book.orders_of("SIM-001").remove(0);
        assert_eq!(
            (order.state, order.custody),
            (State::Unknown, Custody::Local)
        );
        book.apply_engine(&local_event(
            OrderEventKind::Released,
            OrderStatus::Released,
            Custody::Venue,
        ));
        let order = book.orders_of("SIM-001").remove(0);
        assert_eq!(
            (order.state, order.custody, order.late),
            (State::Released, Custody::Venue, true)
        );
    }

    #[test]
    fn an_emulated_order_satisfies_the_deadline_and_is_not_terminal() {
        let book = OrderBook::new(Hub::default());
        book.set_link_up();
        assert!(matches!(book.submit(local_new_order()), Submitted::New(_)));
        book.apply_engine(&local_event(
            OrderEventKind::Emulated,
            OrderStatus::Emulated,
            Custody::Local,
        ));
        book.deadline_expired("aa");
        let order = book.orders_of("SIM-001").remove(0);
        assert_eq!(order.state, State::Emulated);
        assert!(!order.state.is_terminal());
        assert_eq!(order.unknown_reason, None);
        // A cancel of an emulated order is accepted for forwarding.
        assert!(matches!(
            book.dispatch("SIM-001", "AA", CommandOp::Cancel, "c1", None),
            Dispatched::New(..)
        ));
    }
}
