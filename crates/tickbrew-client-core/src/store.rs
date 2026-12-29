//! Pure reactive stores for one account and one quote stream (no I/O).

use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::{
    ClientError, WatchEvent,
    bars::{BarStore, BarsView},
    types::{Balance, ExternalOrder, InstrumentEntry, Instruments, Link, Order, Position, Quote},
};

/// Status of any stream (watch or read).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamStatus {
    Loading,
    Current,
    LinkLost { cause: ClientError },
    NotAvailable { cause: ClientError },
    Forbidden,
    Removed,
    Failed { cause: ClientError },
}

impl StreamStatus {
    pub fn is_current(&self) -> bool {
        matches!(self, Self::Current)
    }

    /// True when cached records are kept from an earlier state and must be shown as old data.
    pub fn is_stale(&self) -> bool {
        matches!(
            self,
            Self::LinkLost { .. } | Self::NotAvailable { .. } | Self::Failed { .. }
        )
    }

    pub fn is_fault(&self) -> bool {
        matches!(
            self,
            Self::LinkLost { .. }
                | Self::NotAvailable { .. }
                | Self::Forbidden
                | Self::Removed
                | Self::Failed { .. }
        )
    }
}

/// Cheap snapshot of a list stream (`Arc` records, no deep copy).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListView<T> {
    pub path: String,
    pub status: StreamStatus,
    pub items: Arc<Vec<Arc<T>>>,
}

/// Cheap snapshot of a single-value stream (`balance`, `link`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValueView<T> {
    pub path: String,
    pub status: StreamStatus,
    pub value: Option<Arc<T>>,
}

/// Interpreted view of `<account>/link`, including accounts with no venue link (simulated accounts).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AccountLink<'a> {
    /// The Gateway reported no link (for example a simulated account): neither a fault nor old data.
    NoneReported,
    /// Current link state reported by the engine.
    Current(&'a Link),
    /// Previously reported link state kept while the stream is no longer `Current`.
    Stale {
        link: &'a Link,
        status: &'a StreamStatus,
    },
    /// No link was reported and the stream is in a fault state.
    Unavailable(&'a StreamStatus),
}

impl AccountLink<'_> {
    pub fn is_fault(&self) -> bool {
        matches!(self, Self::Unavailable(_))
    }

    pub fn is_stale(&self) -> bool {
        matches!(self, Self::Stale { .. })
    }

    pub fn label(&self) -> &str {
        match self {
            Self::NoneReported => "no link reported",
            Self::Current(link) | Self::Stale { link, .. } => &link.state,
            Self::Unavailable(StreamStatus::Forbidden) => "forbidden",
            Self::Unavailable(StreamStatus::Removed) => "removed",
            Self::Unavailable(StreamStatus::NotAvailable { .. }) => "not available",
            Self::Unavailable(StreamStatus::LinkLost { .. }) => "link lost",
            Self::Unavailable(StreamStatus::Failed { .. }) => "failed",
            Self::Unavailable(StreamStatus::Loading | StreamStatus::Current) => "no link reported",
        }
    }
}

static NEXT_RESTART_ID: AtomicU64 = AtomicU64::new(1);

fn next_restart_id() -> u64 {
    NEXT_RESTART_ID.fetch_add(1, Ordering::Relaxed)
}

/// Records of a simulated account reported gone with `unknown_reason = "engine_restarted"` during
/// one engine restart, grouped without a timer (held until the engine link loss ends, and updated
/// in place if a late update for the same restart arrives). External orders are not counted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineRestartLoss {
    /// Process-unique identifier allocated when a restart episode begins.
    pub restart_id: u64,
    pub positions: usize,
    pub orders: usize,
}

/// Consistent snapshot of all streams of one account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountView {
    pub account: String,
    pub orders: ListView<Order>,
    pub external_orders: ListView<ExternalOrder>,
    pub positions: ListView<Position>,
    pub balance: ValueView<Balance>,
    pub link: ValueView<Link>,
    pub instruments: ListView<InstrumentEntry>,
    pub restart_loss: Option<EngineRestartLoss>,
}

impl AccountView {
    pub fn account_link(&self) -> AccountLink<'_> {
        match (&self.link.value, &self.link.status) {
            (Some(link), StreamStatus::Current) => AccountLink::Current(link),
            (Some(link), status) => AccountLink::Stale { link, status },
            (None, StreamStatus::Loading | StreamStatus::Current) => AccountLink::NoneReported,
            (None, status) => AccountLink::Unavailable(status),
        }
    }
}

/// Which supervised watch of an account a [`WatchEvent`] belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccountStream {
    Orders,
    ExternalOrders,
    Positions,
    Balance,
    Link,
}

impl AccountStream {
    pub(crate) fn suffix(self) -> &'static str {
        match self {
            Self::Orders => "/orders",
            Self::ExternalOrders => "/external_orders",
            Self::Positions => "/positions",
            Self::Balance => "/balance",
            Self::Link => "/link",
        }
    }
}

enum EventEffect {
    Message(Value),
    DropData,
    KeepData { changed: bool },
}

/// Single status-transition path shared by every stream.
fn apply_lifecycle(path: &mut String, status: &mut StreamStatus, event: WatchEvent) -> EventEffect {
    let next = match event {
        WatchEvent::Message(value) => return EventEffect::Message(value),
        WatchEvent::Open => return EventEffect::KeepData { changed: false },
        WatchEvent::Resyncing { cause, .. } => StreamStatus::LinkLost { cause },
        WatchEvent::NotAvailable { cause, .. } => StreamStatus::NotAvailable { cause },
        WatchEvent::Renamed { to, .. } => {
            *path = to.clone();
            StreamStatus::LinkLost {
                cause: ClientError::Renamed { path: Some(to) },
            }
        }
        WatchEvent::Forbidden => {
            *status = StreamStatus::Forbidden;
            return EventEffect::DropData;
        }
        WatchEvent::Removed => {
            *status = StreamStatus::Removed;
            return EventEffect::DropData;
        }
        WatchEvent::Failed(cause) => StreamStatus::Failed { cause },
    };
    let changed = *status != next;
    *status = next;
    EventEffect::KeepData { changed }
}

pub(crate) fn status_for_read_error(error: ClientError) -> StreamStatus {
    match error {
        cause @ (ClientError::Forbidden(_) | ClientError::NotFound(_)) => {
            StreamStatus::NotAvailable { cause }
        }
        cause @ (ClientError::Unauthenticated(_)
        | ClientError::Http { status: 400, .. }
        | ClientError::SubprotocolNotSelected
        | ClientError::Decode(_)
        | ClientError::InvalidPath(_)
        | ClientError::InvalidToken
        | ClientError::InvalidServer(_)) => StreamStatus::Failed { cause },
        cause => StreamStatus::LinkLost { cause },
    }
}

fn decode_type(value: &Value) -> Result<&str, ClientError> {
    value
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| ClientError::Decode("message has no string \"type\"".into()))
}

fn decode_field<T: DeserializeOwned>(value: Value, field: &str) -> Result<T, ClientError> {
    let Value::Object(mut map) = value else {
        return Err(ClientError::Decode("message is not a JSON object".into()));
    };
    let inner = map
        .remove(field)
        .ok_or_else(|| ClientError::Decode(format!("message has no \"{field}\" field")))?;
    serde_json::from_value(inner).map_err(|e| ClientError::Decode(e.to_string()))
}

struct ListStore<T> {
    path: String,
    status: StreamStatus,
    items: Arc<Vec<Arc<T>>>,
}

impl<T> ListStore<T> {
    fn new(path: String) -> Self {
        Self {
            path,
            status: StreamStatus::Loading,
            items: Arc::new(Vec::new()),
        }
    }

    fn view(&self) -> ListView<T> {
        ListView {
            path: self.path.clone(),
            status: self.status.clone(),
            items: Arc::clone(&self.items),
        }
    }

    fn replace_all(&mut self, items: Vec<T>) {
        self.items = Arc::new(items.into_iter().map(Arc::new).collect());
        self.status = StreamStatus::Current;
    }

    fn clear(&mut self) {
        if !self.items.is_empty() {
            self.items = Arc::new(Vec::new());
        }
    }
}

struct ValueStore<T> {
    path: String,
    status: StreamStatus,
    value: Option<Arc<T>>,
}

impl<T> ValueStore<T> {
    fn new(path: String) -> Self {
        Self {
            path,
            status: StreamStatus::Loading,
            value: None,
        }
    }

    fn view(&self) -> ValueView<T> {
        ValueView {
            path: self.path.clone(),
            status: self.status.clone(),
            value: self.value.as_ref().map(Arc::clone),
        }
    }

    fn set(&mut self, value: T) {
        self.value = Some(Arc::new(value));
        self.status = StreamStatus::Current;
    }

    fn clear(&mut self) {
        self.value = None;
    }
}

fn is_ended_external_order(state: &str) -> bool {
    matches!(state, "canceled" | "filled" | "expired" | "rejected")
}

/// Pure store for all streams of one account.
pub struct AccountStore {
    account: String,
    orders: ListStore<Order>,
    external_orders: ListStore<ExternalOrder>,
    ended_external_orders: HashSet<String>,
    positions: ListStore<Position>,
    balance: ValueStore<Balance>,
    link: ValueStore<Link>,
    instruments: ListStore<InstrumentEntry>,
    restart_episode: u64,
    restart_loss_published: bool,
    restarted_positions: HashSet<(String, u64)>,
    restarted_orders: HashSet<String>,
    restart_loss: Option<EngineRestartLoss>,
}

impl AccountStore {
    pub fn new(account: &str) -> Self {
        let base = account.trim_end_matches('/').to_owned();
        Self {
            orders: ListStore::new(format!("{base}/orders")),
            external_orders: ListStore::new(format!("{base}/external_orders")),
            ended_external_orders: HashSet::new(),
            positions: ListStore::new(format!("{base}/positions")),
            balance: ValueStore::new(format!("{base}/balance")),
            link: ValueStore::new(format!("{base}/link")),
            instruments: ListStore::new(format!("{base}/instruments")),
            account: base,
            restart_episode: 0,
            restart_loss_published: false,
            restarted_positions: HashSet::new(),
            restarted_orders: HashSet::new(),
            restart_loss: None,
        }
    }

    pub fn view(&self) -> AccountView {
        AccountView {
            account: self.account.clone(),
            orders: self.orders.view(),
            external_orders: self.external_orders.view(),
            positions: self.positions.view(),
            balance: self.balance.view(),
            link: self.link.view(),
            instruments: self.instruments.view(),
            restart_loss: self.restart_loss.clone(),
        }
    }

    fn is_engine_link_unknown(&self) -> bool {
        self.link
            .value
            .as_ref()
            .is_some_and(|l| l.state == "unknown")
    }

    fn begin_restart_episode(&mut self) {
        self.restart_episode = next_restart_id();
        self.restart_loss_published = false;
        self.restarted_positions.clear();
        self.restarted_orders.clear();
    }

    fn flush_restart_loss(&mut self) -> bool {
        let positions = self.restarted_positions.len();
        let orders = self.restarted_orders.len();
        if positions == 0 && orders == 0 {
            return false;
        }
        if !self.restart_loss_published {
            if self.restart_episode == 0 {
                self.restart_episode = next_restart_id();
            }
            self.restart_loss_published = true;
        }
        let next = Some(EngineRestartLoss {
            restart_id: self.restart_episode,
            positions,
            orders,
        });
        if self.restart_loss != next {
            self.restart_loss = next;
            true
        } else {
            false
        }
    }

    /// Applies one [`WatchEvent`] to the given stream; returns `true` when state changed.
    pub fn apply(&mut self, stream: AccountStream, event: WatchEvent) -> bool {
        if let WatchEvent::Renamed { ref to, .. } = event
            && let Some(new_account) = to.strip_suffix(stream.suffix())
        {
            self.account = new_account.to_owned();
        }
        match stream {
            AccountStream::Orders => self.apply_orders(event),
            AccountStream::ExternalOrders => self.apply_external_orders(event),
            AccountStream::Positions => self.apply_positions(event),
            AccountStream::Balance => self.apply_balance(event),
            AccountStream::Link => self.apply_link(event),
        }
    }

    /// Applies a `GET <account>/instruments` result; ignored once `Forbidden` or `Removed`.
    pub fn apply_instruments(&mut self, result: Result<Instruments, ClientError>) -> bool {
        if matches!(
            self.instruments.status,
            StreamStatus::Forbidden | StreamStatus::Removed
        ) {
            return false;
        }
        match result {
            Ok(list) => {
                self.instruments.replace_all(list.instruments);
                true
            }
            Err(error) => {
                let next = status_for_read_error(error);
                let changed = self.instruments.status != next;
                self.instruments.status = next;
                changed
            }
        }
    }

    /// Applies an account-level lifecycle event (`Resyncing`, `Renamed`, `Forbidden`, `Removed`, `Failed`) to `instruments`.
    pub fn apply_instruments_event(&mut self, event: WatchEvent) -> bool {
        if let WatchEvent::Renamed { ref to, .. } = event
            && let Some(new_account) = to.strip_suffix("/instruments")
        {
            self.account = new_account.to_owned();
        }
        match apply_lifecycle(
            &mut self.instruments.path,
            &mut self.instruments.status,
            event,
        ) {
            EventEffect::Message(_) => false,
            EventEffect::DropData => {
                self.instruments.clear();
                true
            }
            EventEffect::KeepData { changed } => changed,
        }
    }

    fn apply_orders(&mut self, event: WatchEvent) -> bool {
        match apply_lifecycle(&mut self.orders.path, &mut self.orders.status, event) {
            EventEffect::DropData => {
                self.orders.clear();
                true
            }
            EventEffect::KeepData { changed } => changed,
            EventEffect::Message(value) => match decode_order_message(value) {
                Ok(OrderMessage::Snapshot(orders)) => {
                    self.orders.replace_all(orders);
                    true
                }
                Ok(OrderMessage::Update(entry)) => {
                    if entry.state == "unknown"
                        && entry.unknown_reason.as_deref() == Some("engine_restarted")
                        && self.restarted_orders.insert(entry.command_id.clone())
                        && !self.is_engine_link_unknown()
                    {
                        self.flush_restart_loss();
                    }
                    let items = Arc::make_mut(&mut self.orders.items);
                    if let Some(slot) = items.iter_mut().find(|o| o.command_id == entry.command_id)
                    {
                        *slot = entry;
                    } else {
                        items.push(entry);
                    }
                    true
                }
                Err(cause) => {
                    self.orders.status = StreamStatus::Failed { cause };
                    true
                }
            },
        }
    }

    fn apply_external_orders(&mut self, event: WatchEvent) -> bool {
        match apply_lifecycle(
            &mut self.external_orders.path,
            &mut self.external_orders.status,
            event,
        ) {
            EventEffect::DropData => {
                self.external_orders.clear();
                self.ended_external_orders.clear();
                true
            }
            EventEffect::KeepData { changed } => changed,
            EventEffect::Message(value) => match decode_external_order_message(value) {
                Ok(ExternalOrderMessage::Snapshot(orders)) => {
                    self.ended_external_orders.clear();
                    let mut active = Vec::with_capacity(orders.len());
                    for order in orders {
                        if is_ended_external_order(&order.state) {
                            self.ended_external_orders.insert(order.order_id);
                        } else {
                            active.push(order);
                        }
                    }
                    self.external_orders.replace_all(active);
                    true
                }
                Ok(ExternalOrderMessage::Update(entry)) => {
                    if is_ended_external_order(&entry.state) {
                        self.ended_external_orders.insert(entry.order_id.clone());
                        if let Some(pos) = self
                            .external_orders
                            .items
                            .iter()
                            .position(|o| o.order_id == entry.order_id)
                        {
                            Arc::make_mut(&mut self.external_orders.items).remove(pos);
                            return true;
                        }
                        return false;
                    }
                    if self.ended_external_orders.contains(&entry.order_id) {
                        return false;
                    }
                    let items = Arc::make_mut(&mut self.external_orders.items);
                    if let Some(slot) = items.iter_mut().find(|o| o.order_id == entry.order_id) {
                        *slot = entry;
                    } else {
                        items.push(entry);
                    }
                    true
                }
                Err(cause) => {
                    self.external_orders.status = StreamStatus::Failed { cause };
                    true
                }
            },
        }
    }

    fn apply_positions(&mut self, event: WatchEvent) -> bool {
        match apply_lifecycle(&mut self.positions.path, &mut self.positions.status, event) {
            EventEffect::DropData => {
                self.positions.clear();
                true
            }
            EventEffect::KeepData { changed } => changed,
            EventEffect::Message(value) => match decode_position_message(value) {
                Ok(PositionMessage::Snapshot(positions)) => {
                    self.positions.replace_all(positions);
                    true
                }
                Ok(PositionMessage::Update(entry)) => {
                    if entry.state == "unknown"
                        && entry.unknown_reason.as_deref() == Some("engine_restarted")
                        && self
                            .restarted_positions
                            .insert((entry.position_id.clone(), entry.ts_opened))
                        && !self.is_engine_link_unknown()
                    {
                        self.flush_restart_loss();
                    }
                    let items = Arc::make_mut(&mut self.positions.items);
                    if entry.is_virtual {
                        // Matches the Gateway's virtual cycle replacement rule (`docs/gateway-api-v1.md` § Virtual positions).
                        items.retain(|p| {
                            !p.is_virtual
                                || p.position_id != entry.position_id
                                || p.ts_opened == entry.ts_opened
                                || p.state == "closed"
                                || (entry.state == "closed" && p.ts_opened > entry.ts_opened)
                        });
                    }
                    if let Some(slot) = items.iter_mut().find(|p| p.key() == entry.key()) {
                        *slot = entry;
                    } else {
                        items.push(entry);
                    }
                    true
                }
                Err(cause) => {
                    self.positions.status = StreamStatus::Failed { cause };
                    true
                }
            },
        }
    }

    fn apply_balance(&mut self, event: WatchEvent) -> bool {
        match apply_lifecycle(&mut self.balance.path, &mut self.balance.status, event) {
            EventEffect::DropData => {
                self.balance.clear();
                true
            }
            EventEffect::KeepData { changed } => changed,
            EventEffect::Message(value) => match decode_typed::<Balance>(value, "balance") {
                Ok(balance) => {
                    self.balance.set(balance);
                    true
                }
                Err(cause) => {
                    self.balance.status = StreamStatus::Failed { cause };
                    true
                }
            },
        }
    }

    /// Clears a stale cached link after a reopened link watch confirmed the Gateway has no link
    /// reported for this account (for example, a simulated account after a Gateway restart).
    pub fn clear_stale_link(&mut self) -> bool {
        if self.link.value.is_some()
            && matches!(
                self.link.status,
                StreamStatus::LinkLost { .. } | StreamStatus::NotAvailable { .. }
            )
        {
            self.link.clear();
            self.link.status = StreamStatus::Loading;
            self.flush_restart_loss();
            true
        } else {
            false
        }
    }

    fn apply_link(&mut self, event: WatchEvent) -> bool {
        // A simulated account never sends a link frame; reopening with no cached link clears a transient fault
        // back to `Loading` ("no link reported") without claiming `Current`.
        if matches!(event, WatchEvent::Open) && self.link.value.is_none() {
            if matches!(
                self.link.status,
                StreamStatus::LinkLost { .. } | StreamStatus::NotAvailable { .. }
            ) {
                self.link.status = StreamStatus::Loading;
                return true;
            }
            return false;
        }
        match apply_lifecycle(&mut self.link.path, &mut self.link.status, event) {
            EventEffect::DropData => {
                self.link.clear();
                self.restart_episode = 0;
                self.restart_loss_published = false;
                self.restarted_positions.clear();
                self.restarted_orders.clear();
                self.restart_loss = None;
                true
            }
            EventEffect::KeepData { changed } => changed,
            EventEffect::Message(value) => match decode_link_message(value) {
                Ok(Some(link)) => {
                    let was_unknown = self.is_engine_link_unknown();
                    let now_unknown = link.state == "unknown";
                    self.link.set(link);
                    if now_unknown && !was_unknown {
                        self.begin_restart_episode();
                    } else if !now_unknown {
                        self.flush_restart_loss();
                    }
                    true
                }
                Ok(None) => {
                    let mut changed =
                        self.link.value.is_some() || self.link.status != StreamStatus::Loading;
                    self.link.clear();
                    self.link.status = StreamStatus::Loading;
                    changed |= self.flush_restart_loss();
                    changed
                }
                Err(cause) => {
                    self.link.status = StreamStatus::Failed { cause };
                    true
                }
            },
        }
    }
}

fn decode_link_message(value: Value) -> Result<Option<Link>, ClientError> {
    let actual = decode_type(&value)?;
    if actual != "link" {
        return Err(ClientError::Decode(format!(
            "expected \"link\" message, got {actual:?}"
        )));
    }
    Link::from_watch_value(value).map_err(ClientError::Decode)
}

enum OrderMessage {
    Snapshot(Vec<Order>),
    Update(Arc<Order>),
}

fn decode_order_message(value: Value) -> Result<OrderMessage, ClientError> {
    match decode_type(&value)? {
        "snapshot" => Ok(OrderMessage::Snapshot(decode_field(value, "orders")?)),
        "order_update" => Ok(OrderMessage::Update(Arc::new(decode_field(
            value, "order",
        )?))),
        other => Err(ClientError::Decode(format!(
            "unexpected orders message type {other:?}"
        ))),
    }
}

enum ExternalOrderMessage {
    Snapshot(Vec<ExternalOrder>),
    Update(Arc<ExternalOrder>),
}

fn decode_external_order_message(value: Value) -> Result<ExternalOrderMessage, ClientError> {
    match decode_type(&value)? {
        "snapshot" => Ok(ExternalOrderMessage::Snapshot(decode_field(
            value,
            "external_orders",
        )?)),
        "external_order_update" => Ok(ExternalOrderMessage::Update(Arc::new(decode_field(
            value,
            "external_order",
        )?))),
        other => Err(ClientError::Decode(format!(
            "unexpected external_orders message type {other:?}"
        ))),
    }
}

enum PositionMessage {
    Snapshot(Vec<Position>),
    Update(Arc<Position>),
}

fn decode_position_message(value: Value) -> Result<PositionMessage, ClientError> {
    match decode_type(&value)? {
        "snapshot" => Ok(PositionMessage::Snapshot(decode_field(value, "positions")?)),
        "position_update" => Ok(PositionMessage::Update(Arc::new(decode_field(
            value, "position",
        )?))),
        other => Err(ClientError::Decode(format!(
            "unexpected positions message type {other:?}"
        ))),
    }
}

fn decode_typed<T: DeserializeOwned>(value: Value, expected_type: &str) -> Result<T, ClientError> {
    let ty = decode_type(&value)?;
    if ty != expected_type {
        return Err(ClientError::Decode(format!(
            "expected {expected_type:?} message, got {ty:?}"
        )));
    }
    serde_json::from_value(value).map_err(|e| ClientError::Decode(e.to_string()))
}

/// Cheap snapshot of one instrument's quote stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuoteView {
    pub path: String,
    pub status: StreamStatus,
    pub quote: Option<Arc<Quote>>,
    pub total: u64,
}

impl QuoteView {
    /// Count of quotes folded since `previous_total`, advancing `previous_total` to `self.total`.
    pub fn folded(&self, previous_total: &mut u64) -> u64 {
        let count = self.total.saturating_sub(*previous_total);
        *previous_total = self.total;
        count
    }
}

/// Pure store for one instrument's quote stream.
pub struct QuoteStore {
    path: String,
    status: StreamStatus,
    quote: Option<Arc<Quote>>,
    total: u64,
    bars: BarStore,
}

impl QuoteStore {
    pub fn new(path: &str) -> Self {
        Self {
            path: path.to_owned(),
            status: StreamStatus::Loading,
            quote: None,
            total: 0,
            bars: BarStore::default(),
        }
    }

    /// The time bars of every quote applied so far, aggregated to `interval_ns`.
    pub fn bars(&mut self, interval_ns: u64) -> BarsView {
        self.bars.view(interval_ns)
    }

    /// Marks a gap in the bar series (for example when the engine link is lost while the quote watch
    /// stays open): the bar in progress and the next bar after quotes resume are partial, without
    /// changing the quote stream's status. Returns `true` when a bar was newly marked partial.
    pub fn link_lost(&mut self) -> bool {
        self.bars.link_lost()
    }

    pub fn view(&self) -> QuoteView {
        QuoteView {
            path: self.path.clone(),
            status: self.status.clone(),
            quote: self.quote.as_ref().map(Arc::clone),
            total: self.total,
        }
    }

    /// Applies one [`WatchEvent`]; returns `true` when state changed.
    pub fn apply(&mut self, event: WatchEvent) -> bool {
        match apply_lifecycle(&mut self.path, &mut self.status, event) {
            EventEffect::DropData => {
                self.quote = None;
                self.bars.clear();
                true
            }
            EventEffect::KeepData { changed } => {
                if self.status.is_stale() {
                    self.bars.link_lost();
                }
                changed
            }
            EventEffect::Message(value) => match decode_typed::<Quote>(value, "quote") {
                Ok(quote) => {
                    self.bars.push(&quote);
                    let count = quote.conflated.unwrap_or(1);
                    self.total = self.total.saturating_add(count);
                    self.quote = Some(Arc::new(quote));
                    self.status = StreamStatus::Current;
                    true
                }
                Err(cause) => {
                    self.bars.link_lost();
                    self.status = StreamStatus::Failed { cause };
                    true
                }
            },
        }
    }
}
