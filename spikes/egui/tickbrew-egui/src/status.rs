//! The visible state of the live feed, in this app's own types. The adapter writes it from the worker thread; the UI
//! reads it every frame. Nothing here is retried or resent: a failure stays on screen until the user acts.

use std::sync::{Arc, Mutex};

/// A callback that wakes the UI thread (`egui::Context::request_repaint`).
pub type Repaint = Arc<dyn Fn() + Send + Sync>;

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum FeedState {
    /// No watch is open.
    #[default]
    Idle,
    Connecting,
    Live,
    /// The watch ended abnormally or could not open (4403, 4410, 1013, a refusal, a lost connection). The text is
    /// shown as is.
    Failed(String),
    /// The server closed the watch normally.
    Closed,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct FeedStatus {
    pub state: FeedState,
    /// Quotes pushed to the chart.
    pub quotes: u64,
    /// Quotes dropped because the bid, the ask or the time was not readable.
    pub dropped: u64,
}

/// Shared, cheap to clone.
#[derive(Clone, Default)]
pub struct StatusBoard(Arc<Mutex<FeedStatus>>);

impl StatusBoard {
    pub fn snapshot(&self) -> FeedStatus {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub(crate) fn update(&self, change: impl FnOnce(&mut FeedStatus)) {
        change(&mut self.0.lock().unwrap_or_else(|e| e.into_inner()));
    }

    /// A new subscription starts its counters over.
    pub(crate) fn reset(&self, state: FeedState) {
        self.update(|s| {
            *s = FeedStatus {
                state,
                ..FeedStatus::default()
            }
        });
    }
}

/// How one part of an account (its record, instruments, balance, orders or positions) stands. A failed part stays
/// failed until the user connects the account again; nothing is retried.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum PartState {
    #[default]
    Idle,
    Loading,
    /// Read once; this part has no watch (the account record, the instruments) or its watch is not open yet.
    Ready,
    /// Read, and its watch is open.
    Live,
    /// The server closed the watch normally.
    Closed,
    Failed(String),
}

/// How a row is flagged in the panel.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Mark {
    #[default]
    Plain,
    /// A command is in flight (`forwarded`, `received`, `pending_*`): the state shown is not settled.
    Pending,
    /// The outcome cannot be established (`unknown`, or a state this client does not know).
    Unknown,
}

/// One order as the panel shows it. Every number is the Gateway's decimal string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderRow {
    pub id: String,
    pub symbol: String,
    pub side: String,
    pub kind: String,
    pub quantity: String,
    pub price: Option<String>,
    pub trigger_price: Option<String>,
    /// The TickBrew state, verbatim.
    pub state: String,
    pub mark: Mark,
    /// What the panel prints for the state: the state itself, or why it is pending or unknown.
    pub label: String,
    /// `true` when the order is drawn as a working line on its instrument's chart.
    pub on_chart: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PositionRow {
    pub id: String,
    pub ts_opened: u64,
    pub symbol: String,
    /// `open`, `closed` or `unknown`, verbatim.
    pub state: String,
    pub mark: Mark,
    pub side: String,
    pub quantity: String,
    pub avg_px_open: String,
    pub realized_pnl: String,
    pub currency: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AccountParts {
    pub account: PartState,
    pub instruments: PartState,
    pub balance: PartState,
    pub orders: PartState,
    pub positions: PartState,
}

/// What the account panel and the chart lines read; written by the worker.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AccountState {
    pub path: String,
    pub owner: Option<String>,
    pub oms: Option<String>,
    pub currency: Option<String>,
    /// `(amount, currency)`; `None` until the engine reported a balance.
    pub balance: Option<(String, String)>,
    pub orders: Vec<OrderRow>,
    pub positions: Vec<PositionRow>,
    /// Instrument symbol to its tick size, as decimal strings.
    pub tick_sizes: std::collections::BTreeMap<String, String>,
    pub parts: AccountParts,
}

/// Shared, cheap to clone.
#[derive(Clone, Default)]
pub struct AccountBoard(Arc<Mutex<AccountState>>);

impl AccountBoard {
    pub fn snapshot(&self) -> AccountState {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub(crate) fn update(&self, change: impl FnOnce(&mut AccountState)) {
        change(&mut self.0.lock().unwrap_or_else(|e| e.into_inner()));
    }

    /// A new connection starts from nothing.
    pub(crate) fn reset(&self, path: &str) {
        self.update(|s| {
            *s = AccountState {
                path: path.to_owned(),
                parts: AccountParts {
                    account: PartState::Loading,
                    instruments: PartState::Loading,
                    balance: PartState::Loading,
                    orders: PartState::Loading,
                    positions: PartState::Loading,
                },
                ..AccountState::default()
            }
        });
    }
}
