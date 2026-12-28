//! Pure display, filtering, ordering, decimal arithmetic, and feed-selection rules (no egui painting).

use std::{
    borrow::Cow,
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use jiff::{Timestamp, civil::Date, tz::TimeZone};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tickbrew_client_core::{
    AccountLink, AccountView, Bar, EngineState, EngineStatus, EngineView, LinkGroup, ListView,
    QuoteView, StreamStatus, Workspace, WorkspaceOp,
    types::{ExternalOrder, InstrumentEntry, Order, OrderCustody, OrderOutcome, Position},
};

use crate::{state::AccountOption, theme::LinkGroupColor};

pub const WATCHLIST_DEFAULT_LIMIT: usize = 20;
pub const SYMBOL_SEARCH_LIMIT: usize = 50;
pub const QUOTE_FLASH_DURATION_SECS: f64 = 0.45;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PriceDirection {
    Up,
    Down,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PnlSign {
    Positive,
    Negative,
    Zero,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BannerTone {
    Quiet,
    Warning,
    Error,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamBanner {
    pub text: Cow<'static, str>,
    pub tooltip: String,
    pub tone: BannerTone,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BadgeTone {
    Quiet,
    Warning,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountLinkBadge {
    pub text: String,
    pub tooltip: String,
    pub tone: BadgeTone,
    pub accessible_name: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SideTone {
    Up,
    Down,
    Warning,
    Neutral,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TagTone {
    Accent,
    Warning,
    Neutral,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TagChip {
    pub label: String,
    pub tone: TagTone,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchlistRow {
    pub symbol_key: String,
    pub instrument_path: String,
    pub symbol: String,
    pub bid: String,
    pub ask: String,
    pub spread: String,
    pub is_bound: bool,
    pub is_stale: bool,
    pub status_note: Option<StreamBanner>,
    pub accessible_name: String,
}

#[derive(Debug, Clone, Default)]
pub struct InstrumentIndex {
    pub by_key: BTreeMap<String, Arc<InstrumentEntry>>,
    pub default_keys: Vec<String>,
}

impl InstrumentIndex {
    pub fn build(account_instruments: &[Arc<InstrumentEntry>]) -> Self {
        let mut by_key = BTreeMap::new();
        let mut default_keys =
            Vec::with_capacity(account_instruments.len().min(WATCHLIST_DEFAULT_LIMIT));
        for (idx, entry) in account_instruments.iter().enumerate() {
            let key = kind_symbol_of_instrument(&entry.path)
                .map(str::to_owned)
                .unwrap_or_else(|| instrument_key(&entry.kind, &entry.symbol));
            if idx < WATCHLIST_DEFAULT_LIMIT {
                default_keys.push(key.clone());
            }
            by_key.insert(key, Arc::clone(entry));
        }
        Self {
            by_key,
            default_keys,
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ViewBuildCounts {
    pub positions: u64,
    pub orders: u64,
    pub instruments: u64,
    pub search: u64,
}

struct PositionsCache {
    items: Arc<Vec<Arc<Position>>>,
    include_closed: bool,
    tz: TimeZone,
    today: Date,
    rows: Vec<PositionRow>,
}

struct OrdersCache {
    orders: Arc<Vec<Arc<Order>>>,
    external_orders: Arc<Vec<Arc<ExternalOrder>>>,
    filter: OrderFilter,
    tz: TimeZone,
    today: Date,
    rows: Vec<OrderRow>,
}

struct InstrumentsCache {
    items: Arc<Vec<Arc<InstrumentEntry>>>,
    index: InstrumentIndex,
}

struct SearchCache {
    items: Arc<Vec<Arc<InstrumentEntry>>>,
    query: String,
    limit: usize,
    hits: Vec<Arc<InstrumentEntry>>,
}

/// Per-frame memoization for derived view rows, instrument lookup maps, and symbol search results.
#[derive(Default)]
pub struct ViewCache {
    positions: Option<PositionsCache>,
    orders: Option<OrdersCache>,
    instruments: Option<InstrumentsCache>,
    search: Option<SearchCache>,
    counts: ViewBuildCounts,
}

impl ViewCache {
    pub fn counts(&self) -> ViewBuildCounts {
        self.counts
    }

    pub fn position_rows(
        &mut self,
        items: &Arc<Vec<Arc<Position>>>,
        include_closed: bool,
        tz: &TimeZone,
        today: Date,
    ) -> &[PositionRow] {
        let hit = self.positions.as_ref().is_some_and(|c| {
            Arc::ptr_eq(&c.items, items)
                && c.include_closed == include_closed
                && c.today == today
                && c.tz == *tz
        });
        if !hit {
            let rows = build_position_rows(items, include_closed, tz, today);
            self.positions = Some(PositionsCache {
                items: Arc::clone(items),
                include_closed,
                tz: tz.clone(),
                today,
                rows,
            });
            self.counts.positions += 1;
        }
        &self.positions.as_ref().expect("populated").rows
    }

    pub fn order_rows(
        &mut self,
        orders: &Arc<Vec<Arc<Order>>>,
        external_orders: &Arc<Vec<Arc<ExternalOrder>>>,
        filter: OrderFilter,
        tz: &TimeZone,
        today: Date,
    ) -> &[OrderRow] {
        let hit = self.orders.as_ref().is_some_and(|c| {
            Arc::ptr_eq(&c.orders, orders)
                && Arc::ptr_eq(&c.external_orders, external_orders)
                && c.filter == filter
                && c.today == today
                && c.tz == *tz
        });
        if !hit {
            let rows = build_order_rows(orders, external_orders, filter, tz, today);
            self.orders = Some(OrdersCache {
                orders: Arc::clone(orders),
                external_orders: Arc::clone(external_orders),
                filter,
                tz: tz.clone(),
                today,
                rows,
            });
            self.counts.orders += 1;
        }
        &self.orders.as_ref().expect("populated").rows
    }

    pub fn instrument_index(&mut self, items: &Arc<Vec<Arc<InstrumentEntry>>>) -> &InstrumentIndex {
        let hit = self
            .instruments
            .as_ref()
            .is_some_and(|c| Arc::ptr_eq(&c.items, items));
        if !hit {
            let index = InstrumentIndex::build(items);
            self.instruments = Some(InstrumentsCache {
                items: Arc::clone(items),
                index,
            });
            self.counts.instruments += 1;
        }
        &self.instruments.as_ref().expect("populated").index
    }

    pub fn search_hits(
        &mut self,
        items: &Arc<Vec<Arc<InstrumentEntry>>>,
        query: &str,
        limit: usize,
    ) -> &[Arc<InstrumentEntry>] {
        let hit = self
            .search
            .as_ref()
            .is_some_and(|c| Arc::ptr_eq(&c.items, items) && c.query == query && c.limit == limit);
        if !hit {
            let hits = search_instruments(items, query, limit)
                .into_iter()
                .cloned()
                .collect();
            self.search = Some(SearchCache {
                items: Arc::clone(items),
                query: query.to_owned(),
                limit,
                hits,
            });
            self.counts.search += 1;
        }
        &self.search.as_ref().expect("populated").hits
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PositionRow {
    pub key: (String, u64),
    pub symbol: String,
    pub side_label: String,
    pub side_tone: SideTone,
    pub quantity: String,
    pub avg_entry: String,
    pub unrealized_pnl: String,
    pub unrealized_sign: Option<PnlSign>,
    pub realized_pnl: String,
    pub realized_sign: Option<PnlSign>,
    pub owner_tag: Option<TagChip>,
    pub kind_tags: Vec<TagChip>,
    pub opened_at: String,
    pub tooltip: Option<String>,
    pub accessible_name: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OrderFilter {
    #[default]
    Working,
    All,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderStateTone {
    Up,
    Down,
    Warning,
    Neutral,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderRow {
    pub id: String,
    pub ts_ns: u64,
    pub time: String,
    pub symbol: String,
    pub side_label: String,
    pub side_tone: SideTone,
    pub order_type: String,
    pub quantity: String,
    pub filled: String,
    pub price: String,
    pub trigger: String,
    pub state: String,
    pub state_tone: OrderStateTone,
    pub tags: Vec<TagChip>,
    pub tooltip: Option<String>,
    pub accessible_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountSummary {
    pub name: String,
    pub broker: String,
    pub environment: String,
    pub currency: String,
    pub balance: String,
    pub link_state: String,
    pub link_state_tone: BadgeTone,
    pub link_connection: String,
    pub link_connection_tone: SideTone,
    pub open_positions: String,
    pub working_orders: String,
    pub banner: Option<StreamBanner>,
    pub is_loading: bool,
}

#[derive(Debug, Clone)]
struct QuoteFlashEntry {
    last_bid: String,
    last_ask: String,
    bid_flash: Option<(PriceDirection, f64)>,
    ask_flash: Option<(PriceDirection, f64)>,
}

#[derive(Debug, Default, Clone)]
pub struct QuoteFlashState {
    entries: BTreeMap<String, QuoteFlashEntry>,
}

impl QuoteFlashState {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn clear(&mut self) {
        self.entries.clear();
    }

    /// Compares this frame's quotes against previous bid/ask values and returns `true` while any
    /// flash animation is still active.
    pub fn update(&mut self, quotes: &BTreeMap<String, QuoteView>, now_secs: f64) -> bool {
        self.entries.retain(|path, _| quotes.contains_key(path));

        for (path, view) in quotes {
            let Some(quote) = &view.quote else {
                continue;
            };
            match self.entries.get_mut(path) {
                Some(entry) => {
                    if let Some(dir) = compare_decimal_price(&entry.last_bid, &quote.bid) {
                        entry.bid_flash = Some((dir, now_secs));
                    }
                    if let Some(dir) = compare_decimal_price(&entry.last_ask, &quote.ask) {
                        entry.ask_flash = Some((dir, now_secs));
                    }
                    entry.last_bid.clone_from(&quote.bid);
                    entry.last_ask.clone_from(&quote.ask);
                }
                None => {
                    self.entries.insert(
                        path.clone(),
                        QuoteFlashEntry {
                            last_bid: quote.bid.clone(),
                            last_ask: quote.ask.clone(),
                            bid_flash: None,
                            ask_flash: None,
                        },
                    );
                }
            }
        }

        self.entries.values().any(|entry| {
            flash_intensity(entry.bid_flash, now_secs).is_some()
                || flash_intensity(entry.ask_flash, now_secs).is_some()
        })
    }

    pub fn bid_flash(&self, path: &str, now_secs: f64) -> Option<(PriceDirection, f32)> {
        let entry = self.entries.get(path)?;
        flash_intensity(entry.bid_flash, now_secs)
    }

    pub fn ask_flash(&self, path: &str, now_secs: f64) -> Option<(PriceDirection, f32)> {
        let entry = self.entries.get(path)?;
        flash_intensity(entry.ask_flash, now_secs)
    }
}

fn flash_intensity(
    flash: Option<(PriceDirection, f64)>,
    now_secs: f64,
) -> Option<(PriceDirection, f32)> {
    let (dir, started_at) = flash?;
    let elapsed = now_secs - started_at;
    if !(0.0..QUOTE_FLASH_DURATION_SECS).contains(&elapsed) {
        return None;
    }
    let intensity = (1.0 - elapsed / QUOTE_FLASH_DURATION_SECS) as f32;
    Some((dir, intensity.clamp(0.0, 1.0)))
}

/// Extracts `adapter:/<adapter>/<broker>/<environment>/<account>` from a canonical instrument path.
pub fn account_of_instrument(instrument_path: &str) -> Option<&str> {
    let (acc, rest) = instrument_path.split_once("/instruments/")?;
    if acc.starts_with("adapter:/") && !rest.is_empty() {
        Some(acc)
    } else {
        None
    }
}

/// Extracts `<kind>/<encoded_symbol>` from a canonical instrument path.
pub fn kind_symbol_of_instrument(instrument_path: &str) -> Option<&str> {
    let (_, rest) = instrument_path.split_once("/instruments/")?;
    let (kind, sym) = rest.split_once('/')?;
    if !kind.is_empty() && !sym.is_empty() && !sym.contains('/') {
        Some(rest)
    } else {
        None
    }
}

/// Percent-encodes one RFC 3986 path segment (unreserved characters stay unchanged).
pub fn encode_segment(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for b in segment.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Percent-decodes one segment for display; falls back to the input on invalid escapes or UTF-8.
pub fn decode_segment(segment: &str) -> String {
    let bytes = segment.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && let Some(hex) = bytes.get(i + 1..i + 3)
            && hex.iter().all(u8::is_ascii_hexdigit)
            && let Ok(hex_str) = std::str::from_utf8(hex)
            && let Ok(byte) = u8::from_str_radix(hex_str, 16)
        {
            out.push(byte);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| segment.to_owned())
}

/// Builds the watchlist symbol key `<kind>/<percent_encoded_symbol>`.
pub fn instrument_key(kind: &str, symbol: &str) -> String {
    format!("{}/{}", encode_segment(kind), encode_segment(symbol))
}

/// Builds `adapter:/.../instruments/<kind>/<encoded_symbol>` from account + relative key.
pub fn canonical_instrument_path(account: &str, kind_symbol: &str) -> String {
    format!(
        "{}/instruments/{}",
        account.trim_end_matches('/'),
        kind_symbol.trim_start_matches('/')
    )
}

/// Extracts `(broker, environment, account)` decoded from `adapter:/<adapter>/<broker>/<env>/<account>`.
pub fn account_parts_from_path(
    account_path: &str,
) -> (Option<String>, Option<String>, Option<String>) {
    let Some(rest) = account_path.strip_prefix("adapter:/") else {
        return (None, None, None);
    };
    let parts: Vec<&str> = rest.split('/').collect();
    if parts.len() < 4 {
        return (None, None, None);
    }
    (
        Some(decode_segment(parts[1])),
        Some(decode_segment(parts[2])),
        Some(decode_segment(parts[3])),
    )
}

/// Contract § Selected account: takes the account of the workspace's link groups' bindings,
/// else the first account the user can read.
pub fn initial_selected_account(
    workspace: &Workspace,
    accounts: &[AccountOption],
) -> Option<String> {
    let readable: BTreeSet<&str> = accounts.iter().map(|a| a.path.as_str()).collect();
    for group in &workspace.layout.link_groups {
        if let Some(binding) = workspace.live.bindings.get(&group.id)
            && let Some(acc) = account_of_instrument(binding)
            && readable.contains(acc)
        {
            return Some(acc.to_owned());
        }
    }
    for binding in workspace.live.bindings.values() {
        if let Some(acc) = account_of_instrument(binding)
            && readable.contains(acc)
        {
            return Some(acc.to_owned());
        }
    }
    accounts.first().map(|a| a.path.clone())
}

/// Returns true for module kinds that can follow a link group's instrument.
pub fn can_follow_link_group(kind: &str) -> bool {
    matches!(kind, "chart" | "watchlist")
}

/// Returns the first unused link group id in order `A..=Z`, then `A1..=Z1`, `A2..=Z2`, ...
pub fn next_link_group_id(existing: &[LinkGroup]) -> String {
    let used: BTreeSet<&str> = existing.iter().map(|g| g.id.as_str()).collect();
    for c in b'A'..=b'Z' {
        let candidate = (c as char).to_string();
        if !used.contains(candidate.as_str()) {
            return candidate;
        }
    }
    for suffix in 1u64.. {
        for c in b'A'..=b'Z' {
            let candidate = format!("{}{suffix}", c as char);
            if !used.contains(candidate.as_str()) {
                return candidate;
            }
        }
    }
    unreachable!()
}

/// Returns the first color token from `palette` not currently used by any link group in `existing`
/// (case-insensitive hex match), wrapping around deterministically once all palette colors are used.
pub fn next_link_group_color<'a>(
    existing: &[LinkGroup],
    palette: &'a [LinkGroupColor],
) -> &'a LinkGroupColor {
    assert!(
        !palette.is_empty(),
        "link group color palette must not be empty"
    );
    if let Some(unused) = palette.iter().find(|token| {
        !existing
            .iter()
            .any(|g| g.color.trim().eq_ignore_ascii_case(token.hex))
    }) {
        return unused;
    }
    &palette[existing.len() % palette.len()]
}

/// Captures each bound link group's `<kind>/<encoded_symbol>` before switching accounts.
pub fn extract_group_symbol_targets(workspace: &Workspace) -> BTreeMap<String, String> {
    let mut targets = BTreeMap::new();
    for (group_id, instrument) in &workspace.live.bindings {
        if let Some(kind_sym) = kind_symbol_of_instrument(instrument) {
            targets.insert(group_id.clone(), kind_sym.to_owned());
        }
    }
    targets
}

/// Captures each bound unlinked view's `<kind>/<encoded_symbol>` before switching accounts.
pub fn extract_view_symbol_targets(workspace: &Workspace) -> BTreeMap<String, String> {
    let mut targets = BTreeMap::new();
    for view in &workspace.layout.views {
        if view.link_group.is_some() {
            continue;
        }
        if let Some(instrument) = workspace
            .live
            .views
            .get(&view.id)
            .and_then(|live| live.instrument.as_deref())
            && let Some(kind_sym) = kind_symbol_of_instrument(instrument)
        {
            targets.insert(view.id.clone(), kind_sym.to_owned());
        }
    }
    targets
}

/// Immediately unbinds any link group or unlinked view currently bound to an account other than
/// `selected_account` so no stale-account quote feed survives an account switch.
pub fn unbind_other_account_ops(workspace: &Workspace, selected_account: &str) -> Vec<WorkspaceOp> {
    let mut ops = Vec::new();
    for (group_id, instrument) in &workspace.live.bindings {
        if account_of_instrument(instrument) != Some(selected_account) {
            ops.push(WorkspaceOp::Bind {
                group: Some(group_id.clone()),
                view: None,
                instrument: None,
            });
        }
    }
    for (view_id, live) in &workspace.live.views {
        if let Some(instrument) = &live.instrument
            && account_of_instrument(instrument) != Some(selected_account)
            && workspace
                .layout
                .views
                .iter()
                .any(|v| v.id == *view_id && v.link_group.is_none())
        {
            ops.push(WorkspaceOp::Bind {
                group: None,
                view: Some(view_id.clone()),
                instrument: None,
            });
        }
    }
    ops
}

/// Contract § Selected account: binds each link group to the same `<kind>/<symbol>` on
/// `target_account`, or to nothing when `target_account` does not have it.
pub fn rebind_ops_for_account(
    workspace: &Workspace,
    group_targets: &BTreeMap<String, String>,
    target_account: &str,
    target_instruments: &[Arc<InstrumentEntry>],
) -> Vec<WorkspaceOp> {
    let by_key: BTreeMap<String, &str> = target_instruments
        .iter()
        .map(|entry| {
            let key = kind_symbol_of_instrument(&entry.path)
                .map(str::to_owned)
                .unwrap_or_else(|| instrument_key(&entry.kind, &entry.symbol));
            (key, entry.path.as_str())
        })
        .collect();

    let mut ops = Vec::new();
    for group in &workspace.layout.link_groups {
        let Some(target_key) = group_targets.get(&group.id) else {
            continue;
        };
        let desired = by_key.get(target_key).map(|p| (*p).to_owned());
        let current = workspace.live.bindings.get(&group.id);
        let desired_for_account =
            desired.filter(|p| account_of_instrument(p) == Some(target_account));
        if current != desired_for_account.as_ref() {
            ops.push(WorkspaceOp::Bind {
                group: Some(group.id.clone()),
                view: None,
                instrument: desired_for_account,
            });
        }
    }
    ops
}

/// Binds each unlinked view in `view_targets` to the same `<kind>/<symbol>` on `target_account`,
/// or unbinds it when `target_account` does not have that instrument.
pub fn rebind_view_ops_for_account(
    workspace: &Workspace,
    view_targets: &BTreeMap<String, String>,
    target_account: &str,
    target_instruments: &[Arc<InstrumentEntry>],
) -> Vec<WorkspaceOp> {
    let by_key: BTreeMap<String, &str> = target_instruments
        .iter()
        .map(|entry| {
            let key = kind_symbol_of_instrument(&entry.path)
                .map(str::to_owned)
                .unwrap_or_else(|| instrument_key(&entry.kind, &entry.symbol));
            (key, entry.path.as_str())
        })
        .collect();

    let mut ops = Vec::new();
    for view in &workspace.layout.views {
        if view.link_group.is_some() {
            continue;
        }
        let Some(target_key) = view_targets.get(&view.id) else {
            continue;
        };
        let desired = by_key.get(target_key).map(|p| (*p).to_owned());
        let current = workspace
            .live
            .views
            .get(&view.id)
            .and_then(|live| live.instrument.as_ref());
        let desired_for_account =
            desired.filter(|p| account_of_instrument(p) == Some(target_account));
        if current != desired_for_account.as_ref() {
            ops.push(WorkspaceOp::Bind {
                group: None,
                view: Some(view.id.clone()),
                instrument: desired_for_account,
            });
        }
    }
    ops
}

/// Exact set of canonical instrument paths that need a live `QuoteFeed` for `selected_account`.
pub fn required_quote_instruments(
    workspace: &Workspace,
    selected_account: Option<&str>,
    account_instruments: &[Arc<InstrumentEntry>],
) -> BTreeSet<String> {
    let Some(account) = selected_account else {
        return BTreeSet::new();
    };
    let mut needed = BTreeSet::new();

    for binding in workspace.live.bindings.values() {
        if account_of_instrument(binding) == Some(account) {
            needed.insert(binding.clone());
        }
    }
    for (view_id, live) in &workspace.live.views {
        if let Some(binding) = &live.instrument
            && account_of_instrument(binding) == Some(account)
            && workspace
                .layout
                .views
                .iter()
                .any(|v| v.id == *view_id && v.link_group.is_none())
        {
            needed.insert(binding.clone());
        }
    }
    for view in &workspace.layout.views {
        if view.kind != "watchlist" {
            continue;
        }
        match parse_watchlist_symbols(view.settings.as_ref()) {
            Some(keys) => {
                for key in keys {
                    if !key.is_empty() {
                        needed.insert(canonical_instrument_path(account, &key));
                    }
                }
            }
            None => {
                for entry in account_instruments.iter().take(WATCHLIST_DEFAULT_LIMIT) {
                    if account_of_instrument(&entry.path) == Some(account) {
                        needed.insert(entry.path.clone());
                    } else if let Some(key) = kind_symbol_of_instrument(&entry.path) {
                        needed.insert(canonical_instrument_path(account, key));
                    }
                }
            }
        }
    }
    needed
}

/// Exact decimal subtraction `ask - bid` from decimal strings, never converting through `f64`.
pub fn decimal_spread(bid: &str, ask: &str) -> Option<String> {
    let bid_dec = Decimal::from_str_exact(bid.trim()).ok()?;
    let ask_dec = Decimal::from_str_exact(ask.trim()).ok()?;
    let scale = bid_dec.scale().max(ask_dec.scale());
    let mut diff = ask_dec - bid_dec;
    if diff.scale() < scale {
        diff.rescale(scale);
    }
    Some(diff.to_string())
}

/// Compares two decimal price strings without `f64`.
pub fn compare_decimal_price(prev: &str, next: &str) -> Option<PriceDirection> {
    let prev_dec = Decimal::from_str_exact(prev.trim()).ok()?;
    let next_dec = Decimal::from_str_exact(next.trim()).ok()?;
    match next_dec.cmp(&prev_dec) {
        Ordering::Greater => Some(PriceDirection::Up),
        Ordering::Less => Some(PriceDirection::Down),
        Ordering::Equal => None,
    }
}

/// Exact sign of a decimal PnL string without `f64`.
pub fn pnl_sign(value: &str) -> Option<PnlSign> {
    let dec = Decimal::from_str_exact(value.trim()).ok()?;
    Some(match dec.cmp(&Decimal::ZERO) {
        Ordering::Greater => PnlSign::Positive,
        Ordering::Less => PnlSign::Negative,
        Ordering::Equal => PnlSign::Zero,
    })
}

/// Case-insensitive search over an account's instruments (symbol and description, prefix matches
/// first, capped at `limit`).
pub fn search_instruments<'a>(
    instruments: &'a [Arc<InstrumentEntry>],
    query: &str,
    limit: usize,
) -> Vec<&'a Arc<InstrumentEntry>> {
    if limit == 0 {
        return Vec::new();
    }
    let q = query.trim().to_ascii_lowercase();
    if q.is_empty() {
        return instruments.iter().take(limit).collect();
    }

    let mut ranked: Vec<(u8, String, &'a Arc<InstrumentEntry>)> = Vec::new();
    for entry in instruments {
        let sym_lower = entry.symbol.to_ascii_lowercase();
        let desc_lower = entry
            .description
            .as_deref()
            .map(str::to_ascii_lowercase)
            .unwrap_or_default();

        let tier = if sym_lower == q {
            Some(0)
        } else if sym_lower.starts_with(&q) {
            Some(1)
        } else if !desc_lower.is_empty() && desc_lower.starts_with(&q) {
            Some(2)
        } else if sym_lower.contains(&q) {
            Some(3)
        } else if !desc_lower.is_empty() && desc_lower.contains(&q) {
            Some(4)
        } else {
            None
        };

        if let Some(t) = tier {
            ranked.push((t, sym_lower, entry));
        }
    }

    ranked.sort_by(|a, b| {
        a.0.cmp(&b.0)
            .then_with(|| a.1.cmp(&b.1))
            .then_with(|| a.2.kind.cmp(&b.2.kind))
            .then_with(|| a.2.path.cmp(&b.2.path))
    });

    ranked
        .into_iter()
        .take(limit)
        .map(|(_, _, entry)| entry)
        .collect()
}

/// Reads `settings.symbols` as `Some(vec)` when present, or `None` when absent.
pub fn parse_watchlist_symbols(settings: Option<&Value>) -> Option<Vec<String>> {
    let arr = settings?.get("symbols")?.as_array()?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        if let Some(s) = item.as_str() {
            out.push(s.to_owned());
        }
    }
    Some(out)
}

fn default_watchlist_keys(account_instruments: &[Arc<InstrumentEntry>]) -> Vec<String> {
    account_instruments
        .iter()
        .take(WATCHLIST_DEFAULT_LIMIT)
        .map(|entry| {
            kind_symbol_of_instrument(&entry.path)
                .map(str::to_owned)
                .unwrap_or_else(|| instrument_key(&entry.kind, &entry.symbol))
        })
        .collect()
}

fn update_watchlist_symbols(current_settings: Option<&Value>, symbols: Vec<String>) -> Value {
    let mut obj = current_settings
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    obj.insert("symbols".to_owned(), json!(symbols));
    Value::Object(obj)
}

pub fn watchlist_add_symbol_settings(
    current_settings: Option<&Value>,
    account_instruments: &[Arc<InstrumentEntry>],
    new_key: &str,
) -> Value {
    let mut symbols = parse_watchlist_symbols(current_settings)
        .unwrap_or_else(|| default_watchlist_keys(account_instruments));
    if !symbols.iter().any(|s| s == new_key) {
        symbols.push(new_key.to_owned());
    }
    update_watchlist_symbols(current_settings, symbols)
}

pub fn watchlist_remove_symbol_settings(
    current_settings: Option<&Value>,
    account_instruments: &[Arc<InstrumentEntry>],
    remove_key: &str,
) -> Value {
    let mut symbols = parse_watchlist_symbols(current_settings)
        .unwrap_or_else(|| default_watchlist_keys(account_instruments));
    symbols.retain(|s| s != remove_key);
    update_watchlist_symbols(current_settings, symbols)
}

pub fn build_watchlist_rows(
    view_settings: Option<&Value>,
    bound_instrument: Option<&str>,
    selected_account: &str,
    account_instruments: &[Arc<InstrumentEntry>],
    quotes: &BTreeMap<String, QuoteView>,
) -> Vec<WatchlistRow> {
    let index = InstrumentIndex::build(account_instruments);
    build_watchlist_rows_indexed(
        view_settings,
        bound_instrument,
        selected_account,
        &index,
        false,
        false,
        quotes,
    )
}

pub fn build_watchlist_rows_indexed(
    view_settings: Option<&Value>,
    bound_instrument: Option<&str>,
    selected_account: &str,
    index: &InstrumentIndex,
    instruments_current: bool,
    engine_link_lost: bool,
    quotes: &BTreeMap<String, QuoteView>,
) -> Vec<WatchlistRow> {
    let keys = parse_watchlist_symbols(view_settings).unwrap_or_else(|| index.default_keys.clone());

    let mut rows = Vec::with_capacity(keys.len());
    for key in keys {
        let (instrument_path, symbol, in_account_list) = match index.by_key.get(&key) {
            Some(entry) => {
                let path = if account_of_instrument(&entry.path) == Some(selected_account) {
                    entry.path.clone()
                } else {
                    canonical_instrument_path(selected_account, &key)
                };
                (path, entry.symbol.clone(), true)
            }
            None => {
                let path = canonical_instrument_path(selected_account, &key);
                let sym = key
                    .split_once('/')
                    .map(|(_, s)| decode_segment(s))
                    .unwrap_or_else(|| decode_segment(&key));
                (path, sym, false)
            }
        };

        let quote_view = quotes.get(&instrument_path);
        let (bid, ask, spread) = match quote_view.and_then(|qv| qv.quote.as_ref()) {
            Some(q) => {
                let sp = decimal_spread(&q.bid, &q.ask).unwrap_or_else(|| "—".to_owned());
                (q.bid.clone(), q.ask.clone(), sp)
            }
            None => ("—".to_owned(), "—".to_owned(), "—".to_owned()),
        };

        let status_note = match quote_view.map(|qv| &qv.status) {
            Some(
                status @ (StreamStatus::NotAvailable { .. }
                | StreamStatus::Removed
                | StreamStatus::Forbidden
                | StreamStatus::Failed { .. }),
            ) => stream_banner(status),
            None if instruments_current && !in_account_list => Some(StreamBanner {
                text: Cow::Borrowed("Not available"),
                tooltip: "Instrument is not available on this account".to_owned(),
                tone: BannerTone::Warning,
            }),
            _ => None,
        };

        let is_bound = bound_instrument == Some(instrument_path.as_str());
        let is_stale = engine_link_lost
            || quote_view.is_some_and(|qv| qv.status.is_stale())
            || status_note.is_some();

        let mut accessible = format!("{symbol} bid {bid} ask {ask} spread {spread}");
        if is_bound {
            accessible.push_str(" bound");
        }
        if let Some(note) = &status_note {
            accessible.push(' ');
            accessible.push_str(&note.text);
        } else if is_stale {
            accessible.push_str(" stale");
        }

        rows.push(WatchlistRow {
            symbol_key: key,
            instrument_path,
            symbol,
            bid,
            ask,
            spread,
            is_bound,
            is_stale,
            status_note,
            accessible_name: accessible,
        });
    }
    rows
}

/// Formats integer nanoseconds in local time as `HH:MM:SS`, adding `YYYY-MM-DD ` when not today.
pub fn format_timestamp_ns(ts_ns: u64, tz: &TimeZone, today: Date) -> String {
    if ts_ns == 0 {
        return "—".to_owned();
    }
    let Ok(ts) = Timestamp::from_nanosecond(ts_ns as i128) else {
        return "—".to_owned();
    };
    let zoned = ts.to_zoned(tz.clone());
    let d = zoned.date();
    let t = zoned.time();
    if d == today {
        format!("{:02}:{:02}:{:02}", t.hour(), t.minute(), t.second())
    } else {
        format!(
            "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
            d.year(),
            d.month(),
            d.day(),
            t.hour(),
            t.minute(),
            t.second()
        )
    }
}

/// S6 stream status banner text and tooltip cause.
pub fn stream_banner(status: &StreamStatus) -> Option<StreamBanner> {
    match status {
        StreamStatus::Loading | StreamStatus::Current => None,
        StreamStatus::LinkLost { cause } => Some(StreamBanner {
            text: Cow::Borrowed("Link lost - last known data"),
            tooltip: cause.to_string(),
            tone: BannerTone::Warning,
        }),
        StreamStatus::NotAvailable { cause } => Some(StreamBanner {
            text: Cow::Borrowed("Not available"),
            tooltip: cause.to_string(),
            tone: BannerTone::Warning,
        }),
        StreamStatus::Forbidden => Some(StreamBanner {
            text: Cow::Borrowed("Access revoked"),
            tooltip: "Grant was revoked (4403)".to_owned(),
            tone: BannerTone::Error,
        }),
        StreamStatus::Removed => Some(StreamBanner {
            text: Cow::Borrowed("Not available"),
            tooltip: "Stream was removed (4404)".to_owned(),
            tone: BannerTone::Warning,
        }),
        StreamStatus::Failed { cause } => Some(StreamBanner {
            text: Cow::Borrowed("Cannot be read"),
            tooltip: cause.to_string(),
            tone: BannerTone::Error,
        }),
    }
}

/// True when the account's core streams are current (a balance the Gateway has not reported yet
/// does not block health).
pub fn is_account_view_healthy(view: &AccountView) -> bool {
    let balance_ok = view.balance.status.is_current()
        || (view.balance.value.is_none() && view.balance.status == StreamStatus::Loading);
    view.orders.status.is_current() && view.positions.status.is_current() && balance_ok
}

/// High-level UI notice derived from the session's `engine:/` watch.
/// `external`, `running` (without a scheduled restart), `404` ("not known"), and loading yield `None`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EngineNotice {
    Stopped {
        cause: Option<String>,
        can_start: bool,
    },
    Starting {
        cause: Option<String>,
        waiting_for_restart: bool,
    },
}

/// Derives the active engine notice from `engine:/` when the stream is `Current`.
/// `external` changes nothing; `404` / unavailable / loading yields `None`.
pub fn engine_notice(engine_view: Option<&EngineView>) -> Option<EngineNotice> {
    let eng = engine_view.and_then(EngineView::current)?;
    match &eng.state {
        EngineState::Stopped => Some(EngineNotice::Stopped {
            cause: eng.cause.clone(),
            can_start: eng.can_start,
        }),
        EngineState::Starting => Some(EngineNotice::Starting {
            cause: eng.cause.clone(),
            waiting_for_restart: eng.next_start_at.is_some(),
        }),
        EngineState::External => None,
        EngineState::Running | EngineState::Other(_) if eng.next_start_at.is_some() => {
            Some(EngineNotice::Starting {
                cause: eng.cause.clone(),
                waiting_for_restart: true,
            })
        }
        EngineState::Running | EngineState::Other(_) => None,
    }
}

/// Tooltip text for a `stopped` or `starting` engine, including the cause and (when stopped without
/// `can_start`) that an administrator can start it.
pub fn engine_status_tooltip(status: &EngineStatus) -> String {
    let cause = status
        .cause
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    match &status.state {
        EngineState::Stopped => {
            let base = cause.unwrap_or("The supervised engine is stopped.");
            if status.can_start {
                base.to_owned()
            } else {
                format!("{base}\nAn administrator can start the engine.")
            }
        }
        EngineState::Starting => cause.map(str::to_owned).unwrap_or_else(|| {
            if status.next_start_at.is_some() {
                "The supervised engine is waiting to start again.".to_owned()
            } else {
                "The supervised engine is starting.".to_owned()
            }
        }),
        _ if status.next_start_at.is_some() => cause
            .map(str::to_owned)
            .unwrap_or_else(|| "The supervised engine is waiting to start again.".to_owned()),
        other => cause
            .map(str::to_owned)
            .unwrap_or_else(|| format!("Engine state: {}", other.as_str())),
    }
}

fn engine_notice_tooltip(notice: &EngineNotice) -> String {
    match notice {
        EngineNotice::Stopped { cause, can_start } => {
            let base = cause
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("The supervised engine is stopped.");
            if *can_start {
                base.to_owned()
            } else {
                format!("{base}\nAn administrator can start the engine.")
            }
        }
        EngineNotice::Starting {
            cause,
            waiting_for_restart,
        } => cause
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| {
                if *waiting_for_restart {
                    "The supervised engine is waiting to start again.".to_owned()
                } else {
                    "The supervised engine is starting.".to_owned()
                }
            }),
    }
}

/// Module strip banner for `engine:/` when `stopped` or `starting`.
pub fn engine_banner(engine_view: Option<&EngineView>) -> Option<StreamBanner> {
    let notice = engine_notice(engine_view)?;
    let tooltip = engine_notice_tooltip(&notice);
    let text = match notice {
        EngineNotice::Stopped { .. } => Cow::Borrowed("Engine stopped - last known data"),
        EngineNotice::Starting { .. } => Cow::Borrowed("Engine starting - last known data"),
    };
    Some(StreamBanner {
        text,
        tooltip,
        tone: BannerTone::Warning,
    })
}

/// Formats the single-line notice for records removed by a simulated engine restart.
/// Uses exact singular/plural and omits zero counts. Returns `None` when both counts are zero.
pub fn engine_restart_loss_text(positions: usize, orders: usize) -> Option<String> {
    if positions == 0 && orders == 0 {
        return None;
    }
    let pos = match positions {
        0 => None,
        1 => Some("1 position".to_owned()),
        n => Some(format!("{n} positions")),
    };
    let ord = match orders {
        0 => None,
        1 => Some("1 order".to_owned()),
        n => Some(format!("{n} orders")),
    };
    let (subject, verb) = match (pos, ord) {
        (Some(p), Some(o)) => (format!("{p} and {o}"), "are"),
        (Some(p), None) => (p, if positions == 1 { "is" } else { "are" }),
        (None, Some(o)) => (o, if orders == 1 { "is" } else { "are" }),
        (None, None) => return None,
    };
    Some(format!(
        "The simulated engine restarted: {subject} {verb} gone"
    ))
}

/// True when `<account>/link` currently reports `unknown` — the Gateway is its only producer,
/// emitted when it loses the engine link.
pub fn is_engine_link_lost(view: &AccountView) -> bool {
    matches!(
        view.account_link(),
        AccountLink::Current(link) if link.state == "unknown"
    )
}

/// S6 account link strip for modules whose data depends on the venue/engine link.
/// `catching_up` (while connected) is quiet but visible; `unknown` (engine link lost),
/// `incomplete`, and `connected: false` carry a warning strip with the cause.
pub fn account_link_banner(view: &AccountView) -> Option<StreamBanner> {
    account_link_banner_with_engine(view, None)
}

/// S6 account link strip taking the session's `engine:/` status into account: while the engine is
/// `stopped` or `starting`, that message replaces "Engine link lost"; Gateway loss still goes first.
pub fn account_link_banner_with_engine(
    view: &AccountView,
    engine_view: Option<&EngineView>,
) -> Option<StreamBanner> {
    if matches!(
        view.account_link(),
        AccountLink::Stale { .. } | AccountLink::Unavailable(_)
    ) {
        return match view.account_link() {
            AccountLink::Stale { link, status } => {
                let mut banner = stream_banner(status)?;
                banner.tooltip = format!("{} (last known link: {})", banner.tooltip, link.state);
                Some(banner)
            }
            AccountLink::Unavailable(status) => stream_banner(status),
            _ => None,
        };
    }
    if let Some(banner) = engine_banner(engine_view) {
        return Some(banner);
    }
    match view.account_link() {
        AccountLink::NoneReported => None,
        AccountLink::Current(link) => match (link.state.as_str(), link.connected) {
            ("current", true) => None,
            ("unknown", _) => Some(StreamBanner {
                text: Cow::Borrowed("Engine link lost - last known data"),
                tooltip: "Gateway lost the engine link; showing last known data.".to_owned(),
                tone: BannerTone::Warning,
            }),
            ("catching_up", true) => Some(StreamBanner {
                text: Cow::Borrowed("Account link: catching up"),
                tooltip: "Venue link is catching up; some updates may be missing (connected)."
                    .to_owned(),
                tone: BannerTone::Quiet,
            }),
            ("catching_up", false) => Some(StreamBanner {
                text: Cow::Borrowed("Account link: catching up — disconnected"),
                tooltip: "Venue link is catching up; some updates may be missing (disconnected)."
                    .to_owned(),
                tone: BannerTone::Warning,
            }),
            ("incomplete", true) => Some(StreamBanner {
                text: Cow::Borrowed("Account link: incomplete — state differs from venue"),
                tooltip: "Venue link is incomplete; state differs from venue (connected)."
                    .to_owned(),
                tone: BannerTone::Warning,
            }),
            ("incomplete", false) => Some(StreamBanner {
                text: Cow::Borrowed("Account link: incomplete — disconnected"),
                tooltip: "Venue link is incomplete; state differs from venue (disconnected)."
                    .to_owned(),
                tone: BannerTone::Warning,
            }),
            ("current", false) => Some(StreamBanner {
                text: Cow::Borrowed("Account link: disconnected — venue connection is down"),
                tooltip: "Venue link state is current, but the connection is down.".to_owned(),
                tone: BannerTone::Warning,
            }),
            (other, true) => Some(StreamBanner {
                text: Cow::Owned(format!("Account link: {other}")),
                tooltip: format!("Venue link state: {other} (connected)."),
                tone: BannerTone::Warning,
            }),
            (other, false) => Some(StreamBanner {
                text: Cow::Owned(format!("Account link: {other} — disconnected")),
                tooltip: format!("Venue link state: {other} (disconnected)."),
                tone: BannerTone::Warning,
            }),
        },
        AccountLink::Stale { .. } | AccountLink::Unavailable(_) => None,
    }
}

fn status_severity(status: &StreamStatus) -> u8 {
    match status {
        StreamStatus::Loading | StreamStatus::Current => 0,
        StreamStatus::NotAvailable { .. } | StreamStatus::Removed => 1,
        StreamStatus::LinkLost { .. } => 2,
        StreamStatus::Failed { .. } => 3,
        StreamStatus::Forbidden => 4,
    }
}

/// Returns the highest-severity S6 banner across a group of streams.
pub fn worst_stream_banner<'a>(
    statuses: impl IntoIterator<Item = &'a StreamStatus>,
) -> Option<StreamBanner> {
    statuses
        .into_iter()
        .max_by_key(|s| status_severity(s))
        .and_then(stream_banner)
}

/// Link state badge shown beside the account selector.
/// Returns `None` for an account that reports no link and has a healthy Gateway connection.
pub fn account_link_badge(account_view: Option<&AccountView>) -> Option<AccountLinkBadge> {
    account_link_badge_with_engine(account_view, None)
}

/// Link state badge taking `engine:/` status into account: `stopped` / `starting` replaces
/// "Engine link lost"; Gateway loss still goes first.
pub fn account_link_badge_with_engine(
    account_view: Option<&AccountView>,
    engine_view: Option<&EngineView>,
) -> Option<AccountLinkBadge> {
    let view = account_view?;
    let engine = engine_notice(engine_view);
    match view.account_link() {
        AccountLink::NoneReported => {
            // If the Gateway itself is lost, Gateway loss goes first.
            if let Some(worst) = worst_stream_banner([
                &view.orders.status,
                &view.positions.status,
                &view.balance.status,
                &view.instruments.status,
            ]) {
                let text = if worst.text == "Link lost - last known data" {
                    "Gateway lost".to_owned()
                } else {
                    worst.text.into_owned()
                };
                return Some(AccountLinkBadge {
                    accessible_name: format!("Account link: {text}"),
                    text,
                    tooltip: worst.tooltip,
                    tone: BadgeTone::Warning,
                });
            }
            let notice = engine?;
            let text = match &notice {
                EngineNotice::Stopped { .. } => "Engine stopped".to_owned(),
                EngineNotice::Starting { .. } => "Engine starting".to_owned(),
            };
            Some(AccountLinkBadge {
                accessible_name: format!("Account link: {text}"),
                text,
                tooltip: engine_notice_tooltip(&notice),
                tone: BadgeTone::Warning,
            })
        }
        AccountLink::Current(link) => {
            if let Some(notice) = &engine {
                let text = match notice {
                    EngineNotice::Stopped { .. } => "Engine stopped".to_owned(),
                    EngineNotice::Starting { .. } => "Engine starting".to_owned(),
                };
                return Some(AccountLinkBadge {
                    accessible_name: format!("Account link: {text}"),
                    text,
                    tooltip: engine_notice_tooltip(notice),
                    tone: BadgeTone::Warning,
                });
            }
            let (text, tone, tooltip) = match (link.state.as_str(), link.connected) {
                ("current", true) => (
                    link.state.clone(),
                    BadgeTone::Quiet,
                    "Venue link is current and connected.".to_owned(),
                ),
                ("current", false) => (
                    link.state.clone(),
                    BadgeTone::Warning,
                    "Venue link state is current, but the connection is down.".to_owned(),
                ),
                ("catching_up", conn) => (
                    link.state.clone(),
                    BadgeTone::Warning,
                    format!(
                        "Venue link is catching up; some updates may be missing ({}).",
                        if conn { "connected" } else { "disconnected" }
                    ),
                ),
                ("incomplete", conn) => (
                    link.state.clone(),
                    BadgeTone::Warning,
                    format!(
                        "Venue link is incomplete; state differs from venue ({}).",
                        if conn { "connected" } else { "disconnected" }
                    ),
                ),
                ("unknown", _) => (
                    "Engine link lost".to_owned(),
                    BadgeTone::Warning,
                    "Gateway lost the engine link; showing last known data.".to_owned(),
                ),
                (other, conn) => (
                    link.state.clone(),
                    BadgeTone::Warning,
                    format!(
                        "Venue link state: {other} ({}).",
                        if conn { "connected" } else { "disconnected" }
                    ),
                ),
            };
            Some(AccountLinkBadge {
                accessible_name: format!("Account link: {text}"),
                text,
                tooltip,
                tone,
            })
        }
        AccountLink::Stale { link, status } => {
            let banner = stream_banner(status);
            let text = match status {
                StreamStatus::LinkLost { .. } => "Gateway lost".to_owned(),
                _ => banner
                    .as_ref()
                    .map(|b| b.text.to_string())
                    .unwrap_or_else(|| link.state.clone()),
            };
            let cause = banner
                .map(|b| b.tooltip)
                .unwrap_or_else(|| "Stream is no longer current".to_owned());
            let tooltip = format!("{cause} (last known link: {})", link.state);
            Some(AccountLinkBadge {
                accessible_name: format!("Account link: {text}"),
                text,
                tooltip,
                tone: BadgeTone::Warning,
            })
        }
        AccountLink::Unavailable(status) => {
            let banner = stream_banner(status)?;
            let text = match status {
                StreamStatus::LinkLost { .. } => "Gateway lost".to_owned(),
                _ => banner.text.into_owned(),
            };
            Some(AccountLinkBadge {
                accessible_name: format!("Account link: {text}"),
                text,
                tooltip: banner.tooltip,
                tone: BadgeTone::Warning,
            })
        }
    }
}

pub fn open_positions_count(positions: &[Arc<Position>]) -> usize {
    positions.iter().filter(|p| p.state != "closed").count()
}

fn position_owner_tag(pos: &Position) -> Option<TagChip> {
    if pos.is_virtual && !pos.owners.is_empty() {
        let mut has_external = false;
        let mut has_unknown = false;
        let mut other: Option<&str> = None;
        for owner in pos.owners.values() {
            match owner.as_str() {
                "tickbrew" | "" => {}
                "external" => has_external = true,
                "unknown" => has_unknown = true,
                o => other = Some(o),
            }
        }
        return match (has_external, has_unknown, other) {
            (true, true, _) => Some(TagChip {
                label: "External · Unknown".to_owned(),
                tone: TagTone::Warning,
            }),
            (false, true, _) => Some(TagChip {
                label: "Unknown".to_owned(),
                tone: TagTone::Warning,
            }),
            (true, false, _) => Some(TagChip {
                label: "External".to_owned(),
                tone: TagTone::Neutral,
            }),
            (false, false, Some(o)) => Some(TagChip {
                label: o.to_owned(),
                tone: TagTone::Neutral,
            }),
            (false, false, None) => None,
        };
    }

    match pos.owner.as_deref() {
        None | Some("") | Some("tickbrew") => None,
        Some("external") => Some(TagChip {
            label: "External".to_owned(),
            tone: TagTone::Neutral,
        }),
        Some("unknown") => Some(TagChip {
            label: "Unknown".to_owned(),
            tone: TagTone::Warning,
        }),
        Some(other) => Some(TagChip {
            label: other.to_owned(),
            tone: TagTone::Neutral,
        }),
    }
}

pub fn build_position_rows(
    positions: &[Arc<Position>],
    include_closed: bool,
    tz: &TimeZone,
    today: Date,
) -> Vec<PositionRow> {
    let mut filtered: Vec<&Arc<Position>> = positions
        .iter()
        .filter(|p| include_closed || p.state != "closed")
        .collect();

    // Open/mixed/unknown first (most recently opened on top), closed afterwards.
    filtered.sort_by(|a, b| {
        let a_closed = a.state == "closed";
        let b_closed = b.state == "closed";
        a_closed
            .cmp(&b_closed)
            .then_with(|| b.ts_opened.cmp(&a.ts_opened))
            .then_with(|| a.position_id.cmp(&b.position_id))
    });

    filtered
        .into_iter()
        .map(|p| {
            let mut kind_tags = Vec::new();
            if p.is_virtual {
                kind_tags.push(TagChip {
                    label: "Virtual".to_owned(),
                    tone: TagTone::Accent,
                });
            }
            if p.state == "mixed" {
                kind_tags.push(TagChip {
                    label: "Mixed".to_owned(),
                    tone: TagTone::Warning,
                });
            }
            if p.state == "unknown" || p.unknown {
                kind_tags.push(TagChip {
                    label: "Unknown".to_owned(),
                    tone: TagTone::Warning,
                });
            }
            if p.state == "closed" {
                kind_tags.push(TagChip {
                    label: "Closed".to_owned(),
                    tone: TagTone::Neutral,
                });
            }

            let (side_label, side_tone) = if p.state == "mixed" {
                ("Mixed".to_owned(), SideTone::Warning)
            } else {
                match p.side.to_ascii_lowercase().as_str() {
                    "long" | "buy" => ("Long".to_owned(), SideTone::Up),
                    "short" | "sell" => ("Short".to_owned(), SideTone::Down),
                    "" => ("—".to_owned(), SideTone::Neutral),
                    _ => (p.side.clone(), SideTone::Neutral),
                }
            };

            let quantity = if p.state == "mixed"
                && let Some(sides) = &p.sides
            {
                format!("L {} / S {}", sides.long.quantity, sides.short.quantity)
            } else if !p.quantity.is_empty() {
                p.quantity.clone()
            } else if let Some(sides) = &p.sides {
                format!("L {} / S {}", sides.long.quantity, sides.short.quantity)
            } else {
                "—".to_owned()
            };

            let avg_entry = p
                .avg_px_open
                .as_deref()
                .filter(|s| !s.is_empty())
                .unwrap_or("—")
                .to_owned();

            let (unrealized_pnl, unrealized_sign) =
                match p.unrealized_pnl.as_deref().filter(|s| !s.is_empty()) {
                    Some(v) => (v.to_owned(), pnl_sign(v)),
                    None => ("—".to_owned(), None),
                };

            let (realized_pnl, realized_sign) = if p.realized_pnl.is_empty() {
                ("—".to_owned(), None)
            } else {
                (p.realized_pnl.clone(), pnl_sign(&p.realized_pnl))
            };

            let owner_tag = position_owner_tag(p);
            let opened_at = format_timestamp_ns(p.ts_opened, tz, today);

            let mut tooltip_parts = Vec::new();
            if let Some(sides) = &p.sides {
                tooltip_parts.push(format!(
                    "Mixed virtual position: Long {} @ {}, Short {} @ {}",
                    sides.long.quantity,
                    sides.long.avg_px_open.as_deref().unwrap_or("—"),
                    sides.short.quantity,
                    sides.short.avg_px_open.as_deref().unwrap_or("—")
                ));
            }
            if p.state == "unknown" || p.unknown {
                tooltip_parts.push("Position state is unknown (engine link lost).".to_owned());
            }
            let tooltip = if tooltip_parts.is_empty() {
                None
            } else {
                Some(tooltip_parts.join("\n"))
            };

            let mut accessible = format!(
                "Position {} {} qty {} avg {} unrealized {} realized {} opened {}",
                p.symbol, side_label, quantity, avg_entry, unrealized_pnl, realized_pnl, opened_at
            );
            for tag in &kind_tags {
                accessible.push(' ');
                accessible.push_str(&tag.label);
            }
            if let Some(owner) = &owner_tag {
                accessible.push(' ');
                accessible.push_str(&owner.label);
            }

            PositionRow {
                key: (p.position_id.clone(), p.ts_opened),
                symbol: p.symbol.clone(),
                side_label,
                side_tone,
                quantity,
                avg_entry,
                unrealized_pnl,
                unrealized_sign,
                realized_pnl,
                realized_sign,
                owner_tag,
                kind_tags,
                opened_at,
                tooltip,
                accessible_name: accessible,
            }
        })
        .collect()
}

pub fn is_working_order_state(state: &str) -> bool {
    !matches!(
        state,
        "filled" | "canceled" | "expired" | "denied" | "rejected" | "refused" | "incomplete"
    )
}

pub fn working_orders_count(
    orders: &[Arc<Order>],
    external_orders: &[Arc<ExternalOrder>],
) -> usize {
    let tb = orders
        .iter()
        .filter(|o| is_working_order_state(&o.state))
        .count();
    let ext = external_orders
        .iter()
        .filter(|o| is_working_order_state(&o.state))
        .count();
    tb + ext
}

fn format_order_type(raw: &str) -> String {
    match raw {
        "market" => "Market".to_owned(),
        "limit" => "Limit".to_owned(),
        "stop" => "Stop".to_owned(),
        "stop_limit" => "Stop Limit".to_owned(),
        "" => "—".to_owned(),
        other => other.to_owned(),
    }
}

fn format_side(raw: Option<&str>) -> (String, SideTone) {
    match raw.map(str::to_ascii_lowercase).as_deref() {
        Some("buy" | "long") => ("Buy".to_owned(), SideTone::Up),
        Some("sell" | "short") => ("Sell".to_owned(), SideTone::Down),
        None | Some("") => ("—".to_owned(), SideTone::Neutral),
        Some(_) => (raw.unwrap_or("—").to_owned(), SideTone::Neutral),
    }
}

fn order_state_tone(state: &str) -> OrderStateTone {
    match state {
        "filled" => OrderStateTone::Up,
        "rejected" | "denied" | "refused" => OrderStateTone::Down,
        "unknown" | "incomplete" | "forwarded" | "received" | "pending_update"
        | "pending_cancel" => OrderStateTone::Warning,
        _ => OrderStateTone::Neutral,
    }
}

fn order_timestamp(order: &Order) -> u64 {
    order
        .history
        .iter()
        .rev()
        .find_map(|h| h.ts_event.or(h.ts_gateway))
        .or_else(|| order.fills.last().map(|f| f.ts_event))
        .or_else(|| {
            order
                .netting
                .as_ref()
                .and_then(|n| n.plan.as_ref())
                .map(|p| p.ts_event)
        })
        .unwrap_or(0)
}

fn order_tooltip(order: &Order) -> Option<String> {
    let mut parts = Vec::new();
    if matches!(
        order.state.as_str(),
        "rejected" | "denied" | "refused" | "incomplete"
    ) {
        if let Some(reason) = order.reason.as_deref().filter(|s| !s.is_empty()) {
            parts.push(reason.to_owned());
        } else if let Some(netting) = &order.netting {
            if let Some(stopped) = netting
                .plan
                .as_ref()
                .and_then(|p| p.stopped.as_deref())
                .filter(|s| !s.is_empty())
            {
                parts.push(stopped.to_owned());
            }
            for leg in &netting.legs {
                if let Some(reason) = leg.reason.as_deref().filter(|s| !s.is_empty()) {
                    parts.push(reason.to_owned());
                }
            }
        }
    }
    if order.state == "unknown" {
        if let Some(reason) = order
            .unknown_reason
            .as_deref()
            .or(order.reason.as_deref())
            .filter(|s| !s.is_empty())
        {
            parts.push(reason.to_owned());
        } else {
            parts.push("Outcome unknown; nothing was resent.".to_owned());
        }
    }
    for cmd in &order.commands {
        if matches!(cmd.state.as_str(), "rejected" | "refused" | "unknown")
            && let Some(reason) = cmd
                .unknown_reason
                .as_deref()
                .or(cmd.reason.as_deref())
                .filter(|s| !s.is_empty())
        {
            parts.push(format!("{} {}: {}", cmd.op, cmd.state, reason));
        }
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("\n"))
    }
}

pub fn build_order_rows(
    orders: &[Arc<Order>],
    external_orders: &[Arc<ExternalOrder>],
    filter: OrderFilter,
    tz: &TimeZone,
    today: Date,
) -> Vec<OrderRow> {
    let mut rows = Vec::new();

    for order in orders {
        if filter == OrderFilter::Working && !is_working_order_state(&order.state) {
            continue;
        }
        let ts_ns = order_timestamp(order);
        let time = format_timestamp_ns(ts_ns, tz, today);
        let (side_label, side_tone) = format_side(order.side.as_deref());
        let order_type = format_order_type(&order.order_type);
        let quantity = if order.quantity.is_empty() {
            "—".to_owned()
        } else {
            order.quantity.clone()
        };
        let filled = order
            .filled_quantity
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or("0")
            .to_owned();
        let price = order
            .price
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or("—")
            .to_owned();
        let trigger = order
            .trigger_price
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or("—")
            .to_owned();

        let mut tags = Vec::new();
        match order.custody_mark() {
            OrderCustody::Venue => {}
            OrderCustody::Local => tags.push(TagChip {
                label: "Local".to_owned(),
                tone: TagTone::Accent,
            }),
            OrderCustody::LocalInactive => tags.push(TagChip {
                label: "Local inactive".to_owned(),
                tone: TagTone::Warning,
            }),
            OrderCustody::Other(other) => tags.push(TagChip {
                label: other,
                tone: TagTone::Neutral,
            }),
        }
        if let Some(outcome) = order.outcome_mark() {
            tags.push(TagChip {
                label: outcome.label().to_owned(),
                tone: match outcome {
                    OrderOutcome::Pending => TagTone::Accent,
                    OrderOutcome::Unknown => TagTone::Warning,
                },
            });
        }

        let tooltip = order_tooltip(order);
        let mut accessible = format!(
            "Order {} {} {} {} qty {} filled {} price {} trigger {} state {}",
            time,
            order.symbol,
            side_label,
            order_type,
            quantity,
            filled,
            price,
            trigger,
            order.state
        );
        for tag in &tags {
            accessible.push(' ');
            accessible.push_str(&tag.label);
        }

        rows.push(OrderRow {
            id: order.command_id.clone(),
            ts_ns,
            time,
            symbol: order.symbol.clone(),
            side_label,
            side_tone,
            order_type,
            quantity,
            filled,
            price,
            trigger,
            state: order.state.clone(),
            state_tone: order_state_tone(&order.state),
            tags,
            tooltip,
            accessible_name: accessible,
        });
    }

    for ext in external_orders {
        if filter == OrderFilter::Working && !is_working_order_state(&ext.state) {
            continue;
        }
        let ts_ns = ext.ts_event;
        let time = format_timestamp_ns(ts_ns, tz, today);
        let (side_label, side_tone) = format_side(Some(ext.side.as_str()));
        let order_type = format_order_type(&ext.order_type);
        let quantity = if ext.quantity.is_empty() {
            "—".to_owned()
        } else {
            ext.quantity.clone()
        };
        let filled = if ext.filled_qty.is_empty() {
            "0".to_owned()
        } else {
            ext.filled_qty.clone()
        };
        let price = ext
            .price
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or("—")
            .to_owned();
        let trigger = ext
            .trigger_price
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or("—")
            .to_owned();

        let mut tags = vec![TagChip {
            label: "External".to_owned(),
            tone: TagTone::Neutral,
        }];
        if ext.state == "unknown" || ext.cancel.as_ref().is_some_and(|c| c.state == "unknown") {
            tags.push(TagChip {
                label: "Unknown".to_owned(),
                tone: TagTone::Warning,
            });
        } else if matches!(ext.state.as_str(), "pending_cancel" | "pending_update")
            || ext
                .cancel
                .as_ref()
                .is_some_and(|c| matches!(c.state.as_str(), "forwarded" | "received" | "pending"))
        {
            tags.push(TagChip {
                label: "Pending".to_owned(),
                tone: TagTone::Accent,
            });
        }

        let tooltip = if let Some(cancel) = &ext.cancel {
            cancel
                .reason
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(|r| format!("cancel {}: {}", cancel.state, r))
                .or_else(|| {
                    (cancel.state == "unknown")
                        .then(|| "Cancel outcome unknown; nothing was resent.".to_owned())
                })
        } else if ext.state == "unknown" {
            Some("External order state unknown (engine link lost).".to_owned())
        } else {
            None
        };

        let mut accessible = format!(
            "Order {} {} {} {} qty {} filled {} price {} trigger {} state {}",
            time, ext.symbol, side_label, order_type, quantity, filled, price, trigger, ext.state
        );
        for tag in &tags {
            accessible.push(' ');
            accessible.push_str(&tag.label);
        }

        rows.push(OrderRow {
            id: ext.order_id.clone(),
            ts_ns,
            time,
            symbol: ext.symbol.clone(),
            side_label,
            side_tone,
            order_type,
            quantity,
            filled,
            price,
            trigger,
            state: ext.state.clone(),
            state_tone: order_state_tone(&ext.state),
            tags,
            tooltip,
            accessible_name: accessible,
        });
    }

    rows.sort_by(|a, b| {
        b.ts_ns
            .cmp(&a.ts_ns)
            .then_with(|| a.symbol.cmp(&b.symbol))
            .then_with(|| a.id.cmp(&b.id))
    });
    rows
}

pub fn build_account_summary(
    account_meta: Option<&AccountOption>,
    view: Option<&AccountView>,
) -> AccountSummary {
    build_account_summary_with_engine(account_meta, view, None)
}

pub fn build_account_summary_with_engine(
    account_meta: Option<&AccountOption>,
    view: Option<&AccountView>,
    engine_view: Option<&EngineView>,
) -> AccountSummary {
    let path = view
        .map(|v| v.account.as_str())
        .or_else(|| account_meta.map(|a| a.path.as_str()))
        .unwrap_or("");
    let (path_broker, path_env, path_name) = account_parts_from_path(path);

    let name = account_meta
        .map(|a| a.title.clone())
        .or(path_name)
        .unwrap_or_else(|| "—".to_owned());
    let broker = account_meta
        .and_then(|a| a.broker.clone())
        .or(path_broker)
        .unwrap_or_else(|| "—".to_owned());
    let environment = account_meta
        .and_then(|a| a.environment.clone())
        .or(path_env)
        .unwrap_or_else(|| "—".to_owned());

    let Some(view) = view else {
        return AccountSummary {
            name,
            broker,
            environment,
            currency: account_meta
                .and_then(|a| a.currency.clone())
                .unwrap_or_else(|| "—".to_owned()),
            balance: "—".to_owned(),
            link_state: "—".to_owned(),
            link_state_tone: BadgeTone::Quiet,
            link_connection: "—".to_owned(),
            link_connection_tone: SideTone::Neutral,
            open_positions: "—".to_owned(),
            working_orders: "—".to_owned(),
            banner: None,
            is_loading: account_meta.is_some(),
        };
    };

    let currency = view
        .balance
        .value
        .as_ref()
        .map(|b| b.currency.clone())
        .or_else(|| account_meta.and_then(|a| a.currency.clone()))
        .unwrap_or_else(|| "—".to_owned());
    let balance = view
        .balance
        .value
        .as_ref()
        .map(|b| b.balance.clone())
        .unwrap_or_else(|| "—".to_owned());

    let engine = engine_notice(engine_view);
    let (link_state, link_state_tone, link_connection, link_connection_tone) =
        match view.account_link() {
            AccountLink::NoneReported => match &engine {
                Some(EngineNotice::Stopped { .. }) => (
                    "Engine stopped".to_owned(),
                    BadgeTone::Warning,
                    "Down".to_owned(),
                    SideTone::Down,
                ),
                Some(EngineNotice::Starting { .. }) => (
                    "Engine starting".to_owned(),
                    BadgeTone::Warning,
                    "Down".to_owned(),
                    SideTone::Down,
                ),
                None => (
                    "No link reported".to_owned(),
                    BadgeTone::Quiet,
                    "—".to_owned(),
                    SideTone::Neutral,
                ),
            },
            AccountLink::Current(link) => {
                let state_label = match &engine {
                    Some(EngineNotice::Stopped { .. }) => "Engine stopped".to_owned(),
                    Some(EngineNotice::Starting { .. }) => "Engine starting".to_owned(),
                    None if link.state == "unknown" => "Engine link lost".to_owned(),
                    None => link.state.clone(),
                };
                let state_tone = if engine.is_none() && link.state == "current" && link.connected {
                    BadgeTone::Quiet
                } else {
                    BadgeTone::Warning
                };
                let (conn, conn_tone) = if link.connected && engine.is_none() {
                    ("Up".to_owned(), SideTone::Up)
                } else {
                    ("Down".to_owned(), SideTone::Down)
                };
                (state_label, state_tone, conn, conn_tone)
            }
            AccountLink::Stale { link, .. } => {
                let state_label = if link.state == "unknown" {
                    "Engine link lost"
                } else {
                    link.state.as_str()
                };
                let conn = if link.connected {
                    "Up (stale)".to_owned()
                } else {
                    "Down (stale)".to_owned()
                };
                (
                    format!("{state_label} (stale)"),
                    BadgeTone::Warning,
                    conn,
                    SideTone::Warning,
                )
            }
            AccountLink::Unavailable(status) => (
                stream_banner(status)
                    .map(|b| b.text.into_owned())
                    .unwrap_or_else(|| "Unavailable".to_owned()),
                BadgeTone::Warning,
                "Down".to_owned(),
                SideTone::Warning,
            ),
        };

    let open_positions = if stream_has_known_count(&view.positions) {
        open_positions_count(&view.positions.items).to_string()
    } else {
        "—".to_owned()
    };

    let working_orders =
        if stream_has_known_count(&view.orders) && stream_has_known_count(&view.external_orders) {
            working_orders_count(&view.orders.items, &view.external_orders.items).to_string()
        } else {
            "—".to_owned()
        };

    let banner = worst_stream_banner([
        &view.balance.status,
        &view.link.status,
        &view.positions.status,
        &view.orders.status,
        &view.external_orders.status,
    ])
    .or_else(|| account_link_banner_with_engine(view, engine_view));

    let is_loading = banner.is_none()
        && view.balance.value.is_none()
        && view.balance.status == StreamStatus::Loading
        && view.positions.status == StreamStatus::Loading
        && view.orders.status == StreamStatus::Loading;

    AccountSummary {
        name,
        broker,
        environment,
        currency,
        balance,
        link_state,
        link_state_tone,
        link_connection,
        link_connection_tone,
        open_positions,
        working_orders,
        banner,
        is_loading,
    }
}

fn stream_has_known_count<T>(stream: &ListView<T>) -> bool {
    stream.status.is_current() || (stream.status.is_stale() && !stream.items.is_empty())
}

/// Length of one bar of a top bar interval such as `5m`, `4h` or `1D`; one minute when it cannot be read.
pub fn interval_ns(interval: &str) -> u64 {
    let digits = interval.trim_end_matches(|c: char| c.is_ascii_alphabetic());
    let seconds = match &interval[digits.len()..] {
        "s" => 1,
        "m" => 60,
        "h" => 60 * 60,
        "D" => 24 * 60 * 60,
        _ => 0,
    };
    digits
        .parse::<u64>()
        .ok()
        .map(|n| n.saturating_mul(seconds).saturating_mul(1_000_000_000))
        .filter(|ns| *ns > 0)
        .unwrap_or(60 * 1_000_000_000)
}

/// A decimal as it is shown at `places` decimals, with the sign of the rounded value: a rounded zero has no minus.
fn signed_decimal(value: Decimal, places: usize) -> String {
    let shown = value.round_dp(places as u32);
    if shown.is_zero() {
        format!("+{:.places$}", Decimal::ZERO)
    } else if shown.is_sign_negative() {
        format!("{shown:.places$}")
    } else {
        format!("+{shown:.places$}")
    }
}

/// The most decimals among the four prices of one bar: the precision to show it with when the instrument is unknown.
pub fn bar_precision(bar: &Bar) -> u8 {
    let scale = [bar.open, bar.high, bar.low, bar.close]
        .iter()
        .map(Decimal::scale)
        .max()
        .unwrap_or(0);
    u8::try_from(scale).unwrap_or(u8::MAX)
}

/// Legend values of one bar, with its own change from open to close. A percentage needs a positive open.
pub fn bar_legend(bar: &Bar, precision: u8) -> String {
    let p = usize::from(precision);
    let change = bar.close.checked_sub(bar.open);
    let change_text = change.map_or_else(|| "—".to_owned(), |change| signed_decimal(change, p));
    let percent = change
        .filter(|_| bar.open > Decimal::ZERO)
        .and_then(|change| change.checked_div(bar.open))
        .and_then(|ratio| ratio.checked_mul(Decimal::ONE_HUNDRED))
        .map(|percent| format!(" ({}%)", signed_decimal(percent, 2)))
        .unwrap_or_default();
    let partial = if bar.partial { "  Partial bar" } else { "" };
    format!(
        "O {:.p$}  H {:.p$}  L {:.p$}  C {:.p$}  {change_text}{percent}{partial}",
        bar.open, bar.high, bar.low, bar.close
    )
}

/// The time of the oldest quote the bars are built from, with its date when it is not today's.
pub fn bars_since_text(since_ns: u64, price_side: &str, tz: &TimeZone, today: Date) -> String {
    format!(
        "Bars since {} - {price_side}",
        format_timestamp_ns(since_ns, tz, today)
    )
}

/// One price of the selected account on the chart of an instrument. It only informs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChartLine {
    pub price: Decimal,
    pub title: String,
    pub tone: SideTone,
    /// An order that is unknown, pending or inactive: not shown as working.
    pub unsettled: bool,
    /// Its stream is not current.
    pub old: bool,
    pub accessible_name: String,
}

fn chart_line(
    price: &str,
    title: String,
    tone: SideTone,
    unsettled: bool,
    old: bool,
) -> Option<ChartLine> {
    let decimal = Decimal::from_str_exact(price.trim()).ok()?;
    let title = if old {
        format!("{title} · Old data")
    } else {
        title
    };
    Some(ChartLine {
        price: decimal,
        accessible_name: format!("Chart line {title} at {price}"),
        title,
        tone: if unsettled { SideTone::Warning } else { tone },
        unsettled,
        old,
    })
}

/// States of an order the Gateway reports as working (`docs/gateway-api-v1.md` § Orders). Any other state, one this
/// client does not know included, is not shown as settled.
fn is_settled_working_state(state: &str) -> bool {
    matches!(
        state,
        "submitted"
            | "accepted"
            | "triggered"
            | "partially_filled"
            | "emulated"
            | "released"
            | "working"
    )
}

fn has_unknown_tag(tags: &[&TagChip]) -> bool {
    tags.iter()
        .any(|tag| tag.label.split(" · ").any(|part| part == "Unknown"))
}

fn with_tags(mut title: String, tags: &[&TagChip]) -> String {
    for tag in tags {
        title.push_str(" · ");
        title.push_str(&tag.label);
    }
    title
}

/// Entries of the open positions and prices of the working orders of `symbol`, with the tags of the tables.
pub fn chart_lines(view: &AccountView, symbol: &str, tz: &TimeZone, today: Date) -> Vec<ChartLine> {
    chart_lines_with_engine(view, None, symbol, tz, today)
}

/// Entries of the open positions and prices of the working orders of `symbol`, also marking lines as
/// old data while `engine:/` reports `stopped` or `starting`.
pub fn chart_lines_with_engine(
    view: &AccountView,
    engine_view: Option<&EngineView>,
    symbol: &str,
    tz: &TimeZone,
    today: Date,
) -> Vec<ChartLine> {
    let mut lines = Vec::new();
    let engine_lost = is_engine_link_lost(view) || engine_notice(engine_view).is_some();

    let old = !view.positions.status.is_current() || engine_lost;
    for row in build_position_rows(&view.positions.items, false, tz, today) {
        if row.symbol != symbol {
            continue;
        }
        let tags: Vec<&TagChip> = row.kind_tags.iter().chain(&row.owner_tag).collect();
        let unsettled = has_unknown_tag(&tags);
        let sides = view
            .positions
            .items
            .iter()
            .find(|p| p.position_id == row.key.0 && p.ts_opened == row.key.1)
            .and_then(|p| p.sides.as_ref());
        match sides {
            Some(sides) => {
                for (label, tone, side) in [
                    ("Long", SideTone::Up, &sides.long),
                    ("Short", SideTone::Down, &sides.short),
                ] {
                    if let Some(price) = &side.avg_px_open {
                        let title = with_tags(format!("{label} {}", side.quantity), &tags);
                        lines.extend(chart_line(price, title, tone, unsettled, old));
                    }
                }
            }
            None => {
                let title = with_tags(format!("{} {}", row.side_label, row.quantity), &tags);
                lines.extend(chart_line(
                    &row.avg_entry,
                    title,
                    row.side_tone,
                    unsettled,
                    old,
                ));
            }
        }
    }

    // A netting record with a leg whose outcome is unknown is not settled, whatever its own state says.
    let netting_unknown: BTreeSet<&str> = view
        .orders
        .items
        .iter()
        .filter(|order| {
            order.netting.as_ref().is_some_and(|netting| {
                netting
                    .legs
                    .iter()
                    .any(|leg| leg.status.as_deref() == Some("unknown"))
            })
        })
        .map(|order| order.command_id.as_str())
        .collect();
    for (rows, status, netting_unknown) in [
        (
            build_order_rows(&view.orders.items, &[], OrderFilter::Working, tz, today),
            &view.orders.status,
            netting_unknown,
        ),
        (
            build_order_rows(
                &[],
                &view.external_orders.items,
                OrderFilter::Working,
                tz,
                today,
            ),
            &view.external_orders.status,
            BTreeSet::new(),
        ),
    ] {
        let old = !status.is_current() || engine_lost;
        for row in rows.iter().filter(|row| row.symbol == symbol) {
            let tags: Vec<&TagChip> = row.tags.iter().collect();
            let unsettled = has_unknown_tag(&tags)
                || tags
                    .iter()
                    .any(|tag| matches!(tag.label.as_str(), "Pending" | "Local inactive"))
                || !is_settled_working_state(&row.state)
                || netting_unknown.contains(row.id.as_str());
            let title = with_tags(
                format!("{} {} {}", row.side_label, row.order_type, row.quantity),
                &tags,
            );
            let both = row.price != "—" && row.trigger != "—";
            let trigger_title = if both {
                format!("{title} (trigger)")
            } else {
                title.clone()
            };
            lines.extend(chart_line(&row.price, title, row.side_tone, unsettled, old));
            lines.extend(chart_line(
                &row.trigger,
                trigger_title,
                row.side_tone,
                unsettled,
                old,
            ));
        }
    }
    lines
}
