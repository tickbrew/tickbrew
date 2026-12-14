//! TickBrew orders, positions and balances to egui-charts types, and to the rows the panel shows. This is where the
//! decimal strings of an account become `f64`, and where an order that is `unknown` or has a command in flight is
//! kept out of `OrderStatus::Working` (egui-charts has no Pending or Unknown status).
//!
//! The mapping chosen for S4: such an order is **never pushed** to egui-charts as an `Order`, so no event says it
//! works, was cancelled or was rejected. It is shown in this app's own list with its TickBrew state and the reason,
//! flagged [`Mark::Pending`] or [`Mark::Unknown`], and the chart overlay drops any line of it (the
//! [`AccountView`](super::AccountView) filter), so a line pushed while the order was still working cannot stay.

use std::collections::{BTreeSet, HashMap};

use egui_charts::{
    model::{
        Account, Capabilities, Order as ChartOrder, OrderId, OrderRequest, OrderSide, OrderStatus,
        OrderType, Position as ChartPosition,
    },
    services::AccountEvent,
};
use tickbrew_client::types::{Order, Position};
use tickbrew_proto::{OrderType as WireType, PositionSide, Side};

use super::convert::finite;
use crate::status::{Mark, OrderRow, PositionRow};

/// Where an order goes.
#[derive(Debug, Clone, PartialEq)]
pub enum Class {
    /// A settled or working order: egui-charts gets it with this status.
    Chart(OrderStatus),
    /// A command is in flight: the state is not settled. Never pushed; the text says what is in flight.
    Pending(String),
    /// The outcome cannot be established, or the state is not one this client knows. Never pushed.
    Unknown(String),
}

const IN_FLIGHT_COMMAND: [&str; 3] = ["forwarded", "received", "pending"];
/// The other command states of `docs/gateway-api-v1.md` `<command>` (`unknown` is handled on its own).
const SETTLED_COMMAND: [&str; 5] = ["applied", "rejected", "refused", "converted", "superseded"];

fn reason(text: &Option<String>) -> String {
    text.as_deref()
        .map(|r| format!(" ({r})"))
        .unwrap_or_default()
}

/// Maps a TickBrew order state (`docs/gateway-api-v1.md` `<order>`) and its commands. Terminal states win, then
/// `unknown`; an order state this client does not know, or a command state outside the documented set, fails
/// closed as unknown; then an in-flight command makes the order pending, then the states that are not settled,
/// then the working ones.
pub fn classify(order: &Order) -> Class {
    match order.state.as_str() {
        "filled" => return Class::Chart(OrderStatus::Filled),
        "canceled" | "expired" => return Class::Chart(OrderStatus::Cancelled),
        "denied" | "rejected" | "refused" => {
            let why = order.reason.clone().unwrap_or_else(|| order.state.clone());
            return Class::Chart(OrderStatus::Rejected(why));
        }
        "unknown" => {
            return Class::Unknown(format!("unknown{}", reason(&order.unknown_reason)));
        }
        _ => {}
    }
    if !matches!(
        order.state.as_str(),
        "forwarded"
            | "received"
            | "pending_update"
            | "pending_cancel"
            | "submitted"
            | "accepted"
            | "triggered"
            | "partially_filled"
    ) {
        return Class::Unknown(format!("unrecognized state {:?}", order.state));
    }
    if let Some(c) = order.commands.iter().find(|c| c.state == "unknown") {
        return Class::Unknown(format!(
            "{} command unknown{}",
            c.op,
            reason(&c.unknown_reason)
        ));
    }
    if let Some(c) = order.commands.iter().find(|c| {
        !IN_FLIGHT_COMMAND.contains(&c.state.as_str())
            && !SETTLED_COMMAND.contains(&c.state.as_str())
    }) {
        return Class::Unknown(format!(
            "{} command in unrecognized state {:?}",
            c.op, c.state
        ));
    }
    if let Some(c) = order
        .commands
        .iter()
        .find(|c| IN_FLIGHT_COMMAND.contains(&c.state.as_str()))
    {
        return Class::Pending(format!("{} ({} {})", order.state, c.op, c.state));
    }
    match order.state.as_str() {
        "forwarded" | "received" | "pending_update" | "pending_cancel" => {
            Class::Pending(order.state.clone())
        }
        "submitted" | "accepted" | "triggered" | "partially_filled" => {
            Class::Chart(OrderStatus::Working)
        }
        other => Class::Unknown(format!("unrecognized state {other:?}")),
    }
}

fn side(side: Side) -> OrderSide {
    match side {
        Side::Buy => OrderSide::Buy,
        Side::Sell => OrderSide::Sell,
    }
}

fn price(text: &Option<String>) -> Option<f64> {
    text.as_deref().and_then(finite)
}

/// The egui-charts order for a wire order of any class, `None` when a number it needs cannot be read. The status is
/// the caller's.
fn chart_order(order: &Order, status: OrderStatus) -> Option<ChartOrder> {
    let order_type = match order.order_type {
        WireType::Market => OrderType::Market,
        WireType::Limit => OrderType::Limit(price(&order.price)?),
        WireType::Stop => OrderType::Stop(price(&order.trigger_price)?),
        WireType::StopLimit => OrderType::StopLimit {
            stop: price(&order.trigger_price)?,
            limit: price(&order.price)?,
        },
    };
    let request = OrderRequest::new(
        order.symbol.clone(),
        side(order.side),
        finite(&order.quantity)?,
        order_type,
    );
    let mut out = ChartOrder::new(OrderId::new(order.command_id.clone()), request, status);
    out.filled = price(&order.filled_quantity).unwrap_or(0.0);
    out.fill_price = price(&order.avg_px);
    Some(out)
}

/// What the panel row of an order says, and the event for egui-charts (only for a [`Class::Chart`] order whose
/// numbers are readable).
pub fn order_view(order: &Order) -> (OrderRow, Option<AccountEvent>) {
    let class = classify(order);
    let (mark, mut label, status) = match &class {
        Class::Chart(status) => (Mark::Plain, order.state.clone(), Some(status.clone())),
        Class::Pending(text) => (Mark::Pending, format!("PENDING {text}"), None),
        Class::Unknown(text) => (Mark::Unknown, format!("UNKNOWN {text}"), None),
    };
    let event = status
        .and_then(|status| chart_order(order, status))
        .map(AccountEvent::Order);
    if matches!(class, Class::Chart(_)) && event.is_none() {
        label.push_str(" (not charted: a price is unreadable)");
    }
    let on_chart = matches!(class, Class::Chart(OrderStatus::Working)) && event.is_some();
    let row = OrderRow {
        id: order.command_id.clone(),
        symbol: order.symbol.clone(),
        side: match order.side {
            Side::Buy => "buy",
            Side::Sell => "sell",
        }
        .to_owned(),
        kind: order.order_type.as_str().to_owned(),
        quantity: order.quantity.clone(),
        price: order.price.clone(),
        trigger_price: order.trigger_price.clone(),
        state: order.state.clone(),
        mark,
        label,
        on_chart,
    };
    (row, event)
}

pub fn position_row(p: &Position) -> PositionRow {
    let mark = match p.state.as_str() {
        "open" if cycle(p).is_none() => Mark::Unknown,
        "open" | "closed" => Mark::Plain,
        _ => Mark::Unknown,
    };
    PositionRow {
        id: p.position_id.clone(),
        ts_opened: p.ts_opened,
        symbol: p.symbol.clone(),
        state: p.state.clone(),
        mark,
        side: format!("{:?}", p.side).to_lowercase(),
        quantity: p.quantity.clone(),
        avg_px_open: p.avg_px_open.clone(),
        realized_pnl: p.realized_pnl.clone(),
        currency: p.currency.clone(),
    }
}

/// The balance as an egui-charts account: read-only, no capability.
pub fn account_event(currency: &str, balance: &str) -> Option<AccountEvent> {
    let mut caps = Capabilities::default();
    caps.read_only = true;
    Some(AccountEvent::Account(Account::new(
        currency,
        finite(balance)?,
        caps,
    )))
}

/// A cycle's signed quantity and entry price; `None` when a number is unreadable.
fn cycle(p: &Position) -> Option<(f64, f64)> {
    let qty = finite(&p.quantity)?;
    let avg = finite(&p.avg_px_open)?;
    Some(match p.side {
        PositionSide::Long => (qty, avg),
        PositionSide::Short => (-qty, avg),
        PositionSide::Flat => (0.0, avg),
    })
}

const SCALE: f64 = 1e18;

/// A decimal string as an integer of 1e-18 units, exact for plain decimals (`-12.345`); anything else (an
/// exponent, more than 18 decimals) is rounded from its `f64`. `None` when the value does not fit.
fn scaled(text: &str, as_f64: f64) -> Option<i128> {
    let exact = (|| {
        let t = text.trim();
        let (neg, t) = match t.strip_prefix('-') {
            Some(r) => (true, r),
            None => (false, t.strip_prefix('+').unwrap_or(t)),
        };
        let (int, frac) = t.split_once('.').unwrap_or((t, ""));
        if int.is_empty() && frac.is_empty() || frac.len() > 18 {
            return None;
        }
        if !int.bytes().chain(frac.bytes()).all(|b| b.is_ascii_digit()) {
            return None;
        }
        let digits = format!("{int}{frac}{}", "0".repeat(18 - frac.len()));
        let v: i128 = digits.parse().ok()?;
        if neg { v.checked_neg() } else { Some(v) }
    })();
    if exact.is_some() {
        return exact;
    }
    // Not a plain decimal. Convert only a value that fits; never a saturating cast.
    let v = (as_f64 * SCALE).round();
    (v.is_finite() && v.abs() < i128::MAX as f64).then(|| v as i128)
}

/// A cycle's signed quantity in 1e-18 units, for exact netting.
fn exact_quantity(p: &Position) -> Option<i128> {
    let qty = finite(&p.quantity).unwrap_or(0.0);
    let v = scaled(&p.quantity, qty)?;
    match p.side {
        PositionSide::Long => Some(v),
        PositionSide::Short => v.checked_neg(),
        PositionSide::Flat => Some(0),
    }
}

/// The cycles of every position of an account, and what was pushed to egui-charts for each symbol (egui-charts holds
/// one net position per symbol, TickBrew one record per cycle).
#[derive(Default)]
pub struct PositionBook {
    cycles: Vec<Position>,
    pushed: HashMap<String, ChartPosition>,
}

impl PositionBook {
    /// A watch snapshot replaces everything.
    pub fn replace(&mut self, cycles: Vec<Position>) -> Vec<AccountEvent> {
        self.cycles = cycles;
        self.events()
    }

    /// A cycle is keyed by (`position_id`, `ts_opened`), never by `position_id` alone.
    pub fn upsert(&mut self, cycle: Position) -> Vec<AccountEvent> {
        let same =
            |p: &Position| p.position_id == cycle.position_id && p.ts_opened == cycle.ts_opened;
        match self.cycles.iter_mut().find(|p| same(p)) {
            Some(slot) => *slot = cycle,
            None => self.cycles.push(cycle),
        }
        self.events()
    }

    pub fn rows(&self) -> Vec<PositionRow> {
        self.cycles.iter().map(position_row).collect()
    }

    /// One event per symbol whose net position changed. A symbol with a cycle that is `unknown`, in a state this
    /// client does not know, or with an unreadable number gets nothing: no flat is invented for it, and the stale
    /// line it may have is dropped by the overlay filter.
    fn events(&mut self) -> Vec<AccountEvent> {
        let symbols: BTreeSet<String> = self
            .cycles
            .iter()
            .map(|p| p.symbol.clone())
            .chain(self.pushed.keys().cloned())
            .collect();
        let mut out = Vec::new();
        for symbol in symbols {
            let of: Vec<&Position> = self.cycles.iter().filter(|p| p.symbol == symbol).collect();
            let settled = of.iter().all(|p| match p.state.as_str() {
                "closed" => true,
                "open" => cycle(p).is_some(),
                _ => false,
            });
            if !settled {
                continue;
            }
            let open: Vec<(f64, f64)> = of
                .iter()
                .filter(|p| p.state == "open")
                .filter_map(|p| cycle(p))
                .collect();
            // Netted on the decimal strings, converted to f64 only here, at the egui-charts edge.
            // An overflow makes the symbol Unknown: no event, no invented flat, no wrapped quantity.
            let Some(net) = of
                .iter()
                .filter(|p| p.state == "open")
                .try_fold(0i128, |acc, p| acc.checked_add(exact_quantity(p)?))
            else {
                continue;
            };
            let now = match open.as_slice() {
                [] => None,
                [(q, avg)] if *q != 0.0 => Some(ChartPosition::new(symbol.clone(), *q, *avg)),
                _ if net != 0 => Some(ChartPosition::without_average_price(
                    symbol.clone(),
                    net as f64 / SCALE,
                )),
                _ => None,
            };
            match (now, self.pushed.get(&symbol)) {
                (Some(p), Some(old)) if &p == old => {}
                (Some(p), _) => {
                    self.pushed.insert(symbol.clone(), p.clone());
                    out.push(AccountEvent::Position(p));
                }
                (None, Some(_)) => {
                    self.pushed.remove(&symbol);
                    out.push(AccountEvent::Position(ChartPosition::new(symbol, 0.0, 0.0)));
                }
                (None, None) => {}
            }
        }
        out
    }
}

/// `true` when `symbol` (an account's venue symbol) is the instrument of `chart_symbol`, an instrument path
/// `<account>/instruments/<kind>/<symbol>` whose last segment is percent-encoded.
pub fn on_instrument(chart_symbol: &str, account_path: &str, symbol: &str) -> bool {
    let Some(rest) = chart_symbol
        .strip_prefix(account_path.trim_end_matches('/'))
        .and_then(|r| r.strip_prefix("/instruments/"))
    else {
        return false;
    };
    match rest.split_once('/') {
        Some((_kind, last)) if !last.contains('/') => percent_decode(last) == symbol,
        _ => false,
    }
}

fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = |b: u8| (b as char).to_digit(16);
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(h), Some(l)) = (hex(bytes[i + 1]), hex(bytes[i + 2]))
        {
            out.push((h * 16 + l) as u8);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// The last segment of an instrument path, decoded: the venue symbol.
pub fn instrument_symbol(chart_symbol: &str) -> Option<String> {
    let (rest, last) = chart_symbol.rsplit_once('/')?;
    rest.contains("/instruments/")
        .then(|| percent_decode(last))
        .filter(|s| !s.is_empty())
}

/// What the events of one account add up to, on the UI thread. It only ever holds what egui-charts was pushed;
/// `lines` then keeps only what the board says is charted and settled.
pub struct AccountView {
    path: String,
    orders: Vec<ChartOrder>,
    positions: HashMap<String, ChartPosition>,
}

impl AccountView {
    pub fn new(path: &str) -> Self {
        Self {
            path: path.to_owned(),
            orders: Vec::new(),
            positions: HashMap::new(),
        }
    }

    pub fn apply(&mut self, event: AccountEvent) {
        match event {
            AccountEvent::Order(order) => match self.orders.iter_mut().find(|o| o.id == order.id) {
                Some(slot) => *slot = order,
                None => self.orders.push(order),
            },
            // 0 means flat and removes the position.
            AccountEvent::Position(p) if p.quantity == 0.0 => {
                self.positions.remove(&p.symbol);
            }
            AccountEvent::Position(p) => {
                self.positions.insert(p.symbol.clone(), p);
            }
            _ => {}
        }
    }

    /// The working orders and open positions of the instrument `chart_symbol`, for `render_trading_lines`. An order
    /// the board does not mark as charted is dropped even if a working line of it was pushed earlier, and so is a
    /// position of a symbol that has an unknown or unreadable cycle.
    pub fn lines<'a>(
        &'a self,
        chart_symbol: &str,
        state: &crate::status::AccountState,
    ) -> (Vec<&'a ChartOrder>, Vec<&'a ChartPosition>) {
        // An order is drawn only when the board positively says it is charted.
        let charted = |id: &str| state.orders.iter().any(|r| r.id == id && r.on_chart);
        let orders = self
            .orders
            .iter()
            .filter(|o| o.status == OrderStatus::Working)
            .filter(|o| charted(&o.id.0))
            .filter(|o| on_instrument(chart_symbol, &self.path, &o.request.symbol))
            .collect();
        let positions = self
            .positions
            .values()
            .filter(|p| on_instrument(chart_symbol, &self.path, &p.symbol))
            .filter(|p| {
                !state
                    .positions
                    .iter()
                    .any(|r| r.symbol == p.symbol && r.mark != Mark::Plain)
            })
            .collect();
        (orders, positions)
    }
}

#[cfg(test)]
mod tests;
