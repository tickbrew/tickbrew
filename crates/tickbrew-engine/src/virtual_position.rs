//! Pure account-scoped projection of authoritative position events.
use rust_decimal::Decimal;
use std::collections::BTreeMap;
use tickbrew_proto::{
    AccountSettings, EngineMessage, ErrorCode, PositionSide, VirtualSide, VirtualSides,
    VirtualState,
    settings::{Authority, PositionMode},
};

const WINDOW: u64 = 500_000_000;
type Pnl<'a> = dyn FnMut(&str, Decimal) -> Option<Decimal> + 'a;

#[derive(Clone)]
struct Member {
    id: String,
    opened: u64,
    side: PositionSide,
    quantity: Decimal,
    average: Decimal,
    average_text: String,
    realized: Decimal,
    currency: String,
    closed: Option<u64>,
}
impl Member {
    fn from_message(message: &EngineMessage) -> Option<Self> {
        if let EngineMessage::PositionEvent {
            position_id,
            ts_opened,
            side,
            quantity,
            avg_px_open,
            realized_pnl,
            currency,
            ts_closed,
            ..
        } = message
        {
            Some(Self {
                id: position_id.clone(),
                opened: *ts_opened,
                side: *side,
                quantity: quantity.parse().expect("authoritative quantity"),
                average: avg_px_open.parse().expect("authoritative average"),
                average_text: avg_px_open.clone(),
                realized: realized_pnl.parse().expect("authoritative realized PnL"),
                currency: currency.clone(),
                closed: *ts_closed,
            })
        } else {
            None
        }
    }
    fn open(&self) -> bool {
        self.closed.is_none() && self.quantity > Decimal::ZERO
    }
}
struct Cycle {
    currency: String,
    unknown: bool,
    members: Vec<Member>,
    opened: u64,
    last_average: Option<String>,
    emitted: Option<EngineMessage>,
    pending: Option<EngineMessage>,
    deadline: Option<u64>,
}
impl Cycle {
    fn open(&self) -> bool {
        self.members.iter().any(Member::open)
    }
    fn project(
        &mut self,
        account: &str,
        symbol: &str,
        ts: u64,
        quote: Option<(Decimal, Decimal)>,
        pnl: &mut Pnl<'_>,
    ) -> EngineMessage {
        let side_value = |side| {
            let members: Vec<_> = self
                .members
                .iter()
                .filter(|m| m.open() && m.side == side)
                .collect();
            let quantity: Decimal = members.iter().map(|m| m.quantity).sum();
            let average = if members.len() == 1 {
                Some(members[0].average_text.clone())
            } else if quantity > Decimal::ZERO {
                Some(text(
                    (members
                        .iter()
                        .map(|m| m.quantity * m.average)
                        .sum::<Decimal>()
                        / quantity)
                        .round_dp(9),
                ))
            } else {
                None
            };
            let unrealized = quote
                .and_then(|(bid, ask)| {
                    members
                        .iter()
                        .map(|m| pnl(&m.id, if side == PositionSide::Long { bid } else { ask }))
                        .collect::<Option<Vec<_>>>()
                })
                .map(|values| text(values.into_iter().sum()));
            VirtualSide {
                quantity: text(quantity),
                avg_px_open: average,
                unrealized_pnl: unrealized,
                position_ids: members.iter().map(|m| m.id.clone()).collect(),
            }
        };
        let mut side_value = side_value;
        let long = side_value(PositionSide::Long);
        let short = side_value(PositionSide::Short);
        let l: Decimal = long.quantity.parse().expect("decimal");
        let s: Decimal = short.quantity.parse().expect("decimal");
        let mixed = l > Decimal::ZERO && s > Decimal::ZERO;
        let open = l + s > Decimal::ZERO;
        let average = if mixed {
            None
        } else if l > Decimal::ZERO {
            long.avg_px_open.clone()
        } else if s > Decimal::ZERO {
            short.avg_px_open.clone()
        } else {
            self.last_average.clone()
        };
        if open {
            self.last_average = average.clone();
        }
        let unrealized = if !open {
            None
        } else if mixed {
            long.unrealized_pnl
                .as_ref()
                .zip(short.unrealized_pnl.as_ref())
                .map(|(a, b)| {
                    text(
                        a.parse::<Decimal>().expect("decimal")
                            + b.parse::<Decimal>().expect("decimal"),
                    )
                })
        } else if l > Decimal::ZERO {
            long.unrealized_pnl.clone()
        } else {
            short.unrealized_pnl.clone()
        };
        EngineMessage::VirtualPosition {
            account: account.into(),
            symbol: symbol.into(),
            virtual_id: format!("virtual-{symbol}"),
            state: if !open {
                VirtualState::Closed
            } else if mixed {
                VirtualState::Mixed
            } else {
                VirtualState::Open
            },
            side: if l > s {
                PositionSide::Long
            } else if s > l {
                PositionSide::Short
            } else {
                PositionSide::Flat
            },
            quantity: text((l - s).abs()),
            avg_px_open: average,
            realized_pnl: text(self.members.iter().map(|m| m.realized).sum()),
            unrealized_pnl: unrealized,
            currency: self.currency.clone(),
            position_ids: self.members.iter().map(|m| m.id.clone()).collect(),
            unknown: self.unknown && open,
            ts_opened: self.opened,
            ts_closed: if open {
                None
            } else {
                self.members
                    .iter()
                    .filter_map(|m| m.closed)
                    .max()
                    .or_else(|| self.members.is_empty().then_some(ts))
            },
            ts_event: ts,
            sides: mixed.then_some(VirtualSides { long, short }),
        }
    }
    fn changed(&self, message: &EngineMessage) -> bool {
        let Some(mut old) = self.emitted.clone() else {
            return true;
        };
        if let EngineMessage::VirtualPosition { ts_event, .. } = &mut old
            && let EngineMessage::VirtualPosition { ts_event: new, .. } = message
        {
            *ts_event = *new;
        }
        old != *message
    }
}
fn text(d: Decimal) -> String {
    d.normalize().to_string()
}

/// Inputs and outputs contain only wire values; the caller supplies NautilusTrader's PnL calculation.
#[derive(Default)]
pub struct Tracker {
    settings: BTreeMap<String, AccountSettings>,
    cycles: BTreeMap<(String, String), Cycle>,
    quotes: BTreeMap<(String, String), (Decimal, Decimal)>,
    // Remember excluded cycles too; authority commits and late ownership evidence can admit them.
    classified: BTreeMap<(String, String, String, u64), bool>,
    // Latest actual events, for replaying membership metadata at an authority commit.
    events: BTreeMap<(String, String, String, u64), EngineMessage>,
}
impl Tracker {
    /// Current open members and total cycle size for market-intent planning.
    pub fn open_members(
        &self,
        account: &str,
        symbol: &str,
    ) -> (Vec<crate::netting::Member>, usize) {
        let Some(cycle) = self.cycles.get(&(account.into(), symbol.into())) else {
            return (vec![], 0);
        };
        if !cycle.open() {
            return (vec![], 0);
        }
        (
            cycle
                .members
                .iter()
                .filter(|m| m.open())
                .map(|m| crate::netting::Member {
                    id: m.id.clone(),
                    ts_opened: m.opened,
                    side: m.side,
                    quantity: m.quantity,
                })
                .collect(),
            cycle.members.len(),
        )
    }

    /// Membership remains fixed for the cycle, including members which have closed.
    pub fn member_virtual_id(&self, account: &str, position: &str) -> Option<String> {
        self.cycles
            .iter()
            .find(|((a, _), cycle)| a == account && cycle.members.iter().any(|m| m.id == position))
            .map(|((_, symbol), _)| format!("virtual-{symbol}"))
    }

    /// Identity of the currently open cycle, even when its open members changed.
    pub fn open_cycle(&self, account: &str, symbol: &str) -> Option<u64> {
        self.cycles
            .get(&(account.into(), symbol.into()))
            .filter(|c| c.open())
            .map(|c| c.opened)
    }

    /// Publish an outcome deadline change using the node clock.
    pub fn set_unknown(
        &mut self,
        account: &str,
        symbol: &str,
        unknown: bool,
        ts: u64,
    ) -> Option<EngineMessage> {
        let cycle = self.cycles.get_mut(&(account.into(), symbol.into()))?;
        let unknown = unknown && cycle.open();
        if cycle.unknown == unknown {
            return None;
        }
        cycle.unknown = unknown;
        let mut line = cycle.pending.take().or_else(|| cycle.emitted.clone())?;
        if let EngineMessage::VirtualPosition {
            unknown: value,
            ts_event,
            ..
        } = &mut line
        {
            *value = unknown;
            *ts_event = ts;
        }
        cycle.emitted = Some(line.clone());
        Some(line)
    }

    /// Label original startup events after the complete restored cache has been classified.
    pub fn annotate(&self, message: &mut EngineMessage) {
        if let EngineMessage::PositionEvent {
            account,
            symbol,
            position_id,
            ts_opened,
            virtual_id,
            ..
        } = message
        {
            let joined = self
                .classified
                .get(&(
                    account.clone(),
                    symbol.clone(),
                    position_id.clone(),
                    *ts_opened,
                ))
                .copied()
                .unwrap_or(false);
            *virtual_id = joined.then(|| format!("virtual-{symbol}"));
        }
    }

    pub fn check_switch(
        &self,
        account: &str,
        candidate: AccountSettings,
        positions: &[(EngineMessage, bool)],
    ) -> Result<(), (ErrorCode, String)> {
        if candidate.position_mode != PositionMode::Netting
            || self
                .settings
                .get(account)
                .is_some_and(|s| s.position_mode == PositionMode::Netting)
        {
            return Ok(());
        }
        let mut counts = BTreeMap::new();
        for (message, owned) in positions {
            if let EngineMessage::PositionEvent {
                account: a, symbol, ..
            } = message
                && a == account
                && (*owned || candidate.authority == Authority::Full)
                && Member::from_message(message).is_some_and(|m| m.open())
            {
                *counts.entry(symbol).or_insert(0) += 1;
            }
        }
        if let Some((symbol, count)) = counts.into_iter().find(|(_, n)| *n > 200) {
            Err((
                ErrorCode::UnsupportedSetting,
                format!("position_mode: {symbol} has {count} open members (maximum 200)"),
            ))
        } else {
            Ok(())
        }
    }

    /// Startup intentionally uses this same unchecked apply: members arriving during save are accepted too.
    pub fn apply(
        &mut self,
        account: &str,
        settings: AccountSettings,
        positions: Vec<(EngineMessage, bool)>,
        ts: u64,
        pnl: &mut Pnl<'_>,
    ) -> Vec<EngineMessage> {
        let previous = self
            .settings
            .insert(account.into(), settings)
            .unwrap_or_default();
        if settings.position_mode == PositionMode::Raw {
            self.cycles.retain(|(a, _), _| a != account);
            self.classified.retain(|(a, _, _, _), _| a != account);
            self.events.retain(|(a, _, _, _), _| a != account);
            return vec![];
        }
        let authority_change = previous.position_mode == PositionMode::Netting
            && previous.authority != settings.authority;
        if previous.position_mode == PositionMode::Netting && !authority_change {
            return vec![];
        }
        let mut touched = Vec::new();
        let mut replay = Vec::new();
        let mut positions = positions;
        if authority_change {
            positions.retain(|(message, owned)| {
                let Some(member) = Member::from_message(message).filter(Member::open) else {
                    return false;
                };
                let EngineMessage::PositionEvent { symbol, .. } = message else {
                    return false;
                };
                let key = (account.into(), symbol.clone(), member.id, member.opened);
                self.classified.get(&key).copied()
                    != Some(*owned || settings.authority == Authority::Full)
            });
            // PrepareSettings refused pre-existing non-owned open positions. These are
            // therefore the positions opened during persistence, settled only at commit.
            for (message, _) in &positions {
                let Some(member) = Member::from_message(message) else {
                    continue;
                };
                let EngineMessage::PositionEvent { symbol, .. } = message else {
                    continue;
                };
                let key = (
                    account.into(),
                    symbol.clone(),
                    member.id.clone(),
                    member.opened,
                );
                if let Some(event) = self.events.get(&key) {
                    let mut event = event.clone();
                    if let (
                        EngineMessage::PositionEvent { owner, .. },
                        EngineMessage::PositionEvent { owner: current, .. },
                    ) = (&mut event, message)
                    {
                        *owner = *current;
                    }
                    replay.push(event);
                }
                self.classified.remove(&key);
                if let Some(cycle) = self.cycles.get_mut(&(account.into(), symbol.clone())) {
                    cycle
                        .members
                        .retain(|m| m.id != member.id || m.opened != member.opened);
                    touched.push(symbol.clone());
                }
            }
        }
        // Stable opening order fixes the cycle's opening time to the first member's.
        positions.sort_by_key(|(m, _)| Member::from_message(m).map(|p| p.opened));
        for (message, owned) in positions {
            if let EngineMessage::PositionEvent { symbol, .. } = &message {
                touched.push(symbol.clone());
            }
            self.update_member(&message, owned);
        }
        touched.sort();
        touched.dedup();
        for event in &mut replay {
            if let EngineMessage::PositionEvent { virtual_id, .. } = event {
                *virtual_id = None;
            }
            self.annotate(event);
        }
        let mut projections: Vec<_> = touched
            .into_iter()
            .filter_map(|symbol| {
                let key = (account.into(), symbol.clone());
                let cycle = self.cycles.get_mut(&key)?;
                let message =
                    cycle.project(account, &symbol, ts, self.quotes.get(&key).copied(), pnl);
                cycle.pending = None;
                cycle.deadline = None;
                cycle.emitted = Some(message.clone());
                Some(message)
            })
            .collect();
        // Install the new virtual membership before replaying real-position annotations.
        projections.extend(replay);
        projections
    }

    fn update_member(&mut self, message: &EngineMessage, owned: bool) -> Option<(String, String)> {
        let EngineMessage::PositionEvent {
            account, symbol, ..
        } = message
        else {
            return None;
        };
        let settings = self.settings.get(account).copied().unwrap_or_default();
        if settings.position_mode != PositionMode::Netting {
            return None;
        }
        let member = Member::from_message(message)?;
        let joined = *self
            .classified
            .entry((
                account.clone(),
                symbol.clone(),
                member.id.clone(),
                member.opened,
            ))
            // A late venue label can prove that a previously unresolved opener was ours.
            .and_modify(|joined| *joined |= owned && member.open())
            .or_insert_with(|| member.open() && (owned || settings.authority == Authority::Full));
        if !joined {
            return None;
        }
        let key = (account.clone(), symbol.clone());
        if !member.open()
            && !self.cycles.get(&key).is_some_and(|c| {
                c.members
                    .iter()
                    .any(|m| m.id == member.id && m.opened == member.opened)
            })
        {
            return None;
        }
        let new_cycle = self.cycles.get(&key).is_none_or(|c| {
            !c.open()
                && !c
                    .members
                    .iter()
                    .any(|m| m.id == member.id && m.opened == member.opened)
        });
        if new_cycle {
            self.cycles.insert(
                key.clone(),
                Cycle {
                    currency: member.currency.clone(),
                    unknown: false,
                    members: vec![],
                    opened: member.opened,
                    last_average: None,
                    emitted: None,
                    pending: None,
                    deadline: None,
                },
            );
        }
        let cycle = self.cycles.get_mut(&key).expect("cycle");
        if let Some(m) = cycle
            .members
            .iter_mut()
            .find(|m| m.id == member.id && m.opened == member.opened)
        {
            *m = member;
        } else {
            cycle.members.push(member);
        }
        Some(key)
    }
    pub fn position(
        &mut self,
        mut message: EngineMessage,
        owned: bool,
        _now: u64,
        pnl: &mut Pnl<'_>,
    ) -> Vec<EngineMessage> {
        if let EngineMessage::PositionEvent {
            account,
            symbol,
            position_id,
            ts_opened,
            ts_closed,
            ..
        } = &message
            && self
                .settings
                .get(account)
                .is_some_and(|s| s.position_mode == PositionMode::Netting)
        {
            let key = (
                account.clone(),
                symbol.clone(),
                position_id.clone(),
                *ts_opened,
            );
            if ts_closed.is_some() {
                self.events.remove(&key);
            } else {
                self.events.insert(key, message.clone());
            }
        }
        let Some(key) = self.update_member(&message, owned) else {
            self.annotate(&mut message);
            return vec![message];
        };
        let ts = if let EngineMessage::PositionEvent {
            ts_event,
            virtual_id,
            ..
        } = &mut message
        {
            *virtual_id = Some(format!("virtual-{}", key.1));
            *ts_event
        } else {
            unreachable!()
        };
        let cycle = self.cycles.get_mut(&key).expect("cycle");
        let virtual_message =
            cycle.project(&key.0, &key.1, ts, self.quotes.get(&key).copied(), pnl);
        let changed = cycle.changed(&virtual_message);
        cycle.pending = None;
        // Position changes bypass throttling; PnL-only emissions retain their own window.
        if !cycle.open() {
            cycle.unknown = false;
            cycle.deadline = None;
        }
        let mut lines = vec![message];
        if changed {
            cycle.emitted = Some(virtual_message.clone());
            lines.push(virtual_message);
        }
        lines
    }
    #[allow(clippy::too_many_arguments)]
    pub fn quote(
        &mut self,
        account: &str,
        symbol: &str,
        bid: Decimal,
        ask: Decimal,
        ts: u64,
        now: u64,
        pnl: &mut Pnl<'_>,
    ) -> Vec<EngineMessage> {
        let key = (account.into(), symbol.into());
        self.quotes.insert(key.clone(), (bid, ask));
        let Some(cycle) = self.cycles.get_mut(&key).filter(|c| c.open()) else {
            return vec![];
        };
        let message = cycle.project(account, symbol, ts, Some((bid, ask)), pnl);
        if !cycle.changed(&message) {
            cycle.pending = None;
            return vec![];
        }
        if cycle.deadline.is_none_or(|end| now >= end) {
            cycle.emitted = Some(message.clone());
            cycle.pending = None;
            cycle.deadline = Some(now.saturating_add(WINDOW));
            vec![message]
        } else {
            cycle.pending = Some(message);
            vec![]
        }
    }
    pub fn next_deadline(&self) -> Option<u64> {
        self.cycles
            .values()
            .filter(|c| c.pending.is_some())
            .filter_map(|c| c.deadline)
            .min()
    }
    pub fn flush(&mut self, now: u64) -> Vec<EngineMessage> {
        let mut lines = vec![];
        for cycle in self.cycles.values_mut() {
            if cycle.deadline.is_some_and(|end| end <= now)
                && let Some(message) = cycle.pending.take()
                && cycle.changed(&message)
            {
                cycle.emitted = Some(message.clone());
                lines.push(message);
                cycle.deadline = Some(now.saturating_add(WINDOW));
            }
        }
        lines
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tickbrew_proto::{
        PositionEventKind,
        settings::{Authority, PositionMode},
    };
    fn settings(join: bool) -> AccountSettings {
        AccountSettings {
            position_mode: PositionMode::Netting,
            authority: if join {
                Authority::Full
            } else {
                Authority::Own
            },
            ..Default::default()
        }
    }
    fn position(id: &str, side: PositionSide, qty: &str, avg: &str) -> EngineMessage {
        EngineMessage::PositionEvent {
            owner: tickbrew_proto::Owner::Tickbrew,
            event: PositionEventKind::Opened,
            account: "A".into(),
            symbol: "SYN".into(),
            position_id: id.into(),
            virtual_id: None,
            side,
            quantity: qty.into(),
            avg_px_open: avg.into(),
            venue_avg_px_open: None,
            avg_px_close: None,
            realized_pnl: "0".into(),
            currency: "USD".into(),
            ts_opened: 1,
            ts_closed: None,
            ts_event: 1,
            ts_init: 1,
        }
    }
    fn value(m: &EngineMessage) -> serde_json::Value {
        serde_json::to_value(m).unwrap()
    }
    fn no_pnl(_: &str, _: Decimal) -> Option<Decimal> {
        None
    }
    fn start(t: &mut Tracker) {
        t.apply("A", settings(false), vec![], 0, &mut no_pnl);
    }
    #[test]
    fn weighted_average_and_event_order() {
        let mut t = Tracker::default();
        start(&mut t);
        let a = t.position(
            position("P", PositionSide::Long, "2", "100"),
            true,
            0,
            &mut no_pnl,
        );
        assert_eq!(value(&a[0])["virtual_id"], "virtual-SYN");
        assert_eq!(value(&a[1])["avg_px_open"], "100");
        let b = t.position(
            position("Q", PositionSide::Long, "1", "103"),
            true,
            0,
            &mut no_pnl,
        );
        assert_eq!(value(&b[1])["avg_px_open"], "101");
        assert_eq!(value(&b[1])["unrealized_pnl"], serde_json::Value::Null);
    }
    #[test]
    fn membership_is_fixed_and_accounts_are_separate() {
        let mut t = Tracker::default();
        start(&mut t);
        assert_eq!(
            t.position(
                position("E", PositionSide::Long, "1", "100"),
                false,
                0,
                &mut no_pnl
            )
            .len(),
            1
        );
        t.apply("A", settings(true), vec![], 0, &mut no_pnl);
        assert_eq!(
            t.position(
                position("E", PositionSide::Long, "2", "100"),
                false,
                0,
                &mut no_pnl
            )
            .len(),
            1
        );
        assert_eq!(
            t.position(
                position("F", PositionSide::Long, "1", "100"),
                false,
                0,
                &mut no_pnl
            )
            .len(),
            2
        );
        let mut other = position("P", PositionSide::Long, "1", "100");
        if let EngineMessage::PositionEvent { account, .. } = &mut other {
            *account = "B".into();
        }
        let lines = t.position(other, true, 0, &mut no_pnl);
        assert!(value(&lines[0]).get("virtual_id").is_none());
    }
    #[test]
    fn mixed_balanced_partial_close_realized_and_cycles() {
        let mut t = Tracker::default();
        start(&mut t);
        t.position(
            position("P", PositionSide::Long, "2", "100"),
            true,
            0,
            &mut no_pnl,
        );
        let lines = t.position(
            position("Q", PositionSide::Short, "1", "103"),
            true,
            0,
            &mut no_pnl,
        );
        assert_eq!(value(&lines[1])["state"], "mixed");
        assert_eq!(value(&lines[1])["quantity"], "1");
        let mut p = position("P", PositionSide::Long, "1", "100");
        if let EngineMessage::PositionEvent { realized_pnl, .. } = &mut p {
            *realized_pnl = "5".into();
        }
        let lines = t.position(p.clone(), true, 0, &mut no_pnl);
        assert_eq!(value(&lines[1])["side"], "flat");
        assert_eq!(value(&lines[1])["quantity"], "0");
        assert_eq!(value(&lines[1])["realized_pnl"], "5");
        assert_eq!(value(&lines[1])["sides"]["long"]["quantity"], "1");
        for id in ["Q", "P"] {
            let mut closed = position(id, PositionSide::Flat, "0", "100");
            if let EngineMessage::PositionEvent {
                ts_closed,
                ts_event,
                realized_pnl,
                ..
            } = &mut closed
            {
                *ts_closed = Some(9);
                *ts_event = 9;
                *realized_pnl = "5".into();
            }
            let lines = t.position(closed, true, 0, &mut no_pnl);
            if id == "P" {
                let v = value(&lines[1]);
                assert_eq!(v["state"], "closed");
                assert_eq!(v["avg_px_open"], "100");
                assert_eq!(v["realized_pnl"], "10");
                assert_eq!(v["position_ids"].as_array().unwrap().len(), 2);
                assert_eq!(v["ts_opened"], 1);
                assert_eq!(v["ts_closed"], 9);
            }
        }
        let mut next = p;
        if let EngineMessage::PositionEvent { ts_opened, .. } = &mut next {
            *ts_opened = 10;
        }
        let lines = t.position(next, true, 0, &mut no_pnl);
        assert_eq!(value(&lines[1])["ts_opened"], 10);
        assert_eq!(
            value(&lines[1])["position_ids"].as_array().unwrap().len(),
            1
        );
    }
    #[test]
    fn quotes_use_sides_and_flush_last_value_without_another_quote() {
        use nautilus_common::clock::{Clock, VirtualClock};
        let mut clock = VirtualClock::new();
        let mut t = Tracker::default();
        start(&mut t);
        t.position(
            position("P", PositionSide::Long, "1", "100"),
            true,
            clock.timestamp_ns().as_u64(),
            &mut no_pnl,
        );
        t.position(
            position("Q", PositionSide::Short, "1", "100"),
            true,
            0,
            &mut no_pnl,
        );
        let mut pnl = |id: &str, px: Decimal| {
            Some(if id == "P" {
                px - Decimal::from(100)
            } else {
                Decimal::from(100) - px
            })
        };
        let a = t.quote(
            "A",
            "SYN",
            Decimal::from(101),
            Decimal::from(103),
            20,
            0,
            &mut pnl,
        );
        assert_eq!(value(&a[0])["unrealized_pnl"], "-2");
        assert!(
            t.quote(
                "A",
                "SYN",
                Decimal::from(102),
                Decimal::from(106),
                21,
                1,
                &mut pnl
            )
            .is_empty()
        );
        assert!(t.flush(499_999_999).is_empty());
        clock.advance_time(500_000_000u64.into(), true);
        let last = t.flush(clock.timestamp_ns().as_u64());
        assert_eq!(value(&last[0])["unrealized_pnl"], "-4");
        assert_eq!(value(&last[0])["ts_event"], 21);
        assert!(
            t.quote(
                "A",
                "SYN",
                Decimal::from(103),
                Decimal::from(108),
                22,
                500_000_001,
                &mut pnl
            )
            .is_empty()
        );
        let immediate = t.position(
            position("P", PositionSide::Long, "2", "100"),
            true,
            500_000_002,
            &mut pnl,
        );
        assert_eq!(immediate.len(), 2);
    }
    #[test]
    fn switching_checks_bound_and_raw_discards_cycles() {
        let mut t = Tracker::default();
        let members: Vec<_> = (0..201)
            .map(|i| {
                (
                    position(&i.to_string(), PositionSide::Long, "1", "100"),
                    true,
                )
            })
            .collect();
        assert!(
            t.check_switch("A", settings(false), &members[..200])
                .is_ok()
        );
        assert_eq!(
            t.check_switch("A", settings(false), &members)
                .unwrap_err()
                .0,
            tickbrew_proto::ErrorCode::UnsupportedSetting
        );
        let lines = t.apply("A", settings(false), members, 42, &mut no_pnl);
        assert_eq!(value(&lines[0])["ts_event"], 42);
        t.quote("A", "SYN", 101.into(), 102.into(), 40, 0, &mut |_, _| {
            Some(1.into())
        });
        t.quote("A", "SYN", 102.into(), 103.into(), 41, 1, &mut |_, _| {
            Some(2.into())
        });
        assert!(t.next_deadline().is_some());
        assert!(
            t.apply("A", AccountSettings::default(), vec![], 43, &mut no_pnl)
                .is_empty()
        );
        assert_eq!(t.next_deadline(), None);
        assert_eq!(
            t.position(
                position("P", PositionSide::Long, "1", "100"),
                true,
                0,
                &mut no_pnl
            )
            .len(),
            1
        );
    }
    #[test]
    fn two_netting_accounts_on_one_symbol_have_independent_quotes() {
        let mut t = Tracker::default();
        start(&mut t);
        t.apply("B", settings(false), vec![], 0, &mut no_pnl);
        t.position(
            position("P", PositionSide::Long, "1", "100"),
            true,
            0,
            &mut no_pnl,
        );
        let mut b = position("Q", PositionSide::Long, "7", "200");
        if let EngineMessage::PositionEvent { account, .. } = &mut b {
            *account = "B".into();
        }
        let lines = t.position(b, true, 0, &mut no_pnl);
        assert_eq!(value(&lines[1])["quantity"], "7");
        let lines = t.quote("A", "SYN", 101.into(), 102.into(), 2, 0, &mut |_, _| {
            Some(1.into())
        });
        assert_eq!(lines.len(), 1);
        assert_eq!(value(&lines[0])["account"], "A");
        let lines = t.quote("B", "OTHER", 101.into(), 102.into(), 2, 0, &mut |_, _| {
            Some(1.into())
        });
        assert!(lines.is_empty());
    }
    #[test]
    fn authority_commit_reclassifies_window_positions_and_clears_pending_projection() {
        for full in [false, true] {
            let mut t = Tracker::default();
            t.apply("A", settings(full), vec![], 0, &mut no_pnl);
            let own = position("P", PositionSide::Long, "1", "200");
            let external = position("E", PositionSide::Long, "1", "100");
            t.position(own.clone(), true, 0, &mut no_pnl);
            t.position(external.clone(), false, 1, &mut no_pnl);
            t.quote("A", "SYN", Decimal::ONE, Decimal::ONE, 2, 2, &mut |_, _| {
                Some(Decimal::ONE)
            });
            t.quote("A", "SYN", Decimal::ONE, Decimal::ONE, 3, 3, &mut |_, _| {
                Some(Decimal::from(2))
            });
            let lines = t.apply(
                "A",
                settings(!full),
                vec![(own, true), (external.clone(), false)],
                3,
                &mut no_pnl,
            );
            assert_eq!(lines.len(), 2);
            assert_eq!(value(&lines[1]).get("virtual_id").is_some(), !full);
            assert_eq!(
                value(&lines[0])["position_ids"],
                if full {
                    serde_json::json!(["P"])
                } else {
                    serde_json::json!(["P", "E"])
                }
            );
            assert_eq!(t.member_virtual_id("A", "E").is_some(), !full);
            assert!(t.flush(WINDOW * 2).is_empty());
            let lines = t.position(external, false, 4, &mut no_pnl);
            assert_eq!(value(&lines[0]).get("virtual_id").is_some(), !full);
        }
    }

    #[test]
    fn late_owner_evidence_joins_the_position_under_own() {
        let mut t = Tracker::default();
        start(&mut t);
        let mut event = position("P", PositionSide::Long, "1", "100");
        if let EngineMessage::PositionEvent { owner, .. } = &mut event {
            *owner = tickbrew_proto::Owner::Unknown;
        }
        assert_eq!(t.position(event.clone(), false, 0, &mut no_pnl).len(), 1);
        if let EngineMessage::PositionEvent { owner, .. } = &mut event {
            *owner = tickbrew_proto::Owner::Tickbrew;
        }
        let lines = t.position(event, true, 1, &mut no_pnl);
        assert_eq!(lines.len(), 2);
        assert_eq!(value(&lines[0])["virtual_id"], "virtual-SYN");
        assert_eq!(value(&lines[1])["position_ids"], serde_json::json!(["P"]));
    }

    #[test]
    fn authority_replay_preserves_the_venue_price_at_the_last_event() {
        let mut t = Tracker::default();
        t.apply("A", settings(false), vec![], 0, &mut no_pnl);
        let mut event = position("E", PositionSide::Long, "1", "100");
        if let EngineMessage::PositionEvent {
            venue_avg_px_open, ..
        } = &mut event
        {
            *venue_avg_px_open = Some("101.123456789".into());
        }
        t.position(event.clone(), false, 1, &mut no_pnl);
        // A later venue-only price update is present in the cache snapshot, but has no position event.
        if let EngineMessage::PositionEvent {
            venue_avg_px_open, ..
        } = &mut event
        {
            *venue_avg_px_open = Some("102".into());
        }
        let lines = t.apply("A", settings(true), vec![(event, false)], 2, &mut no_pnl);
        assert_eq!(value(&lines[1])["venue_avg_px_open"], "101.123456789");
        assert_eq!(value(&lines[1])["avg_px_open"], "100");
    }

    #[test]
    fn authority_window_without_commit_keeps_old_membership() {
        for full in [false, true] {
            let mut t = Tracker::default();
            t.apply("A", settings(full), vec![], 0, &mut no_pnl);
            let external = position("E", PositionSide::Long, "1", "100");
            let lines = t.position(external.clone(), false, 1, &mut no_pnl);
            assert_eq!(lines.len(), if full { 2 } else { 1 });
            // A failed save never calls apply with the candidate.
            assert_eq!(t.member_virtual_id("A", "E").is_some(), full);
            assert_eq!(t.position(external, false, 2, &mut no_pnl).len(), 1);
        }
    }

    #[test]
    fn uncomputable_member_pnl_makes_the_sum_null() {
        let mut t = Tracker::default();
        start(&mut t);
        t.position(
            position("P", PositionSide::Long, "1", "100"),
            true,
            0,
            &mut no_pnl,
        );
        t.position(
            position("Q", PositionSide::Long, "1", "100"),
            true,
            0,
            &mut no_pnl,
        );
        let lines = t.quote("A", "SYN", 101.into(), 102.into(), 2, 0, &mut |_, _| {
            Some(1.into())
        });
        assert_eq!(value(&lines[0])["unrealized_pnl"], "2");
        let mut changed = position("Q", PositionSide::Long, "2", "100");
        if let EngineMessage::PositionEvent { ts_event, .. } = &mut changed {
            *ts_event = 3;
        }
        let lines = t.position(changed, true, 1, &mut |id, _| {
            if id == "P" { Some(1.into()) } else { None }
        });
        assert_eq!(value(&lines[1])["unrealized_pnl"], serde_json::Value::Null);
    }
    #[test]
    fn startup_events_receive_membership_without_replacing_the_restored_snapshot() {
        let mut t = Tracker::default();
        let mut event = position("P", PositionSide::Long, "1", "100");
        let snapshot = position("P", PositionSide::Long, "2", "150");
        let initial = t.apply(
            "A",
            settings(false),
            vec![(snapshot, true)],
            42,
            &mut no_pnl,
        );
        t.annotate(&mut event);
        assert_eq!(value(&event)["virtual_id"], "virtual-SYN");
        assert_eq!(value(&initial[0])["quantity"], "2");
        assert_eq!(value(&initial[0])["avg_px_open"], "150");
        assert!(
            t.apply("A", settings(false), vec![(event, true)], 43, &mut no_pnl)
                .is_empty()
        );
    }

    #[test]
    fn unchanged_position_emits_only_its_original_event() {
        let mut t = Tracker::default();
        start(&mut t);
        let mut p = position("P", PositionSide::Long, "1", "100");
        t.position(p.clone(), true, 0, &mut no_pnl);
        if let EngineMessage::PositionEvent { ts_event, .. } = &mut p {
            *ts_event = 2;
        }
        let lines = t.position(p, true, 1, &mut no_pnl);
        assert_eq!(lines.len(), 1);
        assert_eq!(value(&lines[0])["virtual_id"], "virtual-SYN");
    }
    #[test]
    fn repeated_old_close_never_joins_or_replaces_next_cycle() {
        let mut t = Tracker::default();
        start(&mut t);
        let mut old = position("P", PositionSide::Long, "1", "100");
        t.position(old.clone(), true, 0, &mut no_pnl);
        if let EngineMessage::PositionEvent {
            quantity,
            ts_closed,
            ts_event,
            ..
        } = &mut old
        {
            *quantity = "0".into();
            *ts_closed = Some(2);
            *ts_event = 2;
        }
        t.position(old.clone(), true, 0, &mut no_pnl);
        let mut next = position("P", PositionSide::Long, "1", "200");
        if let EngineMessage::PositionEvent { ts_opened, .. } = &mut next {
            *ts_opened = 3;
        }
        t.position(next.clone(), true, 0, &mut no_pnl);
        for closed in [false, true] {
            if closed {
                if let EngineMessage::PositionEvent {
                    quantity,
                    ts_closed,
                    ..
                } = &mut next
                {
                    *quantity = "0".into();
                    *ts_closed = Some(4);
                }
                t.position(next.clone(), true, 0, &mut no_pnl);
            }
            let lines = t.position(old.clone(), true, 0, &mut no_pnl);
            assert_eq!(
                lines.len(),
                1,
                "old close must not change the current cycle"
            );
            assert_eq!(value(&lines[0])["virtual_id"], "virtual-SYN");
            assert_eq!(t.open_members("A", "SYN").1, if closed { 0 } else { 1 });
        }
    }
    #[test]
    fn averages_preserve_single_member_and_round_weighted_prices() {
        let mut t = Tracker::default();
        start(&mut t);
        let lines = t.position(
            position("P", PositionSide::Long, "1", "100.1234567890"),
            true,
            0,
            &mut no_pnl,
        );
        assert_eq!(value(&lines[1])["avg_px_open"], "100.1234567890");
        let lines = t.position(
            position("Q", PositionSide::Long, "2", "100.123456790"),
            true,
            0,
            &mut no_pnl,
        );
        assert_eq!(value(&lines[1])["avg_px_open"], "100.12345679");
    }
}
