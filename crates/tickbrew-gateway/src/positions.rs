//! Position tracking. The book holds what the engine reported in `position_event` and nothing else: the
//! Gateway computes no position value. The only state it adds is `unknown`, for a position that was open when
//! the engine link was lost; a later engine event restores the engine's state (`docs/gateway-api-v1.md`).
//! With `position_mode = netting` an account also lists the engine's `virtual_position` records in place of
//! their members (`docs/netting-execution.md` § Gateway).

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Mutex,
};

use serde::Serialize;
use serde_json::{Value, json};
use tickbrew_proto::{
    EngineMessage, Owner, PositionEventKind, PositionSide, VirtualSides, VirtualState,
};

use crate::{module::Hub, orders::UnknownReason};

/// `open` or `closed` from the engine; `unknown` from the Gateway when the link was lost while it was open.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PositionState {
    Open,
    Closed,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Position {
    pub position_id: String,
    /// The canonical name of the position's account (`adapter:/...`); the key the book files positions under.
    #[serde(rename = "path")]
    pub account: String,
    pub symbol: String,
    pub state: PositionState,
    pub owner: Owner,
    pub venue_avg_px_open: Option<String>,
    pub side: PositionSide,
    pub quantity: String,
    pub avg_px_open: String,
    pub avg_px_close: Option<String>,
    pub realized_pnl: String,
    pub currency: String,
    pub ts_opened: u64,
    pub ts_closed: Option<u64>,
    pub ts_event: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unknown_reason: Option<UnknownReason>,
}

/// `open`, `mixed` or `closed` from the engine; `unknown` from the Gateway when the link was lost before it
/// closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VirtualRecordState {
    Open,
    Mixed,
    Closed,
    Unknown,
}

/// One cycle of a virtual position, as the engine's last `virtual_position` line reported it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct VirtualRecord {
    /// The `virtual_id`, which names the record wherever a `position_id` does.
    #[serde(rename = "position_id")]
    pub virtual_id: String,
    #[serde(rename = "path")]
    pub account: String,
    pub symbol: String,
    pub state: VirtualRecordState,
    pub side: PositionSide,
    pub quantity: String,
    pub avg_px_open: Option<String>,
    pub realized_pnl: String,
    pub unrealized_pnl: Option<String>,
    pub currency: String,
    pub position_ids: Vec<String>,
    pub owners: BTreeMap<String, Owner>,
    pub unknown: bool,
    pub ts_opened: u64,
    pub ts_closed: Option<u64>,
    pub ts_event: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sides: Option<VirtualSides>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unknown_reason: Option<UnknownReason>,
}

impl VirtualRecord {
    fn body(&self) -> Value {
        let mut body = json!(self);
        body["virtual"] = json!(true);
        body
    }
}

/// A real position as a netting account lists it.
fn real_body(position: &Position) -> Value {
    let mut body = json!(position);
    body["virtual"] = json!(false);
    body
}

#[derive(Default, Clone)]
struct CycleMeta {
    run_id: Option<String>,
    /// Whether an absence in the same run was already logged once.
    logged_absent: bool,
    /// Set at `replay_done` on a new cTrader run; dropped once the account link is `current` and connected.
    drop_on_current: bool,
}

struct PositionEntry {
    position: Position,
    /// The `virtual_id` of this position cycle, from its latest event.
    member: Option<String>,
    meta: CycleMeta,
}

struct VirtualEntry {
    record: VirtualRecord,
    meta: CycleMeta,
}

#[derive(Default)]
struct ReplayState {
    seen_positions: HashSet<(String, String, u64)>,
    seen_virtuals: HashSet<(String, String, u64)>,
}

#[derive(Default)]
struct Inner {
    /// One record per position cycle, in the order each cycle was first seen.
    positions: Vec<PositionEntry>,
    /// `(account, position_id, ts_opened)` to the record's place in `positions`.
    index: HashMap<(String, String, u64), usize>,
    virtuals: Vec<VirtualEntry>,
    /// The engine account ids whose `position_mode` is `netting`: the name of an account may change.
    netting: HashSet<String>,
    /// The engine account id of each canonical name the accounts have had.
    wire_ids: HashMap<String, String>,
    current_run_id: Option<String>,
    replay: Option<ReplayState>,
}

impl Inner {
    fn rebuild_index(&mut self) {
        self.index.clear();
        for (at, entry) in self.positions.iter().enumerate() {
            let p = &entry.position;
            self.index
                .insert((p.account.clone(), p.position_id.clone(), p.ts_opened), at);
        }
    }

    /// Whether the account of this canonical name has `position_mode = netting`.
    fn is_netting(&self, account: &str) -> bool {
        self.wire_ids
            .get(account)
            .is_some_and(|wire| self.netting.contains(wire))
    }

    /// Whether a netting account lists the real position at `at`: it belongs to no virtual position.
    fn apart(&self, at: usize) -> bool {
        let entry = &self.positions[at];
        let position = &entry.position;
        entry.member.is_none()
            && !self.virtuals.iter().any(|v| {
                v.record.account == position.account
                    && v.record.position_ids.contains(&position.position_id)
            })
    }

    fn apart_of(&self, account: &str) -> Vec<usize> {
        (0..self.positions.len())
            .filter(|&at| self.positions[at].position.account == account && self.apart(at))
            .collect()
    }

    /// What `<account>/positions` lists: phase 1 records, or with `netting` the virtual records and the
    /// positions apart from them, in opening order.
    fn list(&self, account: &str) -> Vec<Value> {
        if !self.is_netting(account) {
            return self.real(account).map(|p| json!(p)).collect();
        }
        let mut list: Vec<(u64, Value)> = self
            .virtuals
            .iter()
            .filter(|v| v.record.account == account)
            .map(|v| (v.record.ts_opened, v.record.body()))
            .chain(self.apart_of(account).into_iter().map(|at| {
                let position = &self.positions[at].position;
                (position.ts_opened, real_body(position))
            }))
            .collect();
        list.sort_by_key(|(ts_opened, _)| *ts_opened);
        list.into_iter().map(|(_, body)| body).collect()
    }

    fn real<'a>(&'a self, account: &'a str) -> impl Iterator<Item = &'a Position> {
        self.positions
            .iter()
            .map(|e| &e.position)
            .filter(move |p| p.account == account)
    }
}

pub struct PositionBook {
    inner: Mutex<Inner>,
    hub: Hub,
}

fn topic(account: &str) -> String {
    format!("positions:{account}")
}

fn raw_topic(account: &str) -> String {
    format!("raw_positions:{account}")
}

fn update_message(position: impl Serialize) -> Value {
    json!({"type": "position_update", "position": position})
}

impl PositionBook {
    pub fn new(hub: Hub) -> Self {
        Self {
            inner: Mutex::new(Inner::default()),
            hub,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The real positions of `account` in opening order, open and closed: `<account>/raw_positions`.
    pub fn positions_of(&self, account: &str) -> Vec<Position> {
        self.lock().real(account).cloned().collect()
    }

    /// What `<account>/positions` lists.
    pub fn list_of(&self, account: &str) -> Vec<Value> {
        self.lock().list(account)
    }

    pub fn is_netting(&self, account: &str) -> bool {
        self.lock().is_netting(account)
    }

    /// The latest cycle of this virtual position.
    pub fn virtual_of_account(&self, account: &str, virtual_id: &str) -> Option<VirtualRecord> {
        self.lock()
            .virtuals
            .iter()
            .map(|v| &v.record)
            .filter(|v| v.account == account && v.virtual_id == virtual_id)
            .max_by_key(|v| v.ts_opened)
            .cloned()
    }

    /// The latest cycle of this position id in the account. Netting accounts reuse ids when reopened.
    pub fn position_of_account(&self, account: &str, position_id: &str) -> Option<Position> {
        self.lock()
            .positions
            .iter()
            .map(|e| &e.position)
            .filter(|p| p.account == account && p.position_id == position_id)
            .max_by_key(|p| p.ts_opened)
            .cloned()
    }

    /// Subscribes and snapshots under one lock so no update is lost or duplicated between them.
    pub fn snapshot_and_subscribe(
        &self,
        account: &str,
    ) -> (
        Vec<Value>,
        tokio::sync::broadcast::Receiver<std::sync::Arc<Value>>,
    ) {
        let inner = self.lock();
        let rx = self.hub.subscribe(&topic(account));
        (inner.list(account), rx)
    }

    /// As [`PositionBook::snapshot_and_subscribe`], for the real positions.
    pub fn snapshot_and_subscribe_raw(
        &self,
        account: &str,
    ) -> (
        Vec<Position>,
        tokio::sync::broadcast::Receiver<std::sync::Arc<Value>>,
    ) {
        let inner = self.lock();
        let rx = self.hub.subscribe(&raw_topic(account));
        (inner.real(account).cloned().collect(), rx)
    }

    fn publish_snapshot(&self, inner: &Inner, account: &str) {
        self.hub.publish(
            &topic(account),
            json!({"type": "snapshot", "positions": inner.list(account)}),
        );
    }

    fn publish_raw_snapshot(&self, inner: &Inner, account: &str) {
        let raw: Vec<Position> = inner.real(account).cloned().collect();
        self.hub.publish(
            &raw_topic(account),
            json!({"type": "snapshot", "positions": raw}),
        );
    }

    /// Starts tracking replay on a connection with `run_id`.
    pub(crate) fn begin_replay(&self, run_id: String) {
        let mut inner = self.lock();
        inner.current_run_id = Some(run_id);
        inner.replay = Some(ReplayState::default());
    }

    /// Settles positions and virtual positions absent from the replay at `replay_done`:
    /// - same `run_id`: stays `unknown` and is logged once;
    /// - new `run_id`, simulated: leaves the list after a last `unknown` update with `engine_restarted`;
    /// - new `run_id`, cTrader: stays `unknown` until [`PositionBook::account_link_current`].
    pub(crate) fn finish_replay(&self, is_simulated: impl Fn(&str) -> bool) {
        let mut inner = self.lock();
        let Some(replay) = inner.replay.take() else {
            return;
        };
        let current_run = inner.current_run_id.clone();
        let mut remove_pos = Vec::new();
        let mut affected_raw: HashSet<String> = HashSet::new();
        let mut affected_list: HashSet<String> = HashSet::new();

        for at in 0..inner.positions.len() {
            if inner.positions[at].position.state != PositionState::Unknown {
                continue;
            }
            let key = (
                inner.positions[at].position.account.clone(),
                inner.positions[at].position.position_id.clone(),
                inner.positions[at].position.ts_opened,
            );
            if replay.seen_positions.contains(&key) {
                continue;
            }
            let same_run = current_run.is_some() && inner.positions[at].meta.run_id == current_run;
            if same_run {
                if !inner.positions[at].meta.logged_absent {
                    inner.positions[at].meta.logged_absent = true;
                    eprintln!(
                        "tickbrew: WARN: position {} on {} was not in the replay of the same engine run; keeping unknown",
                        inner.positions[at].position.position_id,
                        inner.positions[at].position.account
                    );
                }
            } else if is_simulated(&inner.positions[at].position.account) {
                let apart = inner.apart(at);
                let netting = inner.is_netting(&inner.positions[at].position.account);
                inner.positions[at].position.unknown_reason = Some(UnknownReason::EngineRestarted);
                let pos = inner.positions[at].position.clone();
                self.hub
                    .publish(&raw_topic(&pos.account), update_message(&pos));
                affected_raw.insert(pos.account.clone());
                if !netting {
                    self.hub.publish(&topic(&pos.account), update_message(&pos));
                    affected_list.insert(pos.account.clone());
                } else if apart {
                    self.hub
                        .publish(&topic(&pos.account), update_message(real_body(&pos)));
                    affected_list.insert(pos.account.clone());
                }
                remove_pos.push(at);
            } else {
                inner.positions[at].meta.drop_on_current = true;
            }
        }

        let mut remove_virt = Vec::new();
        for at in 0..inner.virtuals.len() {
            if inner.virtuals[at].record.state != VirtualRecordState::Unknown {
                continue;
            }
            let key = (
                inner.virtuals[at].record.account.clone(),
                inner.virtuals[at].record.virtual_id.clone(),
                inner.virtuals[at].record.ts_opened,
            );
            if replay.seen_virtuals.contains(&key) {
                continue;
            }
            let same_run = current_run.is_some() && inner.virtuals[at].meta.run_id == current_run;
            if same_run {
                if !inner.virtuals[at].meta.logged_absent {
                    inner.virtuals[at].meta.logged_absent = true;
                    eprintln!(
                        "tickbrew: WARN: virtual position {} on {} was not in the replay of the same engine run; keeping unknown",
                        inner.virtuals[at].record.virtual_id, inner.virtuals[at].record.account
                    );
                }
            } else if is_simulated(&inner.virtuals[at].record.account) {
                inner.virtuals[at].record.unknown_reason = Some(UnknownReason::EngineRestarted);
                let rec = inner.virtuals[at].record.clone();
                if inner.is_netting(&rec.account) {
                    self.hub
                        .publish(&topic(&rec.account), update_message(rec.body()));
                    affected_list.insert(rec.account.clone());
                }
                remove_virt.push(at);
            } else {
                inner.virtuals[at].meta.drop_on_current = true;
            }
        }

        if !remove_pos.is_empty() {
            for at in remove_pos.into_iter().rev() {
                inner.positions.remove(at);
            }
            inner.rebuild_index();
        }
        if !remove_virt.is_empty() {
            for at in remove_virt.into_iter().rev() {
                inner.virtuals.remove(at);
            }
        }
        for account in affected_raw {
            self.publish_raw_snapshot(&inner, &account);
        }
        for account in affected_list {
            self.publish_snapshot(&inner, &account);
        }
    }

    /// Removes cTrader positions and virtual positions waiting for `account`'s link to become
    /// `current` and connected after a new-run reconnect.
    pub(crate) fn account_link_current(&self, account: &str) {
        let mut inner = self.lock();
        let netting = inner.is_netting(account);
        let mut remove_pos = Vec::new();
        let mut changed_raw = false;
        let mut changed_list = false;
        for at in 0..inner.positions.len() {
            let entry = &inner.positions[at];
            if entry.position.account == account
                && entry.position.state == PositionState::Unknown
                && entry.meta.drop_on_current
            {
                changed_raw = true;
                if !netting || inner.apart(at) {
                    changed_list = true;
                }
                remove_pos.push(at);
            }
        }
        let mut remove_virt = Vec::new();
        for (at, entry) in inner.virtuals.iter().enumerate() {
            if entry.record.account == account
                && entry.record.state == VirtualRecordState::Unknown
                && entry.meta.drop_on_current
            {
                if netting {
                    changed_list = true;
                }
                remove_virt.push(at);
            }
        }
        if !remove_pos.is_empty() {
            for at in remove_pos.into_iter().rev() {
                inner.positions.remove(at);
            }
            inner.rebuild_index();
        }
        if !remove_virt.is_empty() {
            for at in remove_virt.into_iter().rev() {
                inner.virtuals.remove(at);
            }
        }
        if changed_raw {
            self.publish_raw_snapshot(&inner, account);
        }
        if changed_list {
            self.publish_snapshot(&inner, account);
        }
    }

    /// Applies the account's `position_mode`. `raw` discards the virtual records that are not closed and
    /// forgets the membership of their positions; a change of mode sends watchers a new snapshot.
    pub fn set_netting(&self, account: &str, wire_id: &str, netting: bool) {
        let mut inner = self.lock();
        let inner = &mut *inner;
        inner
            .wire_ids
            .insert(account.to_owned(), wire_id.to_owned());
        let changed = if netting {
            inner.netting.insert(wire_id.to_owned())
        } else {
            // Under this name and any earlier one.
            let same = |name: &String| inner.wire_ids.get(name).is_some_and(|w| w == wire_id);
            inner.virtuals.retain(|v| {
                !same(&v.record.account) || v.record.state == VirtualRecordState::Closed
            });
            for entry in &mut inner.positions {
                if same(&entry.position.account) {
                    entry.member = None;
                }
            }
            inner.netting.remove(wire_id)
        };
        if changed {
            self.publish_snapshot(inner, account);
        }
    }

    /// The engine account `wire_id` goes by the canonical name `account`, from its announcement on.
    pub fn name_account(&self, account: &str, wire_id: &str) {
        self.lock()
            .wire_ids
            .insert(account.to_owned(), wire_id.to_owned());
    }

    /// Maps a `virtual_position`: one record per `(virtual_id, ts_opened)`. An open cycle replaces any other
    /// unclosed one of its id, which the engine no longer has; a closed cycle replaces the older unclosed ones.
    /// The real positions it lists are its members from then on.
    pub fn apply_virtual(&self, msg: &EngineMessage) {
        let EngineMessage::VirtualPosition {
            account,
            symbol,
            virtual_id,
            state,
            side,
            quantity,
            avg_px_open,
            realized_pnl,
            unrealized_pnl,
            currency,
            position_ids,
            unknown,
            ts_opened,
            ts_closed,
            ts_event,
            sides,
        } = msg
        else {
            return;
        };
        let mut inner = self.lock();
        if let Some(replay) = inner.replay.as_mut() {
            replay
                .seen_virtuals
                .insert((account.clone(), virtual_id.clone(), *ts_opened));
        }
        let owners = position_ids
            .iter()
            .map(|id| {
                let owner = inner
                    .real(account)
                    .filter(|p| p.position_id == *id)
                    .max_by_key(|p| p.ts_opened)
                    .map_or(Owner::Unknown, |p| p.owner);
                (id.clone(), owner)
            })
            .collect();
        let record = VirtualRecord {
            virtual_id: virtual_id.clone(),
            account: account.clone(),
            symbol: symbol.clone(),
            state: match state {
                VirtualState::Open => VirtualRecordState::Open,
                VirtualState::Mixed => VirtualRecordState::Mixed,
                VirtualState::Closed => VirtualRecordState::Closed,
            },
            side: *side,
            quantity: quantity.clone(),
            avg_px_open: avg_px_open.clone(),
            realized_pnl: realized_pnl.clone(),
            unrealized_pnl: unrealized_pnl.clone(),
            currency: currency.clone(),
            position_ids: position_ids.clone(),
            owners,
            unknown: *unknown,
            ts_opened: *ts_opened,
            ts_closed: *ts_closed,
            ts_event: *ts_event,
            sides: sides.clone(),
            unknown_reason: None,
        };
        let meta = CycleMeta {
            run_id: inner.current_run_id.clone(),
            logged_absent: false,
            drop_on_current: false,
        };
        if let Some(existing) = inner.virtuals.iter_mut().find(|v| v.record == record) {
            existing.meta = meta;
            return;
        }
        let listed = inner.apart_of(account);
        let before = inner.virtuals.len();
        inner.virtuals.retain(|v| {
            v.record.account != record.account
                || v.record.virtual_id != record.virtual_id
                || v.record.ts_opened == record.ts_opened
                || v.record.state == VirtualRecordState::Closed
                || (record.state == VirtualRecordState::Closed
                    && v.record.ts_opened > record.ts_opened)
        });
        for entry in &mut inner.positions {
            if entry.position.account == record.account
                && record.position_ids.contains(&entry.position.position_id)
            {
                entry.member = Some(record.virtual_id.clone());
            }
        }
        let replaced = inner.virtuals.len() != before;
        match inner.virtuals.iter().position(|v| {
            v.record.account == record.account
                && v.record.virtual_id == record.virtual_id
                && v.record.ts_opened == record.ts_opened
        }) {
            Some(at) => {
                inner.virtuals[at] = VirtualEntry {
                    record: record.clone(),
                    meta,
                };
            }
            None => inner.virtuals.push(VirtualEntry {
                record: record.clone(),
                meta,
            }),
        }
        if !inner.is_netting(account) {
            return;
        }
        // A record that leaves the list has no update message: only a snapshot takes it away.
        if replaced || listed.iter().any(|&at| !inner.apart(at)) {
            self.publish_snapshot(&inner, account);
        } else {
            self.hub
                .publish(&topic(account), update_message(record.body()));
        }
    }

    /// Maps a `position_event`. A cycle is one `(position_id, ts_opened)`: `opened` starts a record, `changed`
    /// and `closed` update the record of their cycle (creating it when the Gateway never saw `opened`), so a
    /// netting position that closes and opens again, or flips, gives two records. The record takes the engine's
    /// values and state, whatever it was before (including `unknown`). An event that changes nothing is not
    /// published.
    pub fn apply_engine(&self, msg: &EngineMessage) {
        let EngineMessage::PositionEvent {
            virtual_id,
            event,
            account,
            symbol,
            position_id,
            owner,
            venue_avg_px_open,
            side,
            quantity,
            avg_px_open,
            avg_px_close,
            realized_pnl,
            currency,
            ts_opened,
            ts_closed,
            ts_event,
            ..
        } = msg
        else {
            return;
        };
        let position = Position {
            position_id: position_id.clone(),
            account: account.clone(),
            symbol: symbol.clone(),
            owner: *owner,
            venue_avg_px_open: if *event == PositionEventKind::Closed {
                None
            } else {
                venue_avg_px_open.clone()
            },
            state: match event {
                PositionEventKind::Opened | PositionEventKind::Changed => PositionState::Open,
                PositionEventKind::Closed => PositionState::Closed,
            },
            side: *side,
            quantity: quantity.clone(),
            avg_px_open: avg_px_open.clone(),
            avg_px_close: avg_px_close.clone(),
            realized_pnl: realized_pnl.clone(),
            currency: currency.clone(),
            ts_opened: *ts_opened,
            ts_closed: *ts_closed,
            ts_event: *ts_event,
            unknown_reason: None,
        };
        let mut inner = self.lock();
        let key = (account.clone(), position_id.clone(), *ts_opened);
        if let Some(replay) = inner.replay.as_mut() {
            replay.seen_positions.insert(key.clone());
        }
        let found = inner.index.get(&key).copied();
        let was_listed = found.is_some_and(|at| inner.apart(at));
        let changed = found.is_none_or(|at| inner.positions[at].position != position);
        let meta = CycleMeta {
            run_id: inner.current_run_id.clone(),
            logged_absent: false,
            drop_on_current: false,
        };
        let at = match found {
            Some(at) => {
                inner.positions[at].position = position.clone();
                inner.positions[at].member = virtual_id.clone();
                inner.positions[at].meta = meta;
                at
            }
            None => {
                let at = inner.positions.len();
                inner.positions.push(PositionEntry {
                    position: position.clone(),
                    member: virtual_id.clone(),
                    meta,
                });
                inner.index.insert(key, at);
                at
            }
        };
        if changed {
            self.hub
                .publish(&raw_topic(&position.account), update_message(&position));
        }
        let netting = inner.is_netting(&position.account);
        for entry in &mut inner.virtuals {
            let record = &mut entry.record;
            if record.account == position.account
                && record.position_ids.contains(&position.position_id)
                && record.owners.get(&position.position_id) != Some(owner)
            {
                record.owners.insert(position.position_id.clone(), *owner);
                if netting {
                    self.hub
                        .publish(&topic(&record.account), update_message(record.body()));
                }
            }
        }
        if !inner.is_netting(&position.account) {
            if changed {
                self.hub
                    .publish(&topic(&position.account), update_message(&position));
            }
        } else if inner.apart(at) {
            if changed || !was_listed {
                self.hub.publish(
                    &topic(&position.account),
                    update_message(real_body(&position)),
                );
            }
        } else if was_listed {
            self.publish_snapshot(&inner, &position.account);
        }
    }

    /// The engine connection closed: every open position, real or virtual, becomes unknown, with the values the
    /// engine last reported. Closed ones stay closed.
    pub fn link_lost(&self) {
        let mut inner = self.lock();
        inner.replay = None;
        for at in 0..inner.positions.len() {
            inner.positions[at].meta.drop_on_current = false;
            if inner.positions[at].position.state != PositionState::Open {
                continue;
            }
            inner.positions[at].position.state = PositionState::Unknown;
            inner.positions[at].position.unknown_reason = Some(UnknownReason::EngineLinkLost);
            let position = &inner.positions[at].position;
            let topic = topic(&position.account);
            self.hub
                .publish(&raw_topic(&position.account), update_message(position));
            if !inner.is_netting(&position.account) {
                self.hub.publish(&topic, update_message(position));
            } else if inner.apart(at) {
                self.hub
                    .publish(&topic, update_message(real_body(position)));
            }
        }
        for at in 0..inner.virtuals.len() {
            inner.virtuals[at].meta.drop_on_current = false;
            if !matches!(
                inner.virtuals[at].record.state,
                VirtualRecordState::Open | VirtualRecordState::Mixed
            ) {
                continue;
            }
            inner.virtuals[at].record.state = VirtualRecordState::Unknown;
            inner.virtuals[at].record.unknown_reason = Some(UnknownReason::EngineLinkLost);
            let record = &inner.virtuals[at].record;
            if inner.is_netting(&record.account) {
                self.hub
                    .publish(&topic(&record.account), update_message(record.body()));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(kind: PositionEventKind, id: &str, quantity: &str) -> EngineMessage {
        event_at(kind, id, quantity, 10)
    }

    fn event_at(
        kind: PositionEventKind,
        id: &str,
        quantity: &str,
        ts_opened: u64,
    ) -> EngineMessage {
        let closed = kind == PositionEventKind::Closed;
        EngineMessage::PositionEvent {
            virtual_id: None,
            event: kind,
            account: "SIM-001".into(),
            symbol: "SYN".into(),
            position_id: id.into(),
            owner: tickbrew_proto::Owner::Tickbrew,
            side: if closed {
                PositionSide::Flat
            } else {
                PositionSide::Long
            },
            quantity: quantity.into(),
            avg_px_open: "99.75".into(),
            venue_avg_px_open: None,
            avg_px_close: closed.then(|| "100.00".to_owned()),
            realized_pnl: "0.00".into(),
            currency: "USD".into(),
            ts_opened,
            ts_closed: closed.then_some(30),
            ts_event: 20,
            ts_init: 20,
        }
    }

    #[test]
    fn authority_commit_projection_before_replay_keeps_watchers_consistent() {
        // Exercise the old order too: full -> own loses E, own -> full briefly loses E.
        for full in [true, false] {
            for replay_first in [true, false] {
                for with_owned in [true, false] {
                    let book = PositionBook::new(Hub::default());
                    book.set_netting("SIM-001", "SIM-001", true);
                    let projection = |joined: bool| {
                        let mut ids = Vec::new();
                        if with_owned {
                            ids.push("P".to_owned());
                        }
                        if joined {
                            ids.push("E".to_owned());
                        }
                        let closed = ids.is_empty();
                        serde_json::from_value::<EngineMessage>(json!({
                            "type": "virtual_position", "account": "SIM-001", "symbol": "SYN",
                            "virtual_id": "virtual-SYN",
                            "state": if closed { "closed" } else { "open" },
                            "side": if closed { "flat" } else { "long" },
                            "quantity": ids.len().to_string(),
                            "avg_px_open": if closed { Value::Null } else { json!("99.75") },
                            "realized_pnl": "0.00", "unrealized_pnl": null, "currency": "USD",
                            "position_ids": ids, "unknown": false, "ts_opened": 10,
                            "ts_closed": if closed { json!(20) } else { Value::Null },
                            "ts_event": 20, "sides": null
                        }))
                        .unwrap()
                    };
                    let mut external = event(PositionEventKind::Opened, "E", "1");
                    if let EngineMessage::PositionEvent {
                        virtual_id, owner, ..
                    } = &mut external
                    {
                        *virtual_id = full.then(|| "virtual-SYN".into());
                        *owner = tickbrew_proto::Owner::External;
                    }
                    if with_owned {
                        let mut own = event(PositionEventKind::Opened, "P", "1");
                        if let EngineMessage::PositionEvent { virtual_id, .. } = &mut own {
                            *virtual_id = Some("virtual-SYN".into());
                        }
                        book.apply_engine(&own);
                    }
                    book.apply_engine(&external);
                    book.apply_virtual(&projection(full));
                    let (mut watched, mut rx) = book.snapshot_and_subscribe("SIM-001");
                    let (raw_before, mut raw_rx) = book.snapshot_and_subscribe_raw("SIM-001");
                    if let EngineMessage::PositionEvent { virtual_id, .. } = &mut external {
                        *virtual_id = (!full).then(|| "virtual-SYN".into());
                    }
                    let projected = projection(!full);
                    let lines = if replay_first {
                        [&external, &projected]
                    } else {
                        [&projected, &external]
                    };
                    let mut missing = false;
                    let mut messages = 0;
                    for line in lines {
                        book.apply_engine(line);
                        book.apply_virtual(line);
                        while let Ok(update) = rx.try_recv() {
                            messages += 1;
                            match update["type"].as_str().unwrap() {
                                "snapshot" => {
                                    watched = update["positions"].as_array().unwrap().clone()
                                }
                                "position_update" => {
                                    let row = update["position"].clone();
                                    if let Some(old) = watched.iter_mut().find(|p| {
                                        p["position_id"] == row["position_id"]
                                            && p["ts_opened"] == row["ts_opened"]
                                    }) {
                                        *old = row;
                                    } else {
                                        watched.push(row);
                                    }
                                }
                                other => panic!("unexpected watcher event: {other}"),
                            }
                            missing |= !watched.iter().any(|p| {
                                p["position_id"] == "E"
                                    || p["position_ids"]
                                        .as_array()
                                        .is_some_and(|ids| ids.contains(&json!("E")))
                            });
                        }
                    }
                    assert_eq!(watched == book.list_of("SIM-001"), !(replay_first && full));
                    assert_eq!(missing, full || replay_first);
                    assert_eq!(messages, if full != replay_first { 2 } else { 1 });
                    assert_eq!(book.positions_of("SIM-001"), raw_before);
                    assert!(raw_rx.try_recv().is_err());
                }
            }
        }
    }

    #[test]
    fn ownership_and_venue_price_reach_snapshots_and_watches() {
        for netting in [false, true] {
            let book = PositionBook::new(Hub::default());
            book.set_netting("SIM-001", "SIM-001", netting);
            let (_, mut rx) = book.snapshot_and_subscribe("SIM-001");
            let (_, mut raw_rx) = book.snapshot_and_subscribe_raw("SIM-001");
            let mut msg = event(PositionEventKind::Opened, "P", "1");
            if let EngineMessage::PositionEvent {
                owner,
                venue_avg_px_open,
                ..
            } = &mut msg
            {
                *owner = tickbrew_proto::Owner::Unknown;
                *venue_avg_px_open = Some("101.25".into());
            }
            for owner in ["unknown", "tickbrew"] {
                if let EngineMessage::PositionEvent { owner: value, .. } = &mut msg {
                    *value = if owner == "unknown" {
                        tickbrew_proto::Owner::Unknown
                    } else {
                        tickbrew_proto::Owner::Tickbrew
                    };
                }
                book.apply_engine(&msg);
                let raw = raw_rx.try_recv().unwrap()["position"].clone();
                let row = rx.try_recv().unwrap()["position"].clone();
                assert_eq!(row["owner"], owner);
                assert_eq!(row["venue_avg_px_open"], "101.25");
                assert!(row.get("venue_avg_px_open").is_some());
                assert_eq!(
                    serde_json::to_value(book.positions_of("SIM-001")).unwrap()[0],
                    raw
                );
                assert_eq!(book.list_of("SIM-001"), [row]);
            }
            let mut no_venue = msg.clone();
            if let EngineMessage::PositionEvent {
                venue_avg_px_open, ..
            } = &mut no_venue
            {
                *venue_avg_px_open = None;
            }
            book.apply_engine(&no_venue);
            for row in [rx.try_recv().unwrap(), raw_rx.try_recv().unwrap()] {
                assert_eq!(row["position"].get("venue_avg_px_open"), Some(&Value::Null));
            }
            let mut closed = event(PositionEventKind::Closed, "P", "0");
            if let EngineMessage::PositionEvent {
                venue_avg_px_open, ..
            } = &mut closed
            {
                *venue_avg_px_open = Some("101.25".into());
            }
            book.apply_engine(&closed);
            for row in [rx.try_recv().unwrap(), raw_rx.try_recv().unwrap()] {
                assert_eq!(row["position"]["owner"], "tickbrew");
                assert_eq!(row["position"]["venue_avg_px_open"], Value::Null);
            }
            assert!(rx.try_recv().is_err());
            assert!(raw_rx.try_recv().is_err());
        }
    }

    #[test]
    fn a_future_owner_cannot_be_interpreted_as_tickbrew() {
        let mut wire = serde_json::to_value(event(PositionEventKind::Opened, "P", "1")).unwrap();
        wire["owner"] = json!("future_owner");
        assert!(serde_json::from_value::<EngineMessage>(wire).is_err());
    }

    #[test]
    fn virtual_owners_update_when_member_evidence_arrives() {
        let book = PositionBook::new(Hub::default());
        book.set_netting("SIM-001", "SIM-001", true);
        let projection = serde_json::from_value::<EngineMessage>(json!({
            "type":"virtual_position", "account":"SIM-001", "symbol":"SYN",
            "virtual_id":"virtual-SYN", "state":"open", "side":"long", "quantity":"2",
            "avg_px_open":"99.75", "realized_pnl":"0", "unrealized_pnl":null,
            "currency":"USD", "position_ids":["P", "unseen"], "unknown":false,
            "ts_opened":10, "ts_closed":null, "ts_event":20, "sides":null
        }))
        .unwrap();
        book.apply_virtual(&projection);
        assert_eq!(
            book.list_of("SIM-001")[0]["owners"],
            json!({"P":"unknown", "unseen":"unknown"})
        );
        let (_, mut rx) = book.snapshot_and_subscribe("SIM-001");
        for owner in [
            tickbrew_proto::Owner::Unknown,
            tickbrew_proto::Owner::External,
            tickbrew_proto::Owner::Tickbrew,
        ] {
            let mut msg = event(PositionEventKind::Changed, "P", "1");
            if let EngineMessage::PositionEvent {
                owner: value,
                virtual_id,
                ..
            } = &mut msg
            {
                *value = owner;
                *virtual_id = Some("virtual-SYN".into());
            }
            book.apply_engine(&msg);
            let expected = json!({"P":owner, "unseen":"unknown"});
            assert_eq!(book.list_of("SIM-001")[0]["owners"], expected);
            if owner != tickbrew_proto::Owner::Unknown {
                assert_eq!(rx.try_recv().unwrap()["position"]["owners"], expected);
            }
            assert!(rx.try_recv().is_err());
        }
        book.apply_virtual(&projection);
        assert!(rx.try_recv().is_err());
    }

    fn states(book: &PositionBook) -> Vec<(String, PositionState)> {
        book.positions_of("SIM-001")
            .into_iter()
            .map(|p| (p.position_id, p.state))
            .collect()
    }

    #[test]
    fn changed_and_closed_update_their_own_record_and_the_opening_order_is_kept() {
        let book = PositionBook::new(Hub::default());
        for (kind, id, qty) in [
            (PositionEventKind::Opened, "P-1", "4"),
            (PositionEventKind::Opened, "P-2", "1"),
            (PositionEventKind::Changed, "P-1", "6"),
            (PositionEventKind::Closed, "P-1", "0"),
        ] {
            book.apply_engine(&event(kind, id, qty));
        }
        assert_eq!(
            states(&book),
            [
                ("P-1".to_owned(), PositionState::Closed),
                ("P-2".to_owned(), PositionState::Open)
            ]
        );
        assert_eq!(book.positions_of("SIM-001")[0].quantity, "0");
        assert!(book.positions_of("SIM-002").is_empty());
    }

    fn summary(book: &PositionBook) -> Vec<(String, u64, PositionState, String)> {
        book.positions_of("SIM-001")
            .into_iter()
            .map(|p| (p.position_id, p.ts_opened, p.state, p.quantity))
            .collect()
    }

    #[test]
    fn a_netting_position_that_closes_and_opens_again_gives_two_records() {
        // NautilusTrader netting keeps one position_id per instrument: one record per cycle.
        let book = PositionBook::new(Hub::default());
        let (_, mut rx) = book.snapshot_and_subscribe("SIM-001");
        book.apply_engine(&event_at(PositionEventKind::Opened, "P-1", "4", 10));
        book.apply_engine(&event_at(PositionEventKind::Closed, "P-1", "0", 10));
        book.apply_engine(&event_at(PositionEventKind::Opened, "P-1", "2", 50));
        book.apply_engine(&event_at(PositionEventKind::Changed, "P-1", "3", 50));
        assert_eq!(
            summary(&book),
            [
                ("P-1".to_owned(), 10, PositionState::Closed, "0".to_owned()),
                ("P-1".to_owned(), 50, PositionState::Open, "3".to_owned()),
            ]
        );
        let list = book.positions_of("SIM-001");
        assert_eq!(list[0].ts_closed, Some(30));
        assert_eq!(list[1].ts_closed, None);
        // Each event published the whole record of its own cycle.
        let ts: Vec<u64> = (0..4)
            .map(|_| {
                rx.try_recv().unwrap()["position"]["ts_opened"]
                    .as_u64()
                    .unwrap()
            })
            .collect();
        assert_eq!(ts, [10, 10, 50, 50]);
        assert!(rx.try_recv().is_err());
        // A previously unseen older cycle must not become the target of a close.
        book.apply_engine(&event_at(PositionEventKind::Closed, "P-1", "0", 5));
        assert_eq!(
            book.position_of_account("SIM-001", "P-1"),
            Some(list[1].clone())
        );
        assert!(book.position_of_account("SIM-002", "P-1").is_none());
        assert!(book.position_of_account("SIM-001", "p-1").is_none());
    }

    #[test]
    fn a_flip_gives_two_records_on_the_same_id() {
        let book = PositionBook::new(Hub::default());
        book.apply_engine(&event_at(PositionEventKind::Opened, "P-1", "4", 10));
        book.apply_engine(&event_at(PositionEventKind::Closed, "P-1", "0", 10));
        book.apply_engine(&event_at(PositionEventKind::Opened, "P-1", "4", 30));
        assert_eq!(
            summary(&book),
            [
                ("P-1".to_owned(), 10, PositionState::Closed, "0".to_owned()),
                ("P-1".to_owned(), 30, PositionState::Open, "4".to_owned()),
            ]
        );
    }

    #[test]
    fn a_hedging_account_keeps_one_record_per_id() {
        let book = PositionBook::new(Hub::default());
        book.apply_engine(&event_at(PositionEventKind::Opened, "P-1", "4", 10));
        book.apply_engine(&event_at(PositionEventKind::Opened, "P-2", "1", 10));
        book.apply_engine(&event_at(PositionEventKind::Changed, "P-2", "2", 10));
        assert_eq!(
            summary(&book),
            [
                ("P-1".to_owned(), 10, PositionState::Open, "4".to_owned()),
                ("P-2".to_owned(), 10, PositionState::Open, "2".to_owned()),
            ]
        );
    }

    #[test]
    fn a_changed_event_without_an_opened_creates_the_record() {
        let book = PositionBook::new(Hub::default());
        book.apply_engine(&event_at(PositionEventKind::Changed, "P-1", "5", 10));
        assert_eq!(
            summary(&book),
            [("P-1".to_owned(), 10, PositionState::Open, "5".to_owned())]
        );
    }

    #[test]
    fn link_loss_makes_open_positions_unknown_and_a_later_event_restores_the_engines_state() {
        let hub = Hub::default();
        let book = PositionBook::new(hub.clone());
        book.apply_engine(&event(PositionEventKind::Opened, "P-1", "4"));
        book.apply_engine(&event(PositionEventKind::Opened, "P-2", "1"));
        book.apply_engine(&event(PositionEventKind::Closed, "P-2", "0"));
        let (_, mut rx) = book.snapshot_and_subscribe("SIM-001");
        book.link_lost();
        assert_eq!(
            states(&book),
            [
                ("P-1".to_owned(), PositionState::Unknown),
                ("P-2".to_owned(), PositionState::Closed)
            ]
        );
        let update = rx.try_recv().unwrap();
        assert_eq!(update["position"]["position_id"], "P-1");
        assert_eq!(update["position"]["state"], "unknown");
        assert_eq!(update["position"]["quantity"], "4");
        assert!(
            rx.try_recv().is_err(),
            "the closed position published nothing"
        );
        // Losing the link again changes nothing more.
        book.link_lost();
        assert!(rx.try_recv().is_err());
        // The same values the engine reported before still restore `open`: it is a change of state.
        book.apply_engine(&event(PositionEventKind::Changed, "P-1", "4"));
        assert_eq!(book.positions_of("SIM-001")[0].state, PositionState::Open);
        assert_eq!(rx.try_recv().unwrap()["position"]["state"], "open");
    }

    #[test]
    fn an_unchanged_event_publishes_nothing() {
        let book = PositionBook::new(Hub::default());
        book.apply_engine(&event(PositionEventKind::Opened, "P-1", "4"));
        let (_, mut rx) = book.snapshot_and_subscribe("SIM-001");
        book.apply_engine(&event(PositionEventKind::Changed, "P-1", "4"));
        assert!(rx.try_recv().is_err());
        book.apply_engine(&event(PositionEventKind::Changed, "P-1", "5"));
        assert_eq!(rx.try_recv().unwrap()["position"]["quantity"], "5");
    }
}
