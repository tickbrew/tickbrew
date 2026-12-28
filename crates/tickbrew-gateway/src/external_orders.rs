//! External working order tracking (`docs/gateway-api-v1.md` § `<account>/external_orders`).
//!
//! Tracks orders the engine reports in `external_order` (orders without TickBrew `OrderMeta`). The Gateway
//! copies the engine's fields and replaces `account` with the account's canonical `path`. The only states the
//! Gateway adds are `unknown` (on engine link loss or cancel deadline expiration) and `refused` (on an engine
//! `error` for a cancel). Nothing is ever resent automatically.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};

use serde::Serialize;
use serde_json::{Value, json};
use tickbrew_proto::{
    EngineMessage, ErrorCode, ExternalCancel, ExternalCancelState, ExternalOrderState, Owner, Side,
    config::Dec,
};
use tokio::sync::broadcast;

use crate::{
    module::Hub,
    orders::{ExternalCancelReservation, OrderBook, UnknownReason},
};

/// State of an external order record: engine states plus `unknown` when the engine link is lost.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ExternalOrderRecordState {
    Working,
    Canceled,
    Filled,
    Expired,
    Rejected,
    Unknown,
}

impl ExternalOrderRecordState {
    /// Whether the order has ended according to the engine.
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Canceled | Self::Filled | Self::Expired | Self::Rejected
        )
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Working => "working",
            Self::Canceled => "canceled",
            Self::Filled => "filled",
            Self::Expired => "expired",
            Self::Rejected => "rejected",
            Self::Unknown => "unknown",
        }
    }
}

impl From<ExternalOrderState> for ExternalOrderRecordState {
    fn from(state: ExternalOrderState) -> Self {
        match state {
            ExternalOrderState::Working => Self::Working,
            ExternalOrderState::Canceled => Self::Canceled,
            ExternalOrderState::Filled => Self::Filled,
            ExternalOrderState::Expired => Self::Expired,
            ExternalOrderState::Rejected => Self::Rejected,
        }
    }
}

/// State of the last cancel requested on an external order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ExternalCancelRecordState {
    Pending,
    Rejected,
    Refused,
    Unknown,
}

/// Last cancel requested on an external order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ExternalCancelRecord {
    pub command_id: String,
    pub state: ExternalCancelRecordState,
    pub reason: Option<String>,
}

impl ExternalCancelRecord {
    /// Converts an engine cancel not dispatched by this Gateway (for example first seen after a
    /// Gateway restart): a `pending` cancel has no timer here, so it is shown as `unknown` at once.
    fn from_untracked(cancel: &ExternalCancel) -> Self {
        Self {
            command_id: cancel.command_id.clone(),
            state: match cancel.state {
                ExternalCancelState::Pending => ExternalCancelRecordState::Unknown,
                ExternalCancelState::Rejected => ExternalCancelRecordState::Rejected,
            },
            reason: cancel.reason.clone(),
        }
    }
}

fn decimal_gt(a: &str, b: &str) -> bool {
    let (Some(a), Some(b)) = (Dec::parse(a), Dec::parse(b)) else {
        return false;
    };
    let scale = a.scale.max(b.scale);
    match (a.at_scale(scale), b.at_scale(scale)) {
        (Some(ma), Some(mb)) => ma > mb,
        _ => false,
    }
}

/// One external order record as served at `<account>/external_orders` and `<account>/external_orders/<order_id>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ExternalOrderRecord {
    /// Canonical name of the account (`adapter:/...`).
    #[serde(rename = "path")]
    pub account: String,
    pub symbol: String,
    pub order_id: String,
    pub venue_order_id: Option<String>,
    pub owner: Owner,
    pub side: Side,
    pub order_type: String,
    pub quantity: String,
    pub filled_qty: String,
    pub price: Option<String>,
    pub trigger_price: Option<String>,
    pub state: ExternalOrderRecordState,
    pub reduce_only: bool,
    pub cancel: Option<ExternalCancelRecord>,
    pub ts_event: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unknown_reason: Option<UnknownReason>,
}

/// Outcome of [`ExternalOrderBook::cancel`].
pub enum CancelDispatched {
    /// Recorded with `cancel.state = pending`; caller must write the line to the engine and start the deadline.
    New(Box<ExternalOrderRecord>),
    /// Repeated `command_id` for the same cancel on this account and order; nothing is forwarded.
    Duplicate(Box<ExternalOrderRecord>),
    /// `command_id` is already used by another command; nothing is forwarded.
    Conflict,
    /// The account has no such external order.
    NotFound,
    /// The order ended or already has a pending cancel; nothing is forwarded.
    Refused(String),
    /// The engine link is down; nothing was recorded or forwarded.
    LinkDown,
}

struct Entry {
    record: ExternalOrderRecord,
    /// `ts_event` of first appearance, used to order `<account>/external_orders`.
    first_ts_event: u64,
    /// Monotonic tie-breaker when two orders share `first_ts_event`.
    seq: u64,
    /// Included in `<account>/external_orders` while working or `unknown`.
    listed: bool,
    /// Removed from the active list after a reconnect replay no longer reported it.
    dropped: bool,
    /// Lower-case `command_id`s of earlier cancels replaced by a newer cancel on this order.
    superseded_cancels: HashSet<String>,
    /// `command_id` of an `unknown` cancel replaced by the current cancel, restored if the engine
    /// refuses the retry with `invalid_state` while the first cancel still has no answer.
    prior_unknown_cancel: Option<String>,
    /// `run_id` of the connection on which this order was last reported.
    run_id: Option<String>,
    /// Marked at `replay_done` on a cTrader account; drops once the account link is `current` and connected.
    drop_on_current: bool,
}

#[derive(Default)]
struct ReplayState {
    seen: HashSet<(String, String)>,
}

#[derive(Default)]
struct Inner {
    /// `(account_key, order_id)` -> entry.
    entries: HashMap<(String, String), Entry>,
    /// Lower-case cancel `command_id` -> `(account_key, order_id)`.
    by_cancel: HashMap<String, (String, String)>,
    next_seq: u64,
    link_up: bool,
    current_run_id: Option<String>,
    replaying: Option<ReplayState>,
}

impl Inner {
    fn list(&self, account: &str) -> Vec<ExternalOrderRecord> {
        let mut items: Vec<(&Entry, &ExternalOrderRecord)> = self
            .entries
            .values()
            .filter(|e| e.listed && e.record.account == account)
            .map(|e| (e, &e.record))
            .collect();
        items.sort_by_key(|(e, _)| (e.first_ts_event, e.seq));
        items.into_iter().map(|(_, r)| r.clone()).collect()
    }
}

pub struct ExternalOrderBook {
    inner: Mutex<Inner>,
    hub: Hub,
}

fn topic(account: &str) -> String {
    format!("external_orders:{account}")
}

fn single_topic(account: &str, order_id: &str) -> String {
    format!("external_order:{account}/{order_id}")
}

fn update_message(record: &ExternalOrderRecord) -> Value {
    json!({"type": "external_order_update", "external_order": record})
}

fn cmd_key(command_id: &str) -> String {
    command_id.to_ascii_lowercase()
}

impl ExternalOrderBook {
    pub fn new(hub: Hub) -> Self {
        Self {
            inner: Mutex::new(Inner::default()),
            hub,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn publish(&self, record: &ExternalOrderRecord) {
        let msg = update_message(record);
        self.hub.publish(&topic(&record.account), msg.clone());
        self.hub
            .publish(&single_topic(&record.account, &record.order_id), msg);
    }

    fn publish_snapshot(&self, inner: &Inner, account: &str) {
        self.hub.publish(
            &topic(account),
            json!({"type": "snapshot", "external_orders": inner.list(account)}),
        );
    }

    /// Working (or `unknown` after link loss) external orders of `account` in `ts_event` order of first appearance.
    pub fn list_of(&self, account: &str) -> Vec<ExternalOrderRecord> {
        self.lock().list(account)
    }

    /// One external order of `account` (including ended orders, excluding orders dropped as absent on replay).
    pub fn get(&self, account: &str, order_id: &str) -> Option<ExternalOrderRecord> {
        self.lock()
            .entries
            .get(&(account.to_owned(), order_id.to_owned()))
            .filter(|e| !e.dropped)
            .map(|e| e.record.clone())
    }

    /// Subscribes and snapshots `<account>/external_orders` under one lock.
    pub fn snapshot_and_subscribe(
        &self,
        account: &str,
    ) -> (Vec<ExternalOrderRecord>, broadcast::Receiver<Arc<Value>>) {
        let inner = self.lock();
        let rx = self.hub.subscribe(&topic(account));
        (inner.list(account), rx)
    }

    /// Subscribes and snapshots `<account>/external_orders/<order_id>` under one lock.
    pub fn single_snapshot_and_subscribe(
        &self,
        account: &str,
        order_id: &str,
    ) -> Option<(ExternalOrderRecord, broadcast::Receiver<Arc<Value>>)> {
        let inner = self.lock();
        let entry = inner
            .entries
            .get(&(account.to_owned(), order_id.to_owned()))
            .filter(|e| !e.dropped)?;
        let rx = self.hub.subscribe(&single_topic(account, order_id));
        Some((entry.record.clone(), rx))
    }

    /// Begins tracking reconnect replay on a connection with `run_id`. Cancels stay refused
    /// until [`ExternalOrderBook::set_link_up`] runs when the link becomes live.
    pub fn begin_replay(&self, run_id: String) {
        let mut inner = self.lock();
        inner.current_run_id = Some(run_id);
        if inner
            .entries
            .values()
            .any(|e| e.listed && e.record.state == ExternalOrderRecordState::Unknown)
        {
            inner.replaying = Some(ReplayState::default());
        } else {
            inner.replaying = None;
        }
    }

    /// Settles `unknown` external orders absent from the replay at `replay_done`:
    /// - simulated accounts: absent orders leave the list (with `unknown_reason = engine_restarted`
    ///   when the engine `run_id` changed);
    /// - cTrader accounts: absent orders stay listed as `unknown` until
    ///   [`ExternalOrderBook::account_link_current`] fires on `current` and connected.
    pub(crate) fn settle_replay(&self, is_simulated: impl Fn(&str) -> bool) {
        let mut inner = self.lock();
        let Some(replay) = inner.replaying.take() else {
            return;
        };
        let current_run = inner.current_run_id.clone();
        let mut affected: HashSet<String> = HashSet::new();
        let mut dropped = Vec::new();
        for (key, entry) in &mut inner.entries {
            if entry.listed
                && entry.record.state == ExternalOrderRecordState::Unknown
                && !replay.seen.contains(key)
            {
                if is_simulated(&entry.record.account) {
                    let same_run = current_run.is_some() && entry.run_id == current_run;
                    if !same_run {
                        entry.record.unknown_reason = Some(UnknownReason::EngineRestarted);
                    }
                    entry.listed = false;
                    entry.dropped = true;
                    entry.drop_on_current = false;
                    affected.insert(entry.record.account.clone());
                    dropped.push(entry.record.clone());
                } else {
                    entry.drop_on_current = true;
                }
            }
        }
        for record in &dropped {
            self.hub.publish(
                &single_topic(&record.account, &record.order_id),
                update_message(record),
            );
        }
        for account in affected {
            self.publish_snapshot(&inner, &account);
        }
    }

    /// Removes cTrader external orders waiting for `account`'s link to report `current` and connected.
    pub(crate) fn account_link_current(&self, account: &str) {
        let mut inner = self.lock();
        let mut dropped = Vec::new();
        for entry in inner.entries.values_mut() {
            if entry.record.account == account
                && entry.listed
                && entry.record.state == ExternalOrderRecordState::Unknown
                && entry.drop_on_current
            {
                entry.listed = false;
                entry.dropped = true;
                entry.drop_on_current = false;
                dropped.push(entry.record.clone());
            }
        }
        if dropped.is_empty() {
            return;
        }
        for record in &dropped {
            self.hub.publish(
                &single_topic(&record.account, &record.order_id),
                update_message(record),
            );
        }
        self.publish_snapshot(&inner, account);
    }

    /// Allows new external-order cancels once the link is live.
    pub(crate) fn set_link_up(&self) {
        self.lock().link_up = true;
    }

    /// From here new cancels are refused as with the link down. Nothing is marked or published: that is
    /// [`ExternalOrderBook::link_lost`]. Calling it again changes nothing.
    pub fn set_link_down(&self) {
        self.lock().link_up = false;
    }

    /// The engine connection closed: every listed external order becomes `unknown`, and any `pending` cancel
    /// becomes `unknown`.
    pub fn link_lost(&self) {
        let mut inner = self.lock();
        inner.link_up = false;
        inner.replaying = None;
        let mut updates = Vec::new();
        for entry in inner.entries.values_mut() {
            entry.drop_on_current = false;
            if !entry.listed {
                continue;
            }
            let mut changed = false;
            if entry.record.state == ExternalOrderRecordState::Working {
                entry.record.state = ExternalOrderRecordState::Unknown;
                entry.record.unknown_reason = Some(UnknownReason::EngineLinkLost);
                changed = true;
            }
            if let Some(cancel) = entry.record.cancel.as_mut()
                && cancel.state == ExternalCancelRecordState::Pending
            {
                cancel.state = ExternalCancelRecordState::Unknown;
                changed = true;
            }
            if changed {
                updates.push(entry.record.clone());
            }
        }
        for record in &updates {
            self.publish(record);
        }
    }

    /// Applies an engine `external_order` line filed under the account's canonical path `account_key`.
    pub fn apply_engine(&self, account_key: &str, msg: &EngineMessage) {
        let EngineMessage::ExternalOrder {
            symbol,
            order_id,
            venue_order_id,
            owner,
            side,
            order_type,
            quantity,
            filled_qty,
            price,
            trigger_price,
            state,
            reduce_only,
            cancel,
            ts_event,
            ..
        } = msg
        else {
            return;
        };
        let mut inner = self.lock();
        let entry_key = (account_key.to_owned(), order_id.clone());
        if let Some(replay) = inner.replaying.as_mut() {
            replay.seen.insert(entry_key.clone());
        }
        let incoming_state = ExternalOrderRecordState::from(*state);
        let new_listed = !incoming_state.is_terminal();
        let current_run_id = inner.current_run_id.clone();

        if let Some(entry) = inner.entries.get_mut(&entry_key) {
            let (next_state, next_listed) = if entry.record.state.is_terminal() {
                let late_fill = matches!(
                    entry.record.state,
                    ExternalOrderRecordState::Canceled | ExternalOrderRecordState::Expired
                ) && (incoming_state == ExternalOrderRecordState::Filled
                    || decimal_gt(filled_qty, &entry.record.filled_qty));
                if !late_fill {
                    return;
                }
                let state = if incoming_state == ExternalOrderRecordState::Filled {
                    ExternalOrderRecordState::Filled
                } else {
                    entry.record.state
                };
                (state, false)
            } else {
                (incoming_state, new_listed)
            };
            if next_state.is_terminal() {
                entry.prior_unknown_cancel = None;
            } else if let Some(eng) = cancel.as_ref() {
                if entry
                    .record
                    .cancel
                    .as_ref()
                    .is_some_and(|cur| cur.command_id.eq_ignore_ascii_case(&eng.command_id))
                {
                    entry.prior_unknown_cancel = None;
                } else if eng.state == ExternalCancelState::Pending
                    && entry.record.cancel.as_ref().is_some_and(|cur| {
                        matches!(
                            cur.state,
                            ExternalCancelRecordState::Pending | ExternalCancelRecordState::Unknown
                        )
                    })
                {
                    entry.prior_unknown_cancel = Some(eng.command_id.clone());
                } else if eng.state == ExternalCancelState::Rejected
                    && entry
                        .prior_unknown_cancel
                        .as_ref()
                        .is_some_and(|prev| prev.eq_ignore_ascii_case(&eng.command_id))
                {
                    entry.prior_unknown_cancel = None;
                }
            }
            let merged_cancel = merge_cancel(
                entry.record.cancel.as_ref(),
                cancel.as_ref(),
                &entry.superseded_cancels,
            );
            let record = ExternalOrderRecord {
                account: account_key.to_owned(),
                symbol: symbol.clone(),
                order_id: order_id.clone(),
                venue_order_id: venue_order_id.clone(),
                owner: *owner,
                side: *side,
                order_type: order_type.clone(),
                quantity: quantity.clone(),
                filled_qty: filled_qty.clone(),
                price: price.clone(),
                trigger_price: trigger_price.clone(),
                state: next_state,
                reduce_only: *reduce_only,
                cancel: merged_cancel,
                ts_event: *ts_event,
                unknown_reason: None,
            };
            let changed = entry.record != record || entry.listed != next_listed || entry.dropped;
            entry.record = record;
            entry.listed = next_listed;
            entry.dropped = false;
            entry.run_id = current_run_id;
            entry.drop_on_current = false;
            if changed {
                let published = entry.record.clone();
                self.publish(&published);
            }
        } else {
            let seq = inner.next_seq;
            inner.next_seq += 1;
            let record = ExternalOrderRecord {
                account: account_key.to_owned(),
                symbol: symbol.clone(),
                order_id: order_id.clone(),
                venue_order_id: venue_order_id.clone(),
                owner: *owner,
                side: *side,
                order_type: order_type.clone(),
                quantity: quantity.clone(),
                filled_qty: filled_qty.clone(),
                price: price.clone(),
                trigger_price: trigger_price.clone(),
                state: incoming_state,
                reduce_only: *reduce_only,
                cancel: cancel.as_ref().map(ExternalCancelRecord::from_untracked),
                ts_event: *ts_event,
                unknown_reason: None,
            };
            inner.entries.insert(
                entry_key,
                Entry {
                    record: record.clone(),
                    first_ts_event: *ts_event,
                    seq,
                    listed: new_listed,
                    dropped: false,
                    superseded_cancels: HashSet::new(),
                    prior_unknown_cancel: None,
                    run_id: current_run_id,
                    drop_on_current: false,
                },
            );
            self.publish(&record);
        }
    }

    /// Applies an engine `error` for a pending or unknown external cancel; returns `true` when the `command_id`
    /// belonged to an external cancel.
    pub fn apply_error(&self, msg: &EngineMessage) -> bool {
        let EngineMessage::Error {
            command_id: Some(command_id),
            code,
            message,
        } = msg
        else {
            return false;
        };
        let mut inner = self.lock();
        let Some(entry_key) = inner.by_cancel.get(&cmd_key(command_id)).cloned() else {
            return false;
        };
        let code_text = serde_json::to_value(code)
            .ok()
            .and_then(|v| v.as_str().map(str::to_owned))
            .unwrap_or_default();
        let reason = format!("{code_text}: {message}");
        if let Some(entry) = inner.entries.get_mut(&entry_key)
            && !entry.dropped
            && !entry.record.state.is_terminal()
            && let Some(cancel) = entry.record.cancel.as_mut()
            && cancel.command_id.eq_ignore_ascii_case(command_id)
            && matches!(
                cancel.state,
                ExternalCancelRecordState::Pending | ExternalCancelRecordState::Unknown
            )
        {
            if *code == ErrorCode::InvalidState
                && let Some(prev_id) = entry.prior_unknown_cancel.take()
            {
                entry.superseded_cancels.remove(&cmd_key(&prev_id));
                entry.superseded_cancels.insert(cmd_key(command_id));
                entry.record.cancel = Some(ExternalCancelRecord {
                    command_id: prev_id,
                    state: ExternalCancelRecordState::Unknown,
                    reason: Some(reason),
                });
            } else {
                entry.prior_unknown_cancel = None;
                cancel.state = ExternalCancelRecordState::Refused;
                cancel.reason = Some(reason);
            }
            let record = entry.record.clone();
            self.publish(&record);
        }
        true
    }

    /// Reserves `command_id` in the shared registry (`orders`) and records a pending cancel on `(account, order_id)`.
    pub fn cancel(
        &self,
        orders: &OrderBook,
        account: &str,
        order_id: &str,
        command_id: &str,
    ) -> CancelDispatched {
        let mut inner = self.lock();
        let entry_key = (account.to_owned(), order_id.to_owned());
        match orders.existing_external_cancel(command_id, account, order_id) {
            Some(ExternalCancelReservation::Duplicate) => {
                return match inner.entries.get(&entry_key) {
                    Some(entry) => CancelDispatched::Duplicate(Box::new(entry.record.clone())),
                    None => CancelDispatched::NotFound,
                };
            }
            Some(ExternalCancelReservation::Conflict) => return CancelDispatched::Conflict,
            Some(ExternalCancelReservation::Reserved) | None => {}
        }
        let Some(entry) = inner.entries.get(&entry_key).filter(|e| !e.dropped) else {
            return CancelDispatched::NotFound;
        };
        if entry.record.state.is_terminal() {
            return CancelDispatched::Refused(format!(
                "the order is {}: it cannot be canceled",
                entry.record.state.as_str()
            ));
        }
        if entry
            .record
            .cancel
            .as_ref()
            .is_some_and(|c| c.state == ExternalCancelRecordState::Pending)
        {
            return CancelDispatched::Refused("a cancel of this order is already pending".into());
        }
        if !inner.link_up {
            return CancelDispatched::LinkDown;
        }
        match orders.reserve_external_cancel(command_id, account, order_id) {
            ExternalCancelReservation::Duplicate => {
                let record = inner.entries[&entry_key].record.clone();
                CancelDispatched::Duplicate(Box::new(record))
            }
            ExternalCancelReservation::Conflict => CancelDispatched::Conflict,
            ExternalCancelReservation::Reserved => {
                let entry = inner
                    .entries
                    .get_mut(&entry_key)
                    .expect("checked entry exists");
                if let Some(prev) = entry.record.cancel.as_ref() {
                    entry.superseded_cancels.insert(cmd_key(&prev.command_id));
                    if prev.state == ExternalCancelRecordState::Unknown {
                        // Keep an already-tracked prior cancel if the retry being replaced was
                        // never confirmed by the engine; an unconfirmed retry never becomes the
                        // cancel to restore.
                        entry
                            .prior_unknown_cancel
                            .get_or_insert_with(|| prev.command_id.clone());
                    } else {
                        entry.prior_unknown_cancel = None;
                    }
                } else {
                    entry.prior_unknown_cancel = None;
                }
                entry.record.cancel = Some(ExternalCancelRecord {
                    command_id: command_id.to_owned(),
                    state: ExternalCancelRecordState::Pending,
                    reason: None,
                });
                let record = entry.record.clone();
                inner.by_cancel.insert(cmd_key(command_id), entry_key);
                self.publish(&record);
                CancelDispatched::New(Box::new(record))
            }
        }
    }

    /// Called by the shared deadline timer when a cancel received no terminal answer in time.
    pub fn deadline_expired(&self, command_id: &str) {
        let mut inner = self.lock();
        let Some(entry_key) = inner.by_cancel.get(&cmd_key(command_id)).cloned() else {
            return;
        };
        if let Some(entry) = inner.entries.get_mut(&entry_key)
            && !entry.dropped
            && !entry.record.state.is_terminal()
            && let Some(cancel) = entry.record.cancel.as_mut()
            && cancel.command_id.eq_ignore_ascii_case(command_id)
            && cancel.state == ExternalCancelRecordState::Pending
        {
            cancel.state = ExternalCancelRecordState::Unknown;
            let record = entry.record.clone();
            self.publish(&record);
        }
    }
}

fn merge_cancel(
    existing: Option<&ExternalCancelRecord>,
    incoming: Option<&ExternalCancel>,
    superseded: &HashSet<String>,
) -> Option<ExternalCancelRecord> {
    match (existing, incoming) {
        (None, None) => None,
        (None, Some(eng)) => Some(ExternalCancelRecord::from_untracked(eng)),
        (Some(cur), None) => Some(cur.clone()),
        (Some(cur), Some(eng)) if cur.command_id.eq_ignore_ascii_case(&eng.command_id) => {
            match (cur.state, eng.state) {
                (_, ExternalCancelState::Rejected) => Some(ExternalCancelRecord {
                    command_id: cur.command_id.clone(),
                    state: ExternalCancelRecordState::Rejected,
                    reason: eng.reason.clone(),
                }),
                (ExternalCancelRecordState::Pending, ExternalCancelState::Pending) => {
                    Some(ExternalCancelRecord {
                        command_id: cur.command_id.clone(),
                        state: ExternalCancelRecordState::Pending,
                        reason: eng.reason.clone(),
                    })
                }
                (
                    ExternalCancelRecordState::Unknown
                    | ExternalCancelRecordState::Refused
                    | ExternalCancelRecordState::Rejected,
                    ExternalCancelState::Pending,
                ) => Some(cur.clone()),
            }
        }
        (Some(cur), Some(eng)) if superseded.contains(&cmd_key(&eng.command_id)) => {
            Some(cur.clone())
        }
        (Some(_), Some(eng)) => Some(ExternalCancelRecord::from_untracked(eng)),
    }
}
