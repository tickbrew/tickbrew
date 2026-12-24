//! Position tracking. The book holds what the engine reported in `position_event` and nothing else: the
//! Gateway computes no position value. The only state it adds is `unknown`, for a position that was open when
//! the engine link was lost; a later engine event restores the engine's state (`docs/gateway-api-v1.md`).

use std::{collections::HashMap, sync::Mutex};

use serde::Serialize;
use serde_json::{Value, json};
use tickbrew_proto::{EngineMessage, PositionEventKind, PositionSide};

use crate::module::Hub;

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
    pub side: PositionSide,
    pub quantity: String,
    pub avg_px_open: String,
    pub avg_px_close: Option<String>,
    pub realized_pnl: String,
    pub currency: String,
    pub ts_opened: u64,
    pub ts_closed: Option<u64>,
    pub ts_event: u64,
}

#[derive(Default)]
struct Inner {
    /// One record per position cycle, in the order each cycle was first seen.
    positions: Vec<Position>,
    /// `(account, position_id, ts_opened)` to the record's place in `positions`.
    index: HashMap<(String, String, u64), usize>,
}

pub struct PositionBook {
    inner: Mutex<Inner>,
    hub: Hub,
}

fn topic(account: &str) -> String {
    format!("positions:{account}")
}

fn update_message(position: &Position) -> Value {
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

    /// Positions of `account` in opening order, open and closed.
    pub fn positions_of(&self, account: &str) -> Vec<Position> {
        self.lock()
            .positions
            .iter()
            .filter(|p| p.account == account)
            .cloned()
            .collect()
    }

    /// The latest cycle of this position id in the account. Netting accounts reuse ids when reopened.
    pub fn position_of_account(&self, account: &str, position_id: &str) -> Option<Position> {
        self.lock()
            .positions
            .iter()
            .filter(|p| p.account == account && p.position_id == position_id)
            .max_by_key(|p| p.ts_opened)
            .cloned()
    }

    /// Subscribes and snapshots under one lock so no update is lost or duplicated between them.
    pub fn snapshot_and_subscribe(
        &self,
        account: &str,
    ) -> (
        Vec<Position>,
        tokio::sync::broadcast::Receiver<std::sync::Arc<Value>>,
    ) {
        let inner = self.lock();
        let rx = self.hub.subscribe(&topic(account));
        let positions = inner
            .positions
            .iter()
            .filter(|p| p.account == account)
            .cloned()
            .collect();
        (positions, rx)
    }

    /// Maps a `position_event`. A cycle is one `(position_id, ts_opened)`: `opened` starts a record, `changed`
    /// and `closed` update the record of their cycle (creating it when the Gateway never saw `opened`), so a
    /// netting position that closes and opens again, or flips, gives two records. The record takes the engine's
    /// values and state, whatever it was before (including `unknown`). An event that changes nothing is not
    /// published.
    pub fn apply_engine(&self, msg: &EngineMessage) {
        let EngineMessage::PositionEvent {
            event,
            account,
            symbol,
            position_id,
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
        };
        let mut inner = self.lock();
        let key = (account.clone(), position_id.clone(), *ts_opened);
        match inner.index.get(&key).copied() {
            Some(at) if inner.positions[at] == position => return,
            Some(at) => inner.positions[at] = position.clone(),
            None => {
                let at = inner.positions.len();
                inner.positions.push(position.clone());
                inner.index.insert(key, at);
            }
        }
        self.hub
            .publish(&topic(&position.account), update_message(&position));
    }

    /// The engine connection closed: every open position becomes unknown, with the values the engine last
    /// reported. Closed positions stay closed.
    pub fn link_lost(&self) {
        let mut inner = self.lock();
        for position in &mut inner.positions {
            if position.state == PositionState::Open {
                position.state = PositionState::Unknown;
                self.hub
                    .publish(&topic(&position.account), update_message(position));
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
            side: if closed {
                PositionSide::Flat
            } else {
                PositionSide::Long
            },
            quantity: quantity.into(),
            avg_px_open: "99.75".into(),
            avg_px_close: closed.then(|| "100.00".to_owned()),
            realized_pnl: "0.00".into(),
            currency: "USD".into(),
            ts_opened,
            ts_closed: closed.then_some(30),
            ts_event: 20,
            ts_init: 20,
        }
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
