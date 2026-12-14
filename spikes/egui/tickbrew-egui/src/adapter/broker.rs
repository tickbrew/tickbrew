//! A read-only [`Broker`] over the Gateway. `connect` hands the work to the Gateway worker; the worker reads the
//! account, its instruments, balance, orders and positions, pushes them as [`AccountEvent`]s and keeps the
//! [`AccountBoard`] the panel reads, then keeps them current from the three watches the Gateway offers (`balance`,
//! `orders`, `positions`; the account record and the instruments have none). A watch that fails or closes is shown
//! and never reopened; nothing is resent. `place`, `cancel` and `modify` answer an error at once: this client has no
//! POST and no `exec`, so nothing can reach the Gateway.

use std::{cell::RefCell, rc::Rc};

use egui_charts::{
    data::{FeedError, FeedStatus as SinkStatus, Reply},
    model::{OrderId, OrderRequest},
    services::{AccountEvent, Broker, Events},
};
use serde_json::Value;
use tickbrew_client::{
    Client, ClientError, Transport,
    types::{Balance, Order, Position},
};

use super::{
    account::{PositionBook, account_event, order_view},
    feed::{Cmd, TickbrewFeed},
};
use crate::status::{AccountBoard, PartState, Repaint};

/// The account's path is the broker's id.
pub struct TickbrewBroker {
    feed: TickbrewFeed,
    path: String,
    board: AccountBoard,
}

impl TickbrewBroker {
    pub(super) fn new(feed: TickbrewFeed, path: &str, board: AccountBoard) -> Self {
        Self {
            feed,
            path: path.to_owned(),
            board,
        }
    }
}

impl Broker for TickbrewBroker {
    /// Never blocks: the command goes to the worker, which answers through `events`.
    fn connect(&self, events: Events<AccountEvent>) {
        let sent = self.feed.send(Cmd::ConnectAccount {
            path: self.path.clone(),
            events: events.clone(),
            board: self.board.clone(),
        });
        if !sent {
            self.board.reset(&self.path);
            fail_account(&self.board, "the Gateway worker has stopped".into());
            events.push(AccountEvent::Status(SinkStatus::Disconnected));
        }
    }

    /// Read-only: never sent anywhere.
    fn place(&self, _order: OrderRequest, reply: Reply<OrderId>) {
        reply.send(Err(FeedError::NotSupported));
    }

    fn cancel(&self, _id: OrderId, reply: Reply<()>) {
        reply.send(Err(FeedError::NotSupported));
    }

    fn modify(&self, _id: OrderId, _order: OrderRequest, reply: Reply<()>) {
        reply.send(Err(FeedError::NotSupported));
    }

    fn account_id(&self) -> &str {
        &self.path
    }
}

/// The account cannot be read: its part failed, and the others are not coming, so none stays "loading".
fn fail_account(board: &AccountBoard, why: String) {
    board.update(|s| {
        s.parts = crate::status::AccountParts {
            account: PartState::Failed(why),
            ..Default::default()
        }
    });
}

/// What the three watches share (never held across an await).
struct Shared {
    positions: PositionBook,
    events: Events<AccountEvent>,
    board: AccountBoard,
    repaint: Repaint,
}

/// One account, from `connect` to its end. Runs on the worker's `LocalSet`; the first thing it does is check that
/// the events stream is still wanted.
pub(super) async fn run_account<T: Transport>(
    client: Rc<Client<T>>,
    path: String,
    events: Events<AccountEvent>,
    board: AccountBoard,
    repaint: Repaint,
) {
    if !events.is_active() {
        return;
    }
    board.reset(&path);
    events.push(AccountEvent::Status(SinkStatus::Connecting));
    repaint();
    let shared = RefCell::new(Shared {
        positions: PositionBook::default(),
        events: events.clone(),
        board: board.clone(),
        repaint: repaint.clone(),
    });
    let fail_read = |part: fn(&mut crate::status::AccountParts) -> &mut PartState,
                     e: &ClientError| {
        board.update(|s| *part(&mut s.parts) = PartState::Failed(e.to_string()));
        repaint();
    };

    // The account record: without it nothing else is asked.
    let read = client.account(&path).await;
    if !events.is_active() {
        return;
    }
    match read {
        Ok(a) => board.update(|s| {
            s.owner = Some(a.owner);
            s.oms = Some(a.oms);
            s.currency = Some(a.currency);
            s.parts.account = PartState::Ready;
        }),
        Err(e) => {
            fail_account(&board, e.to_string());
            repaint();
            events.push(AccountEvent::Status(SinkStatus::Disconnected));
            return;
        }
    }
    let read = client.instruments(&path).await;
    if !events.is_active() {
        return;
    }
    match read {
        Ok(list) => board.update(|s| {
            s.tick_sizes = list
                .instruments
                .into_iter()
                .map(|i| (i.symbol, i.tick_size))
                .collect();
            s.parts.instruments = PartState::Ready;
        }),
        Err(e) => fail_read(|p| &mut p.instruments, &e),
    }
    let read = client.balance(&path).await;
    if !events.is_active() {
        return;
    }
    match read {
        Ok(b) => apply_balance(&shared, b),
        // Not reported by the engine yet: no balance, not a failure. The watch brings it.
        Err(ClientError::NotFound(_)) => board.update(|s| s.parts.balance = PartState::Ready),
        Err(e) => fail_read(|p| &mut p.balance, &e),
    }
    let read = client.orders(&path).await;
    if !events.is_active() {
        return;
    }
    match read {
        Ok(list) => apply_orders(&shared, list.orders, true),
        Err(e) => fail_read(|p| &mut p.orders, &e),
    }
    let read = client.positions(&path).await;
    if !events.is_active() {
        return;
    }
    match read {
        Ok(list) => apply_positions(&shared, list.positions, true),
        Err(e) => fail_read(|p| &mut p.positions, &e),
    }
    let state = board.snapshot().parts;
    // Live only when the balance, orders and positions were all read; the failed ones stay shown as failed.
    let read_all = ![&state.balance, &state.orders, &state.positions]
        .iter()
        .any(|p| matches!(p, PartState::Failed(_)));
    events.push(AccountEvent::Status(if read_all {
        SinkStatus::Live
    } else {
        SinkStatus::Disconnected
    }));
    repaint();

    let balance = async {
        if matches!(state.balance, PartState::Failed(_)) {
            return;
        }
        let url = format!("{}/balance", path.trim_end_matches('/'));
        watch_part(
            &client,
            &url,
            &shared,
            |p| &mut p.balance,
            |msg| {
                match msg["type"].as_str() {
                    Some("balance") => {
                        let b =
                            serde_json::from_value::<Balance>(msg).map_err(|e| e.to_string())?;
                        apply_balance(&shared, b);
                    }
                    Some("closed") => {}
                    other => return Err(unexpected_type(other)),
                }
                Ok(())
            },
        )
        .await;
    };
    let orders = async {
        if matches!(state.orders, PartState::Failed(_)) {
            return;
        }
        let url = format!("{}/orders", path.trim_end_matches('/'));
        watch_part(
            &client,
            &url,
            &shared,
            |p| &mut p.orders,
            |mut msg| {
                match msg["type"].as_str() {
                    Some("snapshot") => {
                        let list = serde_json::from_value::<Vec<Order>>(msg["orders"].take())
                            .map_err(|e| e.to_string())?;
                        apply_orders(&shared, list, true);
                    }
                    Some("order_update") => {
                        let order = serde_json::from_value::<Order>(msg["order"].take())
                            .map_err(|e| e.to_string())?;
                        apply_orders(&shared, vec![order], false);
                    }
                    Some("closed") => {}
                    other => return Err(unexpected_type(other)),
                }
                Ok(())
            },
        )
        .await;
    };
    let positions = async {
        if matches!(state.positions, PartState::Failed(_)) {
            return;
        }
        let url = format!("{}/positions", path.trim_end_matches('/'));
        watch_part(
            &client,
            &url,
            &shared,
            |p| &mut p.positions,
            |mut msg| {
                match msg["type"].as_str() {
                    Some("snapshot") => {
                        let list = serde_json::from_value::<Vec<Position>>(msg["positions"].take())
                            .map_err(|e| e.to_string())?;
                        apply_positions(&shared, list, true);
                    }
                    Some("position_update") => {
                        let position = serde_json::from_value::<Position>(msg["position"].take())
                            .map_err(|e| e.to_string())?;
                        apply_positions(&shared, vec![position], false);
                    }
                    Some("closed") => {}
                    other => return Err(unexpected_type(other)),
                }
                Ok(())
            },
        )
        .await;
    };
    tokio::join!(balance, orders, positions);
}

fn unexpected_type(got: Option<&str>) -> String {
    match got {
        Some(t) => format!("unrecognized frame type {t:?}"),
        None => "a frame without a type".into(),
    }
}

/// One watch, from open to its end. Any failure is shown and ends it; it is never reopened.
async fn watch_part<T: Transport>(
    client: &Client<T>,
    url: &str,
    shared: &RefCell<Shared>,
    part: fn(&mut crate::status::AccountParts) -> &mut PartState,
    mut on_message: impl FnMut(Value) -> Result<(), String>,
) {
    let (events, board, repaint) = {
        let s = shared.borrow();
        (s.events.clone(), s.board.clone(), s.repaint.clone())
    };
    let finish = |state: PartState, disconnect: bool| {
        board.update(|s| *part(&mut s.parts) = state);
        if disconnect {
            events.push(AccountEvent::Status(SinkStatus::Disconnected));
        }
        repaint();
    };
    let opened = client.watch(url).await;
    // The stream ended while the watch opened: leave the status to its successor.
    if !events.is_active() {
        return;
    }
    let mut watch = match opened {
        Ok(w) => w,
        Err(e) => return finish(PartState::Failed(e.to_string()), true),
    };
    finish(PartState::Live, false);
    loop {
        let next = watch.next().await;
        if !events.is_active() {
            return;
        }
        match next {
            Ok(Some(msg)) => {
                if let Err(why) = on_message(msg) {
                    return finish(PartState::Failed(format!("unexpected JSON: {why}")), true);
                }
                repaint();
            }
            Ok(None) => return finish(PartState::Closed, true),
            Err(e) => return finish(PartState::Failed(e.to_string()), true),
        }
    }
}

fn apply_balance(shared: &RefCell<Shared>, b: Balance) {
    let s = shared.borrow();
    s.board.update(|st| {
        st.balance = Some((b.balance.clone(), b.currency.clone()));
        if st.parts.balance != PartState::Live {
            st.parts.balance = PartState::Ready;
        }
    });
    if let Some(event) = account_event(&b.currency, &b.balance) {
        s.events.push(event);
    }
}

/// `snapshot` replaces every order; otherwise each order replaces the one with its `command_id`.
fn apply_orders(shared: &RefCell<Shared>, orders: Vec<Order>, snapshot: bool) {
    let s = shared.borrow();
    let views: Vec<_> = orders.iter().map(order_view).collect();
    s.board.update(|st| {
        if snapshot {
            st.orders = views.iter().map(|(row, _)| row.clone()).collect();
        } else {
            for (row, _) in &views {
                match st.orders.iter_mut().find(|r| r.id == row.id) {
                    Some(slot) => *slot = row.clone(),
                    None => st.orders.push(row.clone()),
                }
            }
        }
        if st.parts.orders != PartState::Live {
            st.parts.orders = PartState::Ready;
        }
    });
    // After the board, so the chart filter never sees an event newer than the board.
    for (_, event) in views {
        if let Some(event) = event {
            s.events.push(event);
        }
    }
}

fn apply_positions(shared: &RefCell<Shared>, cycles: Vec<Position>, snapshot: bool) {
    let mut s = shared.borrow_mut();
    let events = if snapshot {
        s.positions.replace(cycles)
    } else {
        cycles
            .into_iter()
            .flat_map(|c| s.positions.upsert(c))
            .collect()
    };
    let rows = s.positions.rows();
    s.board.update(|st| {
        st.positions = rows;
        if st.parts.positions != PartState::Live {
            st.parts.positions = PartState::Ready;
        }
    });
    for event in events {
        s.events.push(event);
    }
}

#[cfg(test)]
mod tests;
