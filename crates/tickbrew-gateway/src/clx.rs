//! Panic-close replies follow the engine's plan and summary. The HTTP request may disappear while the
//! command is running, so the link owns the waiter and its deadline.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};

use serde_json::{Value, json};
use tickbrew_proto::{
    ClxAction, ClxOutcome, ClxResult, ClxTarget, EngineMessage, GatewayMessage, IncompleteAccount,
    encode_gateway,
};
use tokio::sync::oneshot;

use crate::{
    adapter::expires_in,
    directory::DirAccount,
    error::ApiError,
    link::{EngineLink, EngineLinkState},
    orders::OrderBook,
};

const FINISHED_LIMIT: usize = 64;

#[derive(PartialEq, Eq)]
struct Scope {
    user: String,
    // Engine key and canonical path, in directory order.
    accounts: Vec<(String, String)>,
}

impl Scope {
    fn path(&self, wire: &str) -> Option<&str> {
        self.accounts
            .iter()
            .find(|(id, _)| id == wire)
            .map(|(_, path)| path.as_str())
    }

    fn account_keys(&self) -> Vec<String> {
        self.accounts.iter().map(|(_, path)| path.clone()).collect()
    }
}

struct Pending {
    reservation: Arc<Reservation>,
    actions: Vec<ClxAction>,
    results: Vec<ClxResult>,
    incomplete_accounts: Vec<IncompleteAccount>,
    received: bool,
    generation: u64,
    reply: oneshot::Sender<Result<Value, ApiError>>,
    timer: Option<tokio::task::JoinHandle<()>>,
}

struct Waiting {
    generation: u64,
    orders: Arc<OrderBook>,
    reply: oneshot::Sender<Result<Value, ApiError>>,
    task: Option<tokio::task::JoinHandle<()>>,
}

fn same_target(a: &ClxAction, b: &ClxAction) -> bool {
    a.account == b.account && a.target == b.target && a.target_id == b.target_id
}

/// Account, child command id and position: the close legs of one netting intent share the child id.
type ClosingKey = (String, String, String);

fn closing_key(action: &ClxAction) -> ClosingKey {
    (
        action.account.clone(),
        action.child_command_id.to_ascii_lowercase(),
        action.target_id.clone(),
    )
}

impl Pending {
    fn plan(&mut self, action: &ClxAction) -> Option<ClxAction> {
        if let Some(previous) = self.actions.iter_mut().find(|a| same_target(a, action)) {
            Some(std::mem::replace(previous, action.clone()))
        } else {
            self.actions.push(action.clone());
            None
        }
    }

    fn finish(mut self, reason: Option<&str>) -> Finished {
        if let Some(timer) = self.timer.take() {
            timer.abort();
        }
        if let Some(reason) = reason {
            for action in self.actions {
                // A prior attempt may already have a result; a new child needs its own answer.
                if !self.results.iter().any(|r| {
                    same_target(&r.action, &action)
                        && r.action
                            .child_command_id
                            .eq_ignore_ascii_case(&action.child_command_id)
                }) {
                    self.results.push(ClxResult {
                        action,
                        outcome: ClxOutcome::Unknown,
                        reason: Some(format!("{reason}; nothing was resent")),
                    });
                }
            }
        }
        let results: Vec<Value> = self
            .results
            .iter()
            .filter_map(|r| {
                let path = self.reservation.scope.path(&r.action.account)?;
                let mut result = json!(r.action);
                result["account"] = json!(path);
                result["outcome"] = json!(r.outcome);
                if let Some(reason) = &r.reason {
                    result["reason"] = json!(reason);
                }
                Some(result)
            })
            .collect();
        let incomplete_pairs: Vec<(String, String)> = self
            .incomplete_accounts
            .iter()
            .filter_map(|entry| {
                let path = self.reservation.scope.path(&entry.account)?;
                Some((path.to_owned(), entry.reason.clone()))
            })
            .collect();
        let incomplete_accounts: Vec<Value> = incomplete_pairs
            .iter()
            .map(|(path, reason)| json!({"account": path, "reason": reason}))
            .collect();
        let incomplete_reason = if !incomplete_pairs.is_empty() {
            let list = incomplete_pairs
                .iter()
                .map(|(path, reason)| format!("{path} ({reason})"))
                .collect::<Vec<_>>()
                .join(", ");
            if incomplete_pairs.len() == 1 {
                Some(format!("account could not be checked: {list}"))
            } else {
                Some(format!("accounts could not be checked: {list}"))
            }
        } else if !self.incomplete_accounts.is_empty() {
            Some("an account could not be checked".to_owned())
        } else {
            None
        };
        let final_reason = reason.map(str::to_owned).or(incomplete_reason);
        let body = self
            .reservation
            .body(results, incomplete_accounts, final_reason.as_deref());
        let _ = self.reply.send(Ok(body.clone()));
        Finished {
            id: self.reservation.id.to_ascii_lowercase(),
            body,
        }
    }
}

struct Reservation {
    id: String,
    scope: Scope,
}

impl Reservation {
    fn body(
        &self,
        results: Vec<Value>,
        incomplete_accounts: Vec<Value>,
        reason: Option<&str>,
    ) -> Value {
        let mut body = json!({
            "command_id": self.id,
            "accounts": self.scope.accounts.iter().map(|(_, path)| path).collect::<Vec<_>>(),
            "complete": reason.is_none() && incomplete_accounts.is_empty(),
            "results": results,
        });
        if !incomplete_accounts.is_empty() {
            body["incomplete_accounts"] = json!(incomplete_accounts);
        }
        if let Some(reason) = reason {
            body["reason"] = json!(reason);
        }
        body
    }
}

struct Finished {
    id: String,
    body: Value,
}

#[derive(Default)]
struct Inner {
    pending: HashMap<String, Pending>,
    /// Command ids waiting for `replay_done` in their own detached task before being forwarded.
    waiting: HashMap<String, Waiting>,
    generation: u64,
    // Command ids and their scopes outlive the bounded reply cache, like OrderBook's CLX ids.
    reserved: HashMap<String, Arc<Reservation>>,
    finished: VecDeque<Finished>,
    // Plan metadata for closing orders that have yet to emit their first event. Unanswered
    // actions may still emit events after the HTTP reply has ended.
    // Several panic closes may adopt the same closing order: each key holds its panic closes.
    closing_orders: HashMap<ClosingKey, HashSet<String>>,
}

impl Inner {
    fn plan(&mut self, id: &str, actions: &[ClxAction]) {
        for action in actions {
            let pending = self.pending.get_mut(id);
            let late = pending.is_none();
            let previous = pending.and_then(|pending| pending.plan(action));
            if action.target != ClxTarget::Position {
                continue;
            }
            let key = closing_key(action);
            if let Some(previous) = previous {
                let old_key = closing_key(&previous);
                if old_key != key {
                    self.remove_closing_plan(id, &old_key);
                }
            } else if late {
                // The engine can announce a replacement after the Gateway's reply deadline.
                self.closing_orders.retain(|old_key, parents| {
                    if old_key.0 == action.account
                        && old_key.2 == action.target_id
                        && *old_key != key
                    {
                        parents.remove(id);
                    }
                    !parents.is_empty()
                });
            }
            self.closing_orders
                .entry(key)
                .or_default()
                .insert(id.to_owned());
        }
    }

    fn remove_closing_plan(&mut self, id: &str, key: &ClosingKey) {
        if let Some(parents) = self.closing_orders.get_mut(key) {
            parents.remove(id);
            if parents.is_empty() {
                self.closing_orders.remove(key);
            }
        }
    }

    fn finish(&mut self, id: &str, reason: Option<&str>) {
        if let Some(pending) = self.pending.remove(id) {
            self.finished.push_back(pending.finish(reason));
            if self.finished.len() > FINISHED_LIMIT {
                self.finished.pop_front();
            }
        }
    }
}

#[derive(Default)]
pub(crate) struct ClxBook {
    inner: Mutex<Inner>,
}

impl ClxBook {
    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub async fn execute(
        &self,
        link: &EngineLink,
        orders: &Arc<OrderBook>,
        user: &str,
        id: &str,
        accounts: Vec<DirAccount>,
        deadline: Duration,
    ) -> Result<Value, ApiError> {
        let deadline_at = tokio::time::Instant::now().checked_add(deadline);
        let key = id.to_ascii_lowercase();
        let scope = Scope {
            user: user.to_owned(),
            accounts: accounts.into_iter().map(|a| (a.wire_id, a.key)).collect(),
        };
        let mut status_rx = link.subscribe_status();
        let receiver = {
            let mut inner = self.lock();
            let conflict =
                || ApiError::conflict("command_id is already in use for another command");
            if inner.pending.contains_key(&key) || inner.waiting.contains_key(&key) {
                return Err(ApiError::conflict(
                    "panic_close with this command_id is in flight",
                ));
            }
            if let Some(reservation) = inner.reserved.get(&key) {
                if reservation.scope != scope {
                    return Err(conflict());
                }
                if reservation.scope.accounts.is_empty() {
                    return Ok(reservation.body(vec![], vec![], None));
                }
                if let Some(finished) = inner.finished.iter().find(|f| f.id == key) {
                    return Ok(finished.body.clone());
                }
                return Ok(reservation.body(
                    vec![],
                    vec![],
                    Some("the reply is no longer kept; nothing was resent"),
                ));
            }
            if scope.accounts.is_empty() {
                // Reserve against submit, close, cancel and modify under the order book's command-id lock.
                if !orders.reserve_clx(&key, Vec::new()) {
                    return Err(conflict());
                }
                let reservation = Arc::new(Reservation {
                    id: id.to_owned(),
                    scope,
                });
                inner.reserved.insert(key, reservation.clone());
                // The empty reply can always be reconstructed from the reservation.
                return Ok(reservation.body(vec![], vec![], None));
            }
            // With the longest `expires_at` there is: what cannot be written is refused before the id is
            // reserved.
            panic_line(id, &scope, u64::MAX).map_err(|e| {
                ApiError::invalid(format!("the command is too large for the engine: {e}"))
            })?;
            let status = status_rx.borrow_and_update().clone();
            match status.state {
                EngineLinkState::Lost => {
                    return Err(ApiError::engine_unavailable(
                        "the engine link is down; the command was not forwarded",
                    ));
                }
                EngineLinkState::Replaying => {
                    if !orders.reserve_clx(&key, scope.account_keys()) {
                        return Err(conflict());
                    }
                    let (reply, receiver) = oneshot::channel();
                    inner.generation += 1;
                    let generation = inner.generation;
                    let task_link = link.clone();
                    let task_orders = Arc::clone(orders);
                    let task_id = id.to_owned();
                    let task_key = key.clone();
                    let conn_id = status.conn_id;
                    // Owns the wait and send independently of the HTTP request, bounded by the
                    // command deadline and stopped when the link is lost or the Gateway drops.
                    let task = tokio::spawn(async move {
                        wait_replay_and_send(
                            task_link,
                            task_orders,
                            task_id,
                            task_key,
                            scope,
                            conn_id,
                            generation,
                            status_rx,
                            deadline,
                            deadline_at,
                        )
                        .await;
                    });
                    inner.waiting.insert(
                        key,
                        Waiting {
                            generation,
                            orders: Arc::clone(orders),
                            reply,
                            task: Some(task),
                        },
                    );
                    receiver
                }
                EngineLinkState::Asking | EngineLinkState::Live => {
                    if !orders.reserve_clx(&key, scope.account_keys()) {
                        return Err(conflict());
                    }
                    let left = time_left(deadline, deadline_at);
                    if !send_panic_close(link, id, &scope, left) {
                        orders.release_clx(&key);
                        return Err(ApiError::engine_unavailable(
                            "the engine link is down; the command was not forwarded",
                        ));
                    }
                    let (reply, receiver) = oneshot::channel();
                    insert_pending(
                        &mut inner,
                        link,
                        id.to_owned(),
                        key,
                        scope,
                        reply,
                        deadline,
                        deadline_at,
                    );
                    receiver
                }
            }
        };
        receiver.await.unwrap_or_else(|_| {
            Err(ApiError::engine_unavailable(
                "the engine link is down; the command was not forwarded",
            ))
        })
    }

    fn deadline(&self, id: &str, generation: u64) {
        let mut inner = self.lock();
        let Some(pending) = inner.pending.get(id).filter(|p| p.generation == generation) else {
            return;
        };
        let reason = if pending.received {
            "deadline expired before final clx_summary"
        } else {
            "deadline expired before command_received and final clx_summary"
        };
        inner.finish(id, Some(reason));
    }

    pub fn link_lost(&self) {
        let mut inner = self.lock();
        let ids: Vec<_> = inner.pending.keys().cloned().collect();
        for id in ids {
            let reason = if inner.pending[&id].received {
                "engine link lost before final clx_summary"
            } else {
                "engine link lost before command_received and final clx_summary"
            };
            inner.finish(&id, Some(reason));
        }
        cancel_waiting(&mut inner);
    }

    /// Ends all waiting tasks and pending commands when the Gateway is dropped, answering callers
    /// just as a lost link does.
    pub fn shutdown(&self) {
        self.link_lost();
    }

    /// The CLX transport acknowledgement and result lines never enter the order book.
    /// Return true when the line belongs to CLX.
    pub fn apply_engine(&self, message: &EngineMessage) -> bool {
        let mut inner = self.lock();
        match message {
            EngineMessage::CommandReceived {
                command_id,
                client_order_id,
                duplicate,
            } if client_order_id.is_empty()
                && inner
                    .reserved
                    .contains_key(&command_id.to_ascii_lowercase()) =>
            {
                let id = command_id.to_ascii_lowercase();
                if *duplicate {
                    inner.finish(
                        &id,
                        Some("engine acknowledged a duplicate; no clx_summary will be sent"),
                    );
                } else if let Some(pending) = inner.pending.get_mut(&id) {
                    pending.received = true;
                }
                true
            }
            EngineMessage::ClxPlan {
                command_id,
                actions,
            } => {
                inner.plan(&command_id.to_ascii_lowercase(), actions);
                true
            }
            EngineMessage::ClxSummary {
                command_id,
                results,
                incomplete_accounts,
                last,
            } => {
                let id = command_id.to_ascii_lowercase();
                for result in results {
                    // Only unknown or still-unanswered position actions may need metadata for
                    // a late first event. Process every chunk, even after a local deadline.
                    if result.action.target == ClxTarget::Position
                        && result.outcome != ClxOutcome::Unknown
                    {
                        inner.remove_closing_plan(&id, &closing_key(&result.action));
                    }
                }
                if let Some(pending) = inner.pending.get_mut(&id) {
                    pending.results.extend_from_slice(results);
                    if *last {
                        pending.incomplete_accounts = incomplete_accounts.clone();
                        inner.finish(&id, None);
                    }
                }
                true
            }
            EngineMessage::Error {
                command_id: Some(command_id),
                code,
                message,
            } => {
                let id = command_id.to_ascii_lowercase();
                if !inner.pending.contains_key(&id) {
                    // `expired` says for certain that nothing was started, also after the reply was given
                    // up on: a retry reads it.
                    let kept = (*code == tickbrew_proto::ErrorCode::Expired)
                        .then(|| inner.finished.iter_mut().find(|f| f.id == id))
                        .flatten();
                    let Some(finished) = kept else {
                        return false;
                    };
                    finished.body["reason"] = json!(format!("expired: {message}"));
                    return true;
                }
                // As with a refused single close, preserve the engine's wire code and reason.
                let code = json!(code);
                inner.finish(
                    &id,
                    Some(&format!("{}: {message}", code.as_str().unwrap_or_default())),
                );
                true
            }
            _ => false,
        }
    }

    /// Releases the tracked close when an authoritative event names its position.
    pub fn closing_position(&self, account: &str, child: &str, position: &str) {
        let key = (
            account.to_owned(),
            child.to_ascii_lowercase(),
            position.to_owned(),
        );
        self.lock().closing_orders.remove(&key);
    }
}

fn panic_line(id: &str, scope: &Scope, expires_at: u64) -> Result<String, impl std::fmt::Display> {
    encode_gateway(&GatewayMessage::PanicClose {
        expires_at: Some(expires_at),
        command_id: id.to_owned(),
        accounts: scope
            .accounts
            .iter()
            .map(|(wire, _)| wire.clone())
            .collect(),
    })
}

/// What is left of the reply deadline now; zero once it has passed.
fn time_left(deadline: Duration, deadline_at: Option<tokio::time::Instant>) -> Duration {
    deadline_at.map_or(deadline, |at| {
        at.saturating_duration_since(tokio::time::Instant::now())
    })
}

/// Writes the `panic_close` now. It expires at the earlier of `left`, what remains of its reply deadline, and
/// the idle timeout of the link, counted from here.
fn send_panic_close(link: &EngineLink, id: &str, scope: &Scope, left: Duration) -> bool {
    panic_line(id, scope, expires_in(left.min(link.idle_timeout())))
        .is_ok_and(|line| link.send_clx_line(line))
}

fn cancel_waiting(inner: &mut Inner) {
    for (key, mut waiting) in inner.waiting.drain() {
        if let Some(task) = waiting.task.take() {
            task.abort();
        }
        waiting.orders.release_clx(&key);
        let _ = waiting.reply.send(Err(ApiError::engine_unavailable(
            "the engine link is down; the command was not forwarded",
        )));
    }
}

#[allow(clippy::too_many_arguments)]
fn insert_pending(
    inner: &mut Inner,
    link: &EngineLink,
    id: String,
    key: String,
    scope: Scope,
    reply: oneshot::Sender<Result<Value, ApiError>>,
    deadline: Duration,
    deadline_at: Option<tokio::time::Instant>,
) {
    let reservation = Arc::new(Reservation { id, scope });
    inner.reserved.insert(key.clone(), reservation.clone());
    inner.generation += 1;
    let generation = inner.generation;
    inner.pending.insert(
        key.clone(),
        Pending {
            reservation,
            actions: Vec::new(),
            results: Vec::new(),
            incomplete_accounts: Vec::new(),
            received: false,
            generation,
            reply,
            timer: None,
        },
    );
    let clx = link.clone();
    let timer_key = key.clone();
    // This timer owns the command's lifetime even when the HTTP client disconnects.
    let timer = tokio::spawn(async move {
        match deadline_at {
            Some(at) => tokio::time::sleep_until(at).await,
            None => tokio::time::sleep(deadline).await,
        }
        clx.clx().deadline(&timer_key, generation);
    });
    inner.pending.get_mut(&key).expect("just inserted").timer = Some(timer);
}

#[allow(clippy::too_many_arguments)]
async fn wait_replay_and_send(
    link: EngineLink,
    orders: Arc<OrderBook>,
    id: String,
    key: String,
    scope: Scope,
    conn_id: u64,
    generation: u64,
    mut status_rx: tokio::sync::watch::Receiver<crate::link::LinkStatus>,
    deadline: Duration,
    deadline_at: Option<tokio::time::Instant>,
) {
    let wait = async {
        loop {
            let status = status_rx.borrow_and_update().clone();
            if status.conn_id != conn_id {
                return false;
            }
            match status.state {
                EngineLinkState::Asking | EngineLinkState::Live => return true,
                EngineLinkState::Lost => return false,
                EngineLinkState::Replaying => {}
            }
            if status_rx.changed().await.is_err() {
                return false;
            }
        }
    };
    let became_live = match deadline_at {
        Some(at) => tokio::time::timeout_at(at, wait).await.unwrap_or(false),
        None => wait.await,
    };

    let mut inner = link.clx().lock();
    if !inner
        .waiting
        .get(&key)
        .is_some_and(|w| w.generation == generation)
    {
        return;
    }
    let waiting = inner.waiting.remove(&key).expect("checked generation");
    // `Live` and the deadline may come together: past it the caller is told that nothing was sent. One
    // reading decides both that and when the line expires, so a line that expires now is never sent.
    let left = time_left(deadline, deadline_at);
    if !became_live
        || left.is_zero()
        || link.status().conn_id != conn_id
        || !send_panic_close(&link, &id, &scope, left)
    {
        orders.release_clx(&key);
        let _ = waiting.reply.send(Err(ApiError::engine_unavailable(
            "the engine link is down; the command was not forwarded",
        )));
        return;
    }
    insert_pending(
        &mut inner,
        &link,
        id,
        key,
        scope,
        waiting.reply,
        deadline,
        deadline_at,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::module::Hub;
    use axum::http::StatusCode;
    use tokio::{sync::mpsc, task::JoinHandle, time::timeout};

    const WAIT: Duration = Duration::from_secs(2);
    const ACCOUNT: &str = "SIM-001";
    const PATH: &str = "adapter:/sim/TickBrew/sim/SIM-001";

    fn account(id: &str) -> DirAccount {
        DirAccount {
            wire_id: id.into(),
            adapter: "sim".into(),
            broker: "TickBrew".into(),
            environment: "sim".into(),
            number: id.into(),
            oms: "netting".into(),
            currency: "USD".into(),
            owner: "alice".into(),
            key: format!("adapter:/sim/TickBrew/sim/{id}"),
            access_path: format!("/adapter/sim/TickBrew/sim/{id}"),
            instruments: vec![],
        }
    }

    fn reply(id: &str, accounts: &[&str], reason: Option<&str>) -> Value {
        let mut body = json!({
            "command_id": id, "accounts": accounts, "complete": reason.is_none(), "results": []
        });
        if let Some(reason) = reason {
            body["reason"] = json!(reason);
        }
        body
    }

    struct Fixture {
        link: EngineLink,
        orders: std::sync::Arc<OrderBook>,
        lines: mpsc::UnboundedReceiver<String>,
    }

    impl Fixture {
        fn new() -> Self {
            let link = EngineLink::detached();
            let lines = link.attach_for_test();
            Self {
                link,
                orders: std::sync::Arc::new(OrderBook::new(Hub::default())),
                lines,
            }
        }

        async fn start(
            &mut self,
            id: &str,
            deadline: Duration,
        ) -> JoinHandle<Result<Value, ApiError>> {
            let link = self.link.clone();
            let orders = self.orders.clone();
            let owned_id = id.to_owned();
            let request = tokio::spawn(async move {
                link.clx()
                    .execute(
                        &link,
                        &orders,
                        "alice",
                        &owned_id,
                        vec![account(ACCOUNT)],
                        deadline,
                    )
                    .await
            });
            let line = timeout(WAIT, self.lines.recv()).await.unwrap().unwrap();
            assert_eq!(
                unexpiring(serde_json::from_str::<Value>(&line).unwrap()),
                json!({"v":1,"type":"panic_close","command_id":id,"accounts":[ACCOUNT]})
            );
            request
        }

        fn apply(&self, message: EngineMessage) {
            assert!(self.link.clx().apply_engine(&message));
        }

        fn plan(&self, id: &str, actions: Vec<ClxAction>) {
            self.apply(EngineMessage::ClxPlan {
                command_id: id.into(),
                actions,
            });
        }

        fn summary(&self, id: &str, results: Vec<ClxResult>, last: bool) {
            self.apply(EngineMessage::ClxSummary {
                incomplete_accounts: Vec::new(),
                command_id: id.into(),
                results,
                last,
            });
        }

        async fn finish_empty(&mut self, id: &str) -> Value {
            let request = self.start(id, WAIT).await;
            self.summary(id, vec![], true);
            let body = timeout(WAIT, request).await.unwrap().unwrap().unwrap();
            assert_eq!(body, reply(id, &[PATH], None));
            assert!(self.lines.try_recv().is_err());
            body
        }

        async fn without_send(
            &mut self,
            user: &str,
            id: &str,
            accounts: Vec<DirAccount>,
        ) -> Result<Value, ApiError> {
            let future =
                self.link
                    .clx()
                    .execute(&self.link, &self.orders, user, id, accounts, WAIT);
            let result = tokio::select! {
                biased;
                result = future => result,
                line = self.lines.recv() => panic!("unexpected engine line: {line:?}"),
                _ = tokio::time::sleep(WAIT) => panic!("request did not finish"),
            };
            assert!(self.lines.try_recv().is_err(), "unexpected engine line");
            result
        }

        async fn fill_cache(&mut self) {
            for n in 0..FINISHED_LIMIT {
                self.finish_empty(&format!("filler-{n}")).await;
            }
        }
    }

    /// The sent line without its `expires_at`, which it must carry.
    fn unexpiring(mut line: Value) -> Value {
        assert!(
            line.as_object_mut().unwrap().remove("expires_at").is_some(),
            "no expires_at: {line}"
        );
        line
    }

    fn assert_conflict(result: Result<Value, ApiError>) {
        let error = result.unwrap_err();
        assert_eq!(error.status, StatusCode::CONFLICT);
        assert_eq!(error.code, "conflict");
        assert_eq!(
            error.message,
            "command_id is already in use for another command"
        );
    }

    #[tokio::test]
    async fn evicted_same_scope_never_resends() {
        let mut fixture = Fixture::new();
        fixture.finish_empty("Original").await;
        fixture.fill_cache().await;
        let expected = reply(
            "Original",
            &[PATH],
            Some("the reply is no longer kept; nothing was resent"),
        );
        for id in ["original", "ORIGINAL"] {
            assert_eq!(
                fixture
                    .without_send("alice", id, vec![account(ACCOUNT)])
                    .await
                    .unwrap(),
                expected
            );
        }
        assert_eq!(
            fixture
                .without_send("alice", "filler-0", vec![account(ACCOUNT)])
                .await
                .unwrap(),
            reply("filler-0", &[PATH], None)
        );
    }

    #[tokio::test]
    async fn conflicting_scopes_cannot_take_reserved_id() {
        let mut fixture = Fixture::new();
        let original = fixture.finish_empty("Original").await;
        for evicted in [false, true] {
            if evicted {
                fixture.fill_cache().await;
            }
            for (user, accounts) in [
                ("bob", vec![account(ACCOUNT)]),
                ("alice", vec![account("SIM-002")]),
                ("eve", vec![]),
            ] {
                assert_conflict(fixture.without_send(user, "original", accounts).await);
            }
            let expected = if evicted {
                reply(
                    "Original",
                    &[PATH],
                    Some("the reply is no longer kept; nothing was resent"),
                )
            } else {
                original.clone()
            };
            assert_eq!(
                fixture
                    .without_send("alice", "Original", vec![account(ACCOUNT)])
                    .await
                    .unwrap(),
                expected
            );
        }
    }

    #[tokio::test]
    async fn empty_scope_reserves_id_without_evicting_replies() {
        let mut fixture = Fixture::new();
        let original = fixture.finish_empty("Original").await;
        for n in 0..=FINISHED_LIMIT {
            let id = format!("empty-{n}");
            assert_eq!(
                fixture.without_send("eve", &id, vec![]).await.unwrap(),
                reply(&id, &[], None)
            );
        }
        assert_eq!(
            fixture
                .without_send("alice", "original", vec![account(ACCOUNT)])
                .await
                .unwrap(),
            original
        );
        for (user, accounts) in [("alice", vec![account(ACCOUNT)]), ("bob", vec![])] {
            assert_conflict(fixture.without_send(user, "EMPTY-0", accounts).await);
        }
        fixture.fill_cache().await;
        assert_eq!(
            fixture
                .without_send("eve", "EMPTY-0", vec![])
                .await
                .unwrap(),
            reply("empty-0", &[], None)
        );
        assert_conflict(
            fixture
                .without_send("alice", "empty-0", vec![account(ACCOUNT)])
                .await,
        );
    }

    #[tokio::test]
    async fn failed_queue_releases_id_and_scope() {
        let mut fixture = Fixture::new();
        // Attach a closed command channel so the actual send fails.
        drop(fixture.lines);
        let error = fixture
            .link
            .clx()
            .execute(
                &fixture.link,
                &fixture.orders,
                "alice",
                "failed",
                vec![account(ACCOUNT)],
                WAIT,
            )
            .await
            .unwrap_err();
        assert_eq!(error.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(error.code, "engine_unavailable");
        assert_eq!(
            error.message,
            "the engine link is down; the command was not forwarded"
        );
        fixture.lines = fixture.link.attach_for_test();
        assert_eq!(
            fixture.without_send("eve", "failed", vec![]).await.unwrap(),
            reply("failed", &[], None)
        );
        assert_conflict(
            fixture
                .without_send("alice", "failed", vec![account(ACCOUNT)])
                .await,
        );
    }

    #[tokio::test]
    async fn huge_deadline_ends_on_summary_or_link_loss() {
        for lost in [false, true] {
            let mut fixture = Fixture::new();
            let request = fixture.start("huge", Duration::MAX).await;
            let reason = if lost {
                fixture.link.clx().link_lost();
                Some("engine link lost before command_received and final clx_summary")
            } else {
                fixture.summary("huge", vec![], true);
                None
            };
            let expected = reply("huge", &[PATH], reason);
            assert_eq!(
                timeout(WAIT, request).await.unwrap().unwrap().unwrap(),
                expected
            );
            assert_eq!(
                fixture
                    .without_send("alice", "huge", vec![account(ACCOUNT)])
                    .await
                    .unwrap(),
                expected
            );
        }
    }

    fn position(target: &str, child: &str) -> ClxAction {
        ClxAction {
            account: ACCOUNT.into(),
            target: ClxTarget::Position,
            target_id: target.into(),
            symbol: "SYN".into(),
            child_command_id: child.into(),
            order_command_id: None,
        }
    }

    fn result(action: ClxAction, outcome: ClxOutcome, reason: &str) -> ClxResult {
        ClxResult {
            action,
            outcome,
            reason: Some(reason.into()),
        }
    }

    fn result_body(result: &ClxResult) -> Value {
        let mut body = json!(result.action);
        body["account"] = json!(PATH);
        body["outcome"] = json!(result.outcome);
        body["reason"] = json!(result.reason);
        body
    }

    fn tracked_children(book: &ClxBook) -> Vec<String> {
        let mut children: Vec<_> = book
            .lock()
            .closing_orders
            .keys()
            .map(|(_, child, _)| child.clone())
            .collect();
        children.sort();
        children
    }

    #[test]
    fn a_future_outcome_cannot_be_interpreted_as_success() {
        let mut wire = json!(EngineMessage::ClxSummary {
            incomplete_accounts: Vec::new(),
            command_id: "future".into(),
            results: vec![result(position("P", "close"), ClxOutcome::Closed, "closed")],
            last: true,
        });
        wire["results"][0]["outcome"] = json!("future_outcome");
        assert!(serde_json::from_value::<EngineMessage>(wire).is_err());
    }

    #[tokio::test]
    async fn own_outcomes_keep_summary_order_and_unanswered_plans_stay_unknown() {
        for incomplete in [false, true] {
            let mut fixture = Fixture::new();
            let request = fixture.start("own", WAIT).await;
            let unknown_owner = result(
                position("U", ""),
                ClxOutcome::LeftUnknownOwner,
                "owner unknown",
            );
            let external = result(position("E", ""), ClxOutcome::LeftExternal, "external");
            let owned = position("P", "close");
            fixture.plan(
                "own",
                vec![
                    external.action.clone(),
                    owned.clone(),
                    unknown_owner.action.clone(),
                ],
            );
            fixture.summary("own", vec![unknown_owner.clone()], false);
            let closed = result(owned.clone(), ClxOutcome::Closed, "closed");
            let mut final_results = vec![external.clone()];
            if !incomplete {
                final_results.push(closed.clone());
            }
            fixture.summary("own", final_results, !incomplete);
            let mut expected = reply("own", &[PATH], None);
            expected["results"] = json!([result_body(&unknown_owner), result_body(&external)]);
            if !incomplete {
                expected["results"]
                    .as_array_mut()
                    .unwrap()
                    .push(result_body(&closed));
            }
            if incomplete {
                fixture.link.clx().link_lost();
                let reason = "engine link lost before command_received and final clx_summary";
                expected["complete"] = json!(false);
                expected["reason"] = json!(reason);
                expected["results"]
                    .as_array_mut()
                    .unwrap()
                    .push(result_body(&result(
                        owned,
                        ClxOutcome::Unknown,
                        &format!("{reason}; nothing was resent"),
                    )));
            }
            assert_eq!(
                timeout(WAIT, request).await.unwrap().unwrap().unwrap(),
                expected
            );
            assert!(fixture.lines.try_recv().is_err());
        }
    }

    #[tokio::test]
    async fn replaced_plan_drops_old_child() {
        let mut fixture = Fixture::new();
        let request = fixture.start("clx", WAIT).await;
        fixture.plan("clx", vec![position("P-1", "old")]);
        assert_eq!(tracked_children(fixture.link.clx()), ["old"]);
        let replacement = position("P-1", "new");
        fixture.plan("clx", vec![replacement.clone()]);
        assert_eq!(tracked_children(fixture.link.clx()), ["new"]);
        let closed = result(replacement, ClxOutcome::Closed, "already closed");
        fixture.summary("clx", vec![closed.clone()], true);
        let mut expected = reply("clx", &[PATH], None);
        expected["results"] = json!([result_body(&closed)]);
        assert_eq!(
            timeout(WAIT, request).await.unwrap().unwrap().unwrap(),
            expected
        );
        assert!(tracked_children(fixture.link.clx()).is_empty());
        assert_eq!(
            fixture
                .without_send("alice", "clx", vec![account(ACCOUNT)])
                .await
                .unwrap(),
            expected
        );
    }

    #[tokio::test]
    async fn finished_summary_prunes_closes_without_future_events() {
        let mut fixture = Fixture::new();
        let request = fixture.start("clx", WAIT).await;
        let closed = result(
            position("P-1", "closed"),
            ClxOutcome::Closed,
            "already closed",
        );
        let rejected = result(
            position("P-2", "rejected"),
            ClxOutcome::Rejected,
            "close never submitted",
        );
        let unknown = result(
            position("P-3", "unknown"),
            ClxOutcome::Unknown,
            "no terminal answer",
        );
        fixture.plan(
            "clx",
            vec![
                closed.action.clone(),
                rejected.action.clone(),
                unknown.action.clone(),
            ],
        );
        fixture.summary("clx", vec![closed.clone()], false);
        fixture.summary("clx", vec![rejected.clone(), unknown.clone()], true);
        let mut expected = reply("clx", &[PATH], None);
        expected["results"] = json!([
            result_body(&closed),
            result_body(&rejected),
            result_body(&unknown)
        ]);
        assert_eq!(
            timeout(WAIT, request).await.unwrap().unwrap().unwrap(),
            expected
        );
        assert_eq!(tracked_children(fixture.link.clx()), ["unknown"]);
        fixture
            .link
            .clx()
            .closing_position(ACCOUNT, "unknown", "P-3");
        assert!(tracked_children(fixture.link.clx()).is_empty());
        assert_eq!(
            fixture
                .without_send("alice", "clx", vec![account(ACCOUNT)])
                .await
                .unwrap(),
            expected
        );
    }

    #[tokio::test]
    async fn interrupted_clx_prunes_resolved_actions_and_keeps_possible_late_events() {
        for lost in [false, true] {
            let mut fixture = Fixture::new();
            let request = fixture.start("clx", Duration::from_millis(50)).await;
            let closed = result(
                position("P-1", "closed"),
                ClxOutcome::Closed,
                "already closed",
            );
            let unanswered = position("P-2", "unanswered");
            fixture.plan("clx", vec![closed.action.clone(), unanswered.clone()]);
            fixture.summary("clx", vec![closed.clone()], false);
            let reason = if lost {
                fixture.link.clx().link_lost();
                "engine link lost before command_received and final clx_summary"
            } else {
                "deadline expired before command_received and final clx_summary"
            };
            let mut expected = reply("clx", &[PATH], Some(reason));
            let unknown = result(
                unanswered,
                ClxOutcome::Unknown,
                &format!("{reason}; nothing was resent"),
            );
            expected["results"] = json!([result_body(&closed), result_body(&unknown)]);
            assert_eq!(
                timeout(WAIT, request).await.unwrap().unwrap().unwrap(),
                expected
            );
            assert_eq!(tracked_children(fixture.link.clx()), ["unanswered"]);
            if lost {
                fixture
                    .link
                    .clx()
                    .closing_position(ACCOUNT, "unanswered", "P-2");
            } else {
                let new = position("P-2", "new");
                fixture.plan("clx", vec![new.clone()]);
                assert_eq!(tracked_children(fixture.link.clx()), ["new"]);
                fixture.summary(
                    "clx",
                    vec![result(new, ClxOutcome::Rejected, "close never submitted")],
                    true,
                );
            }
            assert!(tracked_children(fixture.link.clx()).is_empty());
            assert_eq!(
                fixture
                    .without_send("alice", "clx", vec![account(ACCOUNT)])
                    .await
                    .unwrap(),
                expected
            );
        }
    }

    #[tokio::test]
    async fn adopted_child_is_kept_for_another_clx_with_a_possible_late_event() {
        let mut fixture = Fixture::new();
        let first = fixture.start("first", WAIT).await;
        let second = fixture.start("second", WAIT).await;
        let action = position("P-1", "first.1");
        fixture.plan("first", vec![action.clone()]);
        fixture.plan("second", vec![action.clone()]);
        let offline = result(
            action.clone(),
            ClxOutcome::NotClosed,
            "execution client offline",
        );
        fixture.summary("second", vec![offline.clone()], true);
        let mut second_reply = reply("second", &[PATH], None);
        second_reply["results"] = json!([result_body(&offline)]);
        assert_eq!(
            timeout(WAIT, second).await.unwrap().unwrap().unwrap(),
            second_reply
        );
        let unknown = result(action, ClxOutcome::Unknown, "no terminal answer");
        fixture.summary("first", vec![unknown.clone()], true);
        let mut first_reply = reply("first", &[PATH], None);
        first_reply["results"] = json!([result_body(&unknown)]);
        assert_eq!(
            timeout(WAIT, first).await.unwrap().unwrap().unwrap(),
            first_reply
        );
        assert_eq!(tracked_children(fixture.link.clx()), ["first.1"]);
        fixture
            .link
            .clx()
            .closing_position(ACCOUNT, "first.1", "P-1");
        assert!(tracked_children(fixture.link.clx()).is_empty());
        assert_eq!(
            fixture
                .without_send("alice", "first", vec![account(ACCOUNT)])
                .await
                .unwrap(),
            first_reply
        );
        assert_eq!(
            fixture
                .without_send("alice", "second", vec![account(ACCOUNT)])
                .await
                .unwrap(),
            second_reply
        );
    }

    fn ctrader_account(id: &str, broker: &str, number: &str) -> DirAccount {
        let encoded_broker = broker.replace(' ', "%20");
        DirAccount {
            wire_id: id.into(),
            adapter: "cTrader".into(),
            broker: broker.into(),
            environment: "demo".into(),
            number: number.into(),
            oms: "hedging".into(),
            currency: "USD".into(),
            owner: "alice".into(),
            key: format!("adapter:/cTrader/{encoded_broker}/demo/{number}"),
            access_path: format!("/adapter/cTrader/{encoded_broker}/demo/{number}"),
            instruments: vec![],
        }
    }

    #[tokio::test]
    async fn incomplete_accounts_are_translated_named_in_reason_and_replayed() {
        let mut fixture = Fixture::new();
        let ct1 = ctrader_account("CT-1", "Fusion Markets", "10161651");
        let ct2 = ctrader_account("CT-2", "Demo Broker", "20202020");
        let accounts = vec![ct1.clone(), ct2.clone()];

        let link = fixture.link.clone();
        let orders = fixture.orders.clone();
        let start_accounts = accounts.clone();
        let request = tokio::spawn(async move {
            link.clx()
                .execute(&link, &orders, "alice", "inc-1", start_accounts, WAIT)
                .await
        });
        let line = timeout(WAIT, fixture.lines.recv()).await.unwrap().unwrap();
        assert_eq!(
            unexpiring(serde_json::from_str::<Value>(&line).unwrap()),
            json!({"v":1,"type":"panic_close","command_id":"inc-1","accounts":["CT-1","CT-2"]})
        );

        let closed = ClxResult {
            action: ClxAction {
                account: "CT-1".into(),
                target: ClxTarget::Position,
                target_id: "P-1".into(),
                symbol: "EURUSD".into(),
                child_command_id: "inc-1.1".into(),
                order_command_id: None,
            },
            outcome: ClxOutcome::Closed,
            reason: None,
        };
        fixture.apply(EngineMessage::ClxSummary {
            command_id: "inc-1".into(),
            results: vec![closed],
            incomplete_accounts: vec![
                tickbrew_proto::IncompleteAccount {
                    account: "CT-1".into(),
                    reason: "catching up after a lost link".into(),
                },
                tickbrew_proto::IncompleteAccount {
                    account: "CT-2".into(),
                    reason: "reconciliation incomplete".into(),
                },
            ],
            last: true,
        });

        let body = timeout(WAIT, request).await.unwrap().unwrap().unwrap();
        assert_eq!(body["complete"], false, "{body}");
        assert_eq!(
            body["incomplete_accounts"],
            json!([
                {"account": ct1.key, "reason": "catching up after a lost link"},
                {"account": ct2.key, "reason": "reconciliation incomplete"},
            ]),
            "{body}"
        );
        let reason = body["reason"].as_str().expect("reason must be present");
        assert!(reason.contains(&ct1.key), "reason must name ct1: {reason}");
        assert!(reason.contains(&ct2.key), "reason must name ct2: {reason}");
        assert!(
            !reason.contains("CT-1"),
            "reason must not leak wire id: {reason}"
        );
        assert!(
            !reason.contains("CT-2"),
            "reason must not leak wire id: {reason}"
        );

        // Replaying the same command_id and scope keeps incomplete_accounts, complete: false, and reason.
        let replayed = fixture
            .without_send("alice", "INC-1", accounts)
            .await
            .unwrap();
        assert_eq!(replayed, body);

        // Single incomplete account with empty results across multi-chunk summary still answers complete: false.
        let link = fixture.link.clone();
        let orders = fixture.orders.clone();
        let single_accounts = vec![ct1.clone()];
        let request = tokio::spawn(async move {
            link.clx()
                .execute(&link, &orders, "alice", "inc-2", single_accounts, WAIT)
                .await
        });
        let line = timeout(WAIT, fixture.lines.recv()).await.unwrap().unwrap();
        assert_eq!(
            unexpiring(serde_json::from_str::<Value>(&line).unwrap()),
            json!({"v":1,"type":"panic_close","command_id":"inc-2","accounts":["CT-1"]})
        );
        fixture.apply(EngineMessage::ClxSummary {
            command_id: "inc-2".into(),
            results: vec![],
            incomplete_accounts: vec![],
            last: false,
        });
        fixture.apply(EngineMessage::ClxSummary {
            command_id: "inc-2".into(),
            results: vec![],
            incomplete_accounts: vec![tickbrew_proto::IncompleteAccount {
                account: "CT-1".into(),
                reason: "catching up after a lost link".into(),
            }],
            last: true,
        });
        let single = timeout(WAIT, request).await.unwrap().unwrap().unwrap();
        assert_eq!(single["complete"], false, "{single}");
        assert_eq!(single["results"], json!([]));
        assert_eq!(
            single["incomplete_accounts"],
            json!([{"account": ct1.key, "reason": "catching up after a lost link"}])
        );
        assert!(
            single["reason"]
                .as_str()
                .is_some_and(|r| r.contains(&ct1.key) && !r.contains("CT-1")),
            "{single}"
        );
        assert_eq!(
            fixture
                .without_send("alice", "inc-2", vec![ct1])
                .await
                .unwrap(),
            single
        );
    }

    #[tokio::test]
    async fn incomplete_accounts_outside_request_keep_reply_incomplete_without_leaking_wire_id() {
        let mut fixture = Fixture::new();
        let ct1 = ctrader_account("CT-1", "Fusion Markets", "10161651");

        // Only an account outside the request is listed in incomplete_accounts.
        let link = fixture.link.clone();
        let orders = fixture.orders.clone();
        let start_accounts = vec![ct1.clone()];
        let request = tokio::spawn(async move {
            link.clx()
                .execute(&link, &orders, "alice", "out-only", start_accounts, WAIT)
                .await
        });
        let line = timeout(WAIT, fixture.lines.recv()).await.unwrap().unwrap();
        assert_eq!(
            unexpiring(serde_json::from_str::<Value>(&line).unwrap()),
            json!({"v":1,"type":"panic_close","command_id":"out-only","accounts":["CT-1"]})
        );
        fixture.apply(EngineMessage::ClxSummary {
            command_id: "out-only".into(),
            results: vec![],
            incomplete_accounts: vec![tickbrew_proto::IncompleteAccount {
                account: "CT-9".into(),
                reason: "catching up after a lost link".into(),
            }],
            last: true,
        });

        let only_outside = timeout(WAIT, request).await.unwrap().unwrap().unwrap();
        assert_eq!(only_outside["complete"], false, "{only_outside}");
        assert!(
            only_outside.get("incomplete_accounts").is_none(),
            "{only_outside}"
        );
        let reason = only_outside["reason"]
            .as_str()
            .expect("reason must be present");
        assert!(!reason.is_empty(), "{only_outside}");
        assert!(
            !only_outside.to_string().contains("CT-9"),
            "outside wire id must not appear in reply: {only_outside}"
        );
        assert_eq!(
            fixture
                .without_send("alice", "out-only", vec![ct1.clone()])
                .await
                .unwrap(),
            only_outside
        );

        // One known account beside the outside account: known account is named, CT-9 never appears.
        let link = fixture.link.clone();
        let orders = fixture.orders.clone();
        let start_accounts = vec![ct1.clone()];
        let request = tokio::spawn(async move {
            link.clx()
                .execute(
                    &link,
                    &orders,
                    "alice",
                    "out-and-known",
                    start_accounts,
                    WAIT,
                )
                .await
        });
        let line = timeout(WAIT, fixture.lines.recv()).await.unwrap().unwrap();
        assert_eq!(
            unexpiring(serde_json::from_str::<Value>(&line).unwrap()),
            json!({"v":1,"type":"panic_close","command_id":"out-and-known","accounts":["CT-1"]})
        );
        fixture.apply(EngineMessage::ClxSummary {
            command_id: "out-and-known".into(),
            results: vec![],
            incomplete_accounts: vec![
                tickbrew_proto::IncompleteAccount {
                    account: "CT-9".into(),
                    reason: "reconciliation incomplete".into(),
                },
                tickbrew_proto::IncompleteAccount {
                    account: "CT-1".into(),
                    reason: "catching up after a lost link".into(),
                },
            ],
            last: true,
        });

        let with_known = timeout(WAIT, request).await.unwrap().unwrap().unwrap();
        assert_eq!(with_known["complete"], false, "{with_known}");
        assert_eq!(
            with_known["incomplete_accounts"],
            json!([{"account": ct1.key, "reason": "catching up after a lost link"}]),
            "{with_known}"
        );
        let reason = with_known["reason"]
            .as_str()
            .expect("reason must be present");
        assert!(
            reason.contains(&ct1.key),
            "reason must name known account: {reason}"
        );
        assert!(
            !with_known.to_string().contains("CT-9"),
            "outside wire id must not appear in reply: {with_known}"
        );
        assert!(
            !with_known.to_string().contains("CT-1"),
            "wire id must not appear in reply: {with_known}"
        );
        assert_eq!(
            fixture
                .without_send("alice", "out-and-known", vec![ct1])
                .await
                .unwrap(),
            with_known
        );
    }

    #[tokio::test]
    async fn empty_incomplete_accounts_is_omitted_and_reply_stays_complete() {
        let mut fixture = Fixture::new();
        let body = fixture.finish_empty("clean-1").await;
        assert!(body.get("incomplete_accounts").is_none(), "{body}");
        assert_eq!(body["complete"], true, "{body}");
        assert!(body.get("reason").is_none(), "{body}");
    }

    #[tokio::test]
    async fn panic_close_during_replay_waits_and_handles_loss_deadline_and_duplicate() {
        let link = EngineLink::detached();
        let orders = std::sync::Arc::new(OrderBook::new(Hub::default()));
        link.set_replaying_for_test();

        // 1. Link lost while waiting for replay_done -> 503, nothing sent, id released.
        let l1 = link.clone();
        let o1 = orders.clone();
        let req_lost = tokio::spawn(async move {
            l1.clx()
                .execute(&l1, &o1, "alice", "clx-lost", vec![account(ACCOUNT)], WAIT)
                .await
        });
        tokio::task::yield_now().await;
        // Concurrent duplicate while waiting gets 409 conflict.
        let dup = link
            .clx()
            .execute(
                &link,
                &orders,
                "alice",
                "clx-lost",
                vec![account(ACCOUNT)],
                WAIT,
            )
            .await
            .unwrap_err();
        assert_eq!(dup.status, StatusCode::CONFLICT);
        link.set_lost_for_test();
        let err = timeout(WAIT, req_lost).await.unwrap().unwrap().unwrap_err();
        assert_eq!(err.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(err.code, "engine_unavailable");

        // 2. Deadline expires while still replaying -> 503, nothing sent, id released.
        link.set_replaying_for_test();
        let err = link
            .clx()
            .execute(
                &link,
                &orders,
                "alice",
                "clx-lost",
                vec![account(ACCOUNT)],
                Duration::from_millis(20),
            )
            .await
            .unwrap_err();
        assert_eq!(err.status, StatusCode::SERVICE_UNAVAILABLE);

        // 3. Replaying -> Live sends once and completes with summary.
        let l2 = link.clone();
        let o2 = orders.clone();
        let req_ok = tokio::spawn(async move {
            l2.clx()
                .execute(&l2, &o2, "alice", "clx-lost", vec![account(ACCOUNT)], WAIT)
                .await
        });
        tokio::task::yield_now().await;
        let mut lines = link.set_live_for_test();
        let sent = timeout(WAIT, lines.recv()).await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&sent).unwrap()["command_id"],
            "clx-lost"
        );
        link.clx().apply_engine(&EngineMessage::ClxSummary {
            command_id: "clx-lost".into(),
            results: vec![],
            incomplete_accounts: vec![],
            last: true,
        });
        let ok = timeout(WAIT, req_ok).await.unwrap().unwrap().unwrap();
        assert_eq!(ok["complete"], true);
        assert!(lines.try_recv().is_err());
    }

    #[tokio::test]
    async fn shutdown_finishes_pending_commands_like_link_lost() {
        let mut fixture = Fixture::new();
        let request = fixture.start("shut-1", Duration::from_secs(60)).await;
        fixture.plan("shut-1", vec![position("P-1", "shut-1.1")]);

        fixture.link.clx().shutdown();

        let body = timeout(Duration::from_millis(200), request)
            .await
            .expect("shutdown must answer pending callers promptly")
            .unwrap()
            .unwrap();
        assert_eq!(body["complete"], false, "{body}");
        assert!(
            body["reason"]
                .as_str()
                .is_some_and(|r| r.contains("engine link lost")),
            "{body}"
        );
        assert_eq!(body["results"][0]["outcome"], "unknown");
    }

    fn sent_within(line: &str, asked: u64, limit: Duration) {
        let line: Value = serde_json::from_str(line).unwrap();
        let at = line["expires_at"]
            .as_u64()
            .unwrap_or_else(|| panic!("no expires_at: {line}"));
        let limit = u64::try_from(limit.as_nanos()).unwrap();
        assert!(
            at >= asked + limit && at <= tickbrew_proto::host_clock_ns() + limit,
            "{line} asked at {asked}"
        );
    }

    #[tokio::test]
    async fn the_limit_is_the_shorter_of_the_reply_deadline_and_the_idle_timeout() {
        let mut fixture = Fixture::new();
        let idle = crate::link::LinkTiming::default().idle_timeout;
        for (id, deadline, limit) in [
            ("long", Duration::from_secs(60), idle),
            ("short", Duration::from_secs(2), Duration::from_secs(2)),
        ] {
            let link = fixture.link.clone();
            let orders = fixture.orders.clone();
            let asked = tickbrew_proto::host_clock_ns();
            let request = tokio::spawn(async move {
                link.clx()
                    .execute(
                        &link,
                        &orders,
                        "alice",
                        id,
                        vec![account(ACCOUNT)],
                        deadline,
                    )
                    .await
            });
            let line = timeout(WAIT, fixture.lines.recv()).await.unwrap().unwrap();
            sent_within(&line, asked, limit);
            fixture.summary(id, vec![], true);
            timeout(WAIT, request).await.unwrap().unwrap().unwrap();
        }
    }

    /// The test thread blocks, so the waiting task first runs when `Live` and the deadline are both past.
    #[tokio::test]
    async fn a_panic_close_that_waited_is_not_sent_past_its_deadline() {
        let link = EngineLink::detached();
        let orders = Arc::new(OrderBook::new(Hub::default()));
        link.set_replaying_for_test();
        let deadline = Duration::from_millis(50);
        let (l, o) = (link.clone(), orders.clone());
        let request = tokio::spawn(async move {
            l.clx()
                .execute(&l, &o, "alice", "late", vec![account(ACCOUNT)], deadline)
                .await
        });
        // Once for the request, once for the task that waits for `replay_done`.
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
        let mut lines = link.set_live_for_test();
        std::thread::sleep(deadline * 2);
        let error = timeout(WAIT, request).await.unwrap().unwrap().unwrap_err();
        assert_eq!(error.status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(lines.try_recv().is_err(), "sent past its deadline");
        assert!(
            orders.reserve_clx("late", vec![ACCOUNT.into()]),
            "the id was not released"
        );
    }

    /// A panic close that waited gets what is left of its own deadline, not a whole one.
    #[tokio::test]
    async fn a_panic_close_that_waited_expires_no_later_than_its_deadline() {
        let link = EngineLink::detached();
        let orders = Arc::new(OrderBook::new(Hub::default()));
        link.set_replaying_for_test();
        let deadline = Duration::from_secs(2);
        let waited = Duration::from_millis(100);
        let asked = tickbrew_proto::host_clock_ns();
        let (l, o) = (link.clone(), orders.clone());
        let request = tokio::spawn(async move {
            l.clx()
                .execute(&l, &o, "alice", "wait", vec![account(ACCOUNT)], deadline)
                .await
        });
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
        std::thread::sleep(waited);
        let ready = tickbrew_proto::host_clock_ns();
        let mut lines = link.set_live_for_test();
        let line = timeout(WAIT, lines.recv()).await.unwrap().unwrap();
        let line: Value = serde_json::from_str(&line).unwrap();
        let at = line["expires_at"].as_u64().expect("expires_at");
        let limit = u64::try_from(deadline.as_nanos()).unwrap();
        // Counted from the send it would be `ready + limit` or later.
        assert!(at > ready && at < ready + limit, "{line}");
        assert!(at >= asked + limit - 50_000_000, "{line}");
        request.abort();
    }

    #[tokio::test]
    async fn a_late_expired_answer_settles_the_reply_kept_for_retries() {
        let mut fixture = Fixture::new();
        let request = fixture.start("late", Duration::from_millis(20)).await;
        let first = timeout(WAIT, request).await.unwrap().unwrap().unwrap();
        assert_eq!(
            first["reason"],
            "deadline expired before command_received and final clx_summary"
        );
        fixture.apply(EngineMessage::Error {
            command_id: Some("late".into()),
            code: tickbrew_proto::ErrorCode::Expired,
            message: "too late".into(),
        });
        let retry = fixture
            .without_send("alice", "late", vec![account(ACCOUNT)])
            .await
            .unwrap();
        assert_eq!(retry, reply("late", &[PATH], Some("expired: too late")));
    }
}
