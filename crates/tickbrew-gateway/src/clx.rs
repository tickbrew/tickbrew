//! Panic-close replies follow the engine's plan and summary. The HTTP request may disappear while the
//! command is running, so the link owns the waiter and its deadline.

use std::{
    collections::{HashMap, VecDeque},
    sync::Mutex,
    time::Duration,
};

use serde_json::{Value, json};
use tickbrew_proto::{
    ClxAction, ClxOutcome, ClxResult, ClxTarget, EngineMessage, GatewayMessage, encode_gateway,
};
use tokio::sync::oneshot;

use crate::{directory::DirAccount, error::ApiError, link::EngineLink, orders::OrderBook};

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
}

struct Pending {
    id: String,
    scope: Scope,
    actions: Vec<ClxAction>,
    results: Vec<ClxResult>,
    received: bool,
    generation: u64,
    reply: oneshot::Sender<Value>,
    timer: Option<tokio::task::JoinHandle<()>>,
}

fn same_target(a: &ClxAction, b: &ClxAction) -> bool {
    a.account == b.account && a.target == b.target && a.target_id == b.target_id
}

impl Pending {
    fn plan(&mut self, actions: &[ClxAction]) {
        for action in actions {
            if let Some(previous) = self.actions.iter_mut().find(|a| same_target(a, action)) {
                *previous = action.clone();
            } else {
                self.actions.push(action.clone());
            }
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
                let path = self.scope.path(&r.action.account)?;
                let mut result = json!(r.action);
                result["account"] = json!(path);
                result["outcome"] = json!(r.outcome);
                if let Some(reason) = &r.reason {
                    result["reason"] = json!(reason);
                }
                Some(result)
            })
            .collect();
        let mut body = json!({
            "command_id": self.id,
            "accounts": self.scope.accounts.iter().map(|(_, path)| path).collect::<Vec<_>>(),
            "complete": reason.is_none(),
            "results": results,
        });
        if let Some(reason) = reason {
            body["reason"] = json!(reason);
        }
        let _ = self.reply.send(body.clone());
        Finished {
            id: self.id.to_ascii_lowercase(),
            scope: self.scope,
            body,
        }
    }
}

struct Finished {
    id: String,
    scope: Scope,
    body: Value,
}

#[derive(Default)]
struct Inner {
    pending: HashMap<String, Pending>,
    generation: u64,
    finished: VecDeque<Finished>,
    // Plan metadata for closing orders that have yet to emit their first event. Keep it even if
    // the HTTP reply times out, so late engine events can still be projected.
    closing_orders: HashMap<(String, String), String>,
}

impl Inner {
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
        orders: &OrderBook,
        user: &str,
        id: &str,
        accounts: Vec<DirAccount>,
        deadline: Duration,
    ) -> Result<Value, ApiError> {
        let key = id.to_ascii_lowercase();
        let scope = Scope {
            user: user.to_owned(),
            accounts: accounts.into_iter().map(|a| (a.wire_id, a.key)).collect(),
        };
        let receiver = {
            let mut inner = self.lock();
            let conflict =
                || ApiError::conflict("command_id is already in use for another command");
            if inner.pending.contains_key(&key) {
                return Err(ApiError::conflict(
                    "panic_close with this command_id is in flight",
                ));
            }
            if let Some(finished) = inner.finished.iter().find(|f| f.id == key) {
                return if finished.scope == scope {
                    Ok(finished.body.clone())
                } else {
                    Err(conflict())
                };
            }
            let line = if scope.accounts.is_empty() {
                None
            } else {
                Some(
                    encode_gateway(&GatewayMessage::PanicClose {
                        command_id: id.to_owned(),
                        accounts: scope
                            .accounts
                            .iter()
                            .map(|(wire, _)| wire.clone())
                            .collect(),
                    })
                    .map_err(|e| {
                        ApiError::invalid(format!("the command is too large for the engine: {e}"))
                    })?,
                )
            };
            // Reserve against submit, close, cancel and modify under the order book's command-id lock.
            let newly_reserved = orders.reserve_clx(&key).ok_or_else(conflict)?;
            let (reply, receiver) = oneshot::channel();
            inner.generation += 1;
            let generation = inner.generation;
            inner.pending.insert(
                key.clone(),
                Pending {
                    id: id.to_owned(),
                    scope,
                    actions: Vec::new(),
                    results: Vec::new(),
                    received: false,
                    generation,
                    reply,
                    timer: None,
                },
            );
            if let Some(line) = line {
                if !link.send_line(line) {
                    inner.pending.remove(&key);
                    if newly_reserved {
                        orders.release_clx(&key);
                    }
                    return Err(ApiError::engine_unavailable(
                        "the engine link is down; the command was not forwarded",
                    ));
                }
                let clx = link.clone();
                let id = key.clone();
                // This timer owns the command's lifetime even when the HTTP client disconnects.
                let deadline = tokio::time::Instant::now() + deadline;
                let timer = tokio::spawn(async move {
                    tokio::time::sleep_until(deadline).await;
                    clx.clx().deadline(&id, generation);
                });
                inner.pending.get_mut(&key).expect("just inserted").timer = Some(timer);
            } else {
                inner.finish(&key, None);
            }
            receiver
        };
        Ok(receiver
            .await
            .expect("CLX waiter is finished by the link or its deadline"))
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
            } if client_order_id.is_empty() => {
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
                for action in actions {
                    if action.target == ClxTarget::Position {
                        inner.closing_orders.insert(
                            (
                                action.account.clone(),
                                action.child_command_id.to_ascii_lowercase(),
                            ),
                            action.target_id.clone(),
                        );
                    }
                }
                if let Some(pending) = inner.pending.get_mut(&command_id.to_ascii_lowercase()) {
                    pending.plan(actions);
                }
                true
            }
            EngineMessage::ClxSummary {
                command_id,
                results,
                last,
            } => {
                for result in results {
                    if result.outcome == ClxOutcome::NotClosed {
                        inner.closing_orders.remove(&(
                            result.action.account.clone(),
                            result.action.child_command_id.to_ascii_lowercase(),
                        ));
                    }
                }
                let id = command_id.to_ascii_lowercase();
                if let Some(pending) = inner.pending.get_mut(&id) {
                    pending.results.extend_from_slice(results);
                    if *last {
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
                    return false;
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

    pub fn closing_position(&self, account: &str, child: &str) -> Option<String> {
        self.lock()
            .closing_orders
            .remove(&(account.to_owned(), child.to_ascii_lowercase()))
    }
}
