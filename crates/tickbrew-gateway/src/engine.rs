//! `engine:/`: supervised engine process status (`read` and `watch` for every authenticated user)
//! and manual start (`exec {"op":"start"}`, installation administrators only).

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::http::StatusCode;
use serde_json::{Value, json};
use tokio::{sync::broadcast, task::JoinHandle};

use crate::{
    access::{AccessControl, Requirement},
    engine_process::{EngineProcess, EngineProcessControl},
    error::ApiError,
    module::{Caller, ExecReply, Module, Op, WatchSource},
};

struct WatchShared {
    latest: EngineProcess,
    admin_tx: broadcast::Sender<Arc<Value>>,
    user_tx: broadcast::Sender<Arc<Value>>,
}

/// Namespace module behind `/engine` (`engine:/`).
pub struct Engine {
    control: EngineProcessControl,
    access: Arc<AccessControl>,
    shared: Arc<Mutex<WatchShared>>,
    forwarder: JoinHandle<()>,
}

impl Drop for Engine {
    fn drop(&mut self) {
        self.forwarder.abort();
    }
}

fn visible_eq(a: &EngineProcess, b: &EngineProcess) -> bool {
    a.state == b.state
        && a.cause == b.cause
        && a.exits == b.exits
        && a.next_start_at == b.next_start_at
}

/// Public representation of `engine:/`. Never includes any path, argument, pid or log line.
fn snapshot(process: &EngineProcess, can_start: bool) -> Value {
    let mut obj = serde_json::Map::new();
    obj.insert("path".into(), json!("engine:/"));
    obj.insert("state".into(), json!(process.state));
    if let Some(cause) = &process.cause {
        obj.insert("cause".into(), json!(cause));
    }
    obj.insert("exits".into(), json!(process.exits));
    obj.insert("next_start_at".into(), json!(process.next_start_at));
    obj.insert("can_start".into(), json!(can_start));
    Value::Object(obj)
}

fn publish_if_changed(shared: &Mutex<WatchShared>, next: EngineProcess) {
    let mut guard = shared.lock().unwrap_or_else(|e| e.into_inner());
    if !visible_eq(&guard.latest, &next) {
        guard.latest = next.clone();
        let _ = guard.admin_tx.send(Arc::new(snapshot(&next, true)));
        let _ = guard.user_tx.send(Arc::new(snapshot(&next, false)));
    }
}

impl Engine {
    pub fn new(control: EngineProcessControl, access: Arc<AccessControl>) -> Self {
        let mut watch_rx = control.watch.clone();
        let initial = watch_rx.borrow_and_update().clone();
        let (admin_tx, _) = broadcast::channel(256);
        let (user_tx, _) = broadcast::channel(256);
        let shared = Arc::new(Mutex::new(WatchShared {
            latest: initial,
            admin_tx,
            user_tx,
        }));
        let shared_bg = Arc::clone(&shared);
        let forwarder = tokio::spawn(async move {
            while watch_rx.changed().await.is_ok() {
                let next = watch_rx.borrow_and_update().clone();
                publish_if_changed(&shared_bg, next);
            }
        });
        Self {
            control,
            access,
            shared,
            forwarder,
        }
    }

    fn can_start(&self, caller: &Caller) -> bool {
        self.access
            .authorize(&caller.user, "/engine", Requirement::Admin)
            .is_ok()
    }
}

#[async_trait]
impl Module for Engine {
    fn prefix(&self) -> &'static str {
        "/engine"
    }

    fn requirement(&self, sub: &str, op: Op, _: Option<&Value>) -> Result<Requirement, ApiError> {
        match (sub, op) {
            ("", Op::Read | Op::Watch) => Ok(Requirement::Public),
            ("", Op::Exec) => Ok(Requirement::Admin),
            _ => Err(ApiError::not_found("unknown engine path")),
        }
    }

    fn exec_precheck(&self, sub: &str) -> Option<Requirement> {
        match sub {
            "" => Some(Requirement::Admin),
            _ => None,
        }
    }

    async fn read(&self, caller: &Caller, sub: &str, _: &str) -> Result<Value, ApiError> {
        if !sub.is_empty() {
            return Err(ApiError::not_found("unknown engine path"));
        }
        let current = self.control.watch.borrow().clone();
        Ok(snapshot(&current, self.can_start(caller)))
    }

    async fn watch(&self, caller: &Caller, sub: &str) -> Result<WatchSource, ApiError> {
        if !sub.is_empty() {
            return Err(ApiError::not_found("unknown engine path"));
        }
        let can_start = self.can_start(caller);
        let current = self.control.watch.borrow().clone();
        let mut guard = self.shared.lock().unwrap_or_else(|e| e.into_inner());
        if !visible_eq(&guard.latest, &current) {
            guard.latest = current.clone();
            let _ = guard.admin_tx.send(Arc::new(snapshot(&current, true)));
            let _ = guard.user_tx.send(Arc::new(snapshot(&current, false)));
        }
        let rx = if can_start {
            guard.admin_tx.subscribe()
        } else {
            guard.user_tx.subscribe()
        };
        let initial = vec![snapshot(&guard.latest, can_start)];
        Ok(WatchSource {
            initial,
            rx,
            conflate_ms: None,
        })
    }

    async fn exec(&self, caller: &Caller, sub: &str, body: Value) -> Result<ExecReply, ApiError> {
        if !sub.is_empty() {
            return Err(ApiError::not_found("unknown engine path"));
        }
        let obj = body
            .as_object()
            .ok_or_else(|| ApiError::invalid("body must be a JSON object"))?;
        match obj.get("op").and_then(Value::as_str) {
            Some("start") => {}
            Some("grant") => {
                return Err(ApiError::grant_not_supported(
                    "grants are not supported on engine:/",
                ));
            }
            _ => return Err(ApiError::invalid("op must be \"start\"")),
        }
        if obj.len() != 1 {
            return Err(ApiError::invalid("start takes no extra fields"));
        }
        self.control
            .handle
            .start()
            .await
            .map_err(|refused| ApiError::conflict(refused.reason))?;
        let current = self.control.watch.borrow().clone();
        Ok(ExecReply {
            status: StatusCode::OK,
            body: snapshot(&current, self.can_start(caller)),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::time::Duration;

    use super::*;
    use crate::engine_process::{self, EngineExit, EngineProcessState};

    #[tokio::test]
    async fn watch_gives_each_caller_their_own_can_start_and_streams_changes() {
        let (sup, control) = engine_process::channel(EngineProcess {
            state: EngineProcessState::Running,
            cause: None,
            exits: Vec::new(),
            next_start_at: None,
            pid: Some(100),
        });
        let access = Arc::new(AccessControl::with_administrators(
            HashMap::new(),
            ["ops".to_owned()],
        ));
        let module = Engine::new(control, access);

        let admin = Caller { user: "ops".into() };
        let viewer = Caller {
            user: "viewer".into(),
        };

        let mut admin_watch = module.watch(&admin, "").await.unwrap();
        let mut viewer_watch = module.watch(&viewer, "").await.unwrap();

        assert_eq!(admin_watch.initial.len(), 1);
        assert_eq!(admin_watch.initial[0]["path"], "engine:/");
        assert_eq!(admin_watch.initial[0]["state"], "running");
        assert_eq!(admin_watch.initial[0]["can_start"], true);
        assert!(admin_watch.initial[0].get("cause").is_none());
        assert!(admin_watch.initial[0].get("pid").is_none());

        assert_eq!(viewer_watch.initial.len(), 1);
        assert_eq!(viewer_watch.initial[0]["state"], "running");
        assert_eq!(viewer_watch.initial[0]["can_start"], false);

        // Changing only pid emits no duplicate frame.
        let _ = sup.state.send_replace(EngineProcess {
            state: EngineProcessState::Running,
            cause: None,
            exits: Vec::new(),
            next_start_at: None,
            pid: Some(200),
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(50), admin_watch.rx.recv())
                .await
                .is_err()
        );

        // Visible state change delivers each caller's own `can_start`.
        let _ = sup.state.send_replace(EngineProcess {
            state: EngineProcessState::Stopped,
            cause: Some("engine exited 3 times within 10 minutes".into()),
            exits: vec![EngineExit::signaled(10, 9)],
            next_start_at: None,
            pid: None,
        });

        let a_msg = tokio::time::timeout(Duration::from_secs(1), admin_watch.rx.recv())
            .await
            .unwrap()
            .unwrap();
        let v_msg = tokio::time::timeout(Duration::from_secs(1), viewer_watch.rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(a_msg["state"], "stopped");
        assert_eq!(a_msg["cause"], "engine exited 3 times within 10 minutes");
        assert_eq!(a_msg["can_start"], true);
        assert!(a_msg.get("pid").is_none());

        assert_eq!(v_msg["state"], "stopped");
        assert_eq!(v_msg["cause"], "engine exited 3 times within 10 minutes");
        assert_eq!(v_msg["can_start"], false);
        assert!(v_msg.get("pid").is_none());
    }
}
