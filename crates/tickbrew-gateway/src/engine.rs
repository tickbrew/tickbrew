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

impl WatchShared {
    fn new(initial: EngineProcess) -> Self {
        let (admin_tx, _) = broadcast::channel(256);
        let (user_tx, _) = broadcast::channel(256);
        Self {
            latest: initial,
            admin_tx,
            user_tx,
        }
    }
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

fn publish_locked(guard: &mut WatchShared, next: EngineProcess) {
    if !visible_eq(&guard.latest, &next) {
        guard.latest = next.clone();
        let _ = guard.admin_tx.send(Arc::new(snapshot(&next, true)));
        let _ = guard.user_tx.send(Arc::new(snapshot(&next, false)));
    }
}

fn sync_state(
    shared: &Mutex<WatchShared>,
    read_state: impl FnOnce() -> EngineProcess,
) -> EngineProcess {
    let mut guard = shared.lock().unwrap_or_else(|e| e.into_inner());
    let current = read_state();
    publish_locked(&mut guard, current);
    guard.latest.clone()
}

fn open_watch(
    shared: &Mutex<WatchShared>,
    can_start: bool,
    read_state: impl FnOnce() -> EngineProcess,
) -> WatchSource {
    let mut guard = shared.lock().unwrap_or_else(|e| e.into_inner());
    let current = read_state();
    publish_locked(&mut guard, current);
    let rx = if can_start {
        guard.admin_tx.subscribe()
    } else {
        guard.user_tx.subscribe()
    };
    let initial = vec![snapshot(&guard.latest, can_start)];
    WatchSource {
        initial,
        rx,
        conflate_ms: None,
    }
}

impl Engine {
    pub fn new(control: EngineProcessControl, access: Arc<AccessControl>) -> Self {
        let mut watch_rx = control.watch.clone();
        let initial = watch_rx.borrow_and_update().clone();
        let shared = Arc::new(Mutex::new(WatchShared::new(initial)));
        let shared_bg = Arc::clone(&shared);
        let forwarder = tokio::spawn(async move {
            while watch_rx.changed().await.is_ok() {
                sync_state(&shared_bg, || watch_rx.borrow_and_update().clone());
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
        let current = sync_state(&self.shared, || self.control.watch.borrow().clone());
        Ok(snapshot(&current, self.can_start(caller)))
    }

    async fn watch(&self, caller: &Caller, sub: &str) -> Result<WatchSource, ApiError> {
        if !sub.is_empty() {
            return Err(ApiError::not_found("unknown engine path"));
        }
        let can_start = self.can_start(caller);
        Ok(open_watch(&self.shared, can_start, || {
            self.control.watch.borrow().clone()
        }))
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
        let current = sync_state(&self.shared, || self.control.watch.borrow().clone());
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
            cause: Some("engine exited with configuration error (exit 2)".into()),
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
        assert_eq!(
            a_msg["cause"],
            "engine exited with configuration error (exit 2)"
        );
        assert_eq!(a_msg["can_start"], true);
        assert!(a_msg.get("pid").is_none());

        assert_eq!(v_msg["state"], "stopped");
        assert_eq!(
            v_msg["cause"],
            "engine exited with configuration error (exit 2)"
        );
        assert_eq!(v_msg["can_start"], false);
        assert!(v_msg.get("pid").is_none());
    }

    #[test]
    fn watch_reads_state_under_lock_so_latest_never_reverts() {
        let state_a = EngineProcess {
            state: EngineProcessState::Starting,
            cause: None,
            exits: Vec::new(),
            next_start_at: None,
            pid: Some(100),
        };
        let state_b = EngineProcess {
            state: EngineProcessState::Running,
            cause: None,
            exits: Vec::new(),
            next_start_at: None,
            pid: Some(100),
        };
        let (sup, control) = engine_process::channel(state_a.clone());
        let mut forward_rx = control.watch.clone();
        let _ = forward_rx.borrow_and_update();
        let shared = Mutex::new(WatchShared::new(state_a));

        let mut existing = open_watch(&shared, true, || control.watch.borrow().clone());
        assert_eq!(existing.initial[0]["state"], "starting");

        let mut interleaved = false;
        let mut new_watch = open_watch(&shared, true, || {
            let seen = control.watch.borrow().clone();
            // If `shared` is unlocked while reading `control.watch`, the supervisor can
            // publish B and the forwarder can spread B before `open_watch` locks `shared`.
            let lock_was_free = shared.try_lock().is_ok();
            if lock_was_free {
                let _ = sup.state.send_replace(state_b.clone());
                sync_state(&shared, || forward_rx.borrow_and_update().clone());
                interleaved = true;
            }
            seen
        });

        assert!(
            !interleaved,
            "open_watch read control.watch before locking shared; latest={:?}, existing_frames={:?}, new_initial={:?}",
            shared.lock().unwrap().latest.state,
            std::iter::from_fn(|| existing.rx.try_recv().ok())
                .map(|frame| frame["state"].clone())
                .collect::<Vec<_>>(),
            new_watch.initial[0]["state"],
        );
        assert_eq!(new_watch.initial[0]["state"], "starting");
        assert!(existing.rx.try_recv().is_err());

        // Publishing B afterwards advances `latest` once and delivers B to both watches.
        let _ = sup.state.send_replace(state_b);
        sync_state(&shared, || forward_rx.borrow_and_update().clone());

        assert_eq!(
            shared.lock().unwrap().latest.state,
            EngineProcessState::Running
        );
        assert_eq!(existing.rx.try_recv().unwrap()["state"], "running");
        assert!(existing.rx.try_recv().is_err());
        assert_eq!(new_watch.rx.try_recv().unwrap()["state"], "running");
        assert!(new_watch.rx.try_recv().is_err());
    }

    #[test]
    fn sync_state_reads_under_lock_so_forwarder_cannot_revert_latest() {
        let state_a = EngineProcess {
            state: EngineProcessState::Starting,
            cause: None,
            exits: Vec::new(),
            next_start_at: None,
            pid: Some(100),
        };
        let state_b = EngineProcess {
            state: EngineProcessState::Running,
            cause: None,
            exits: Vec::new(),
            next_start_at: None,
            pid: Some(100),
        };
        let state_c = EngineProcess {
            state: EngineProcessState::Stopped,
            cause: Some("engine exited with configuration error (exit 2)".into()),
            exits: vec![EngineExit::signaled(10, 9)],
            next_start_at: None,
            pid: None,
        };
        let (sup, control) = engine_process::channel(state_a.clone());
        let mut forward_rx = control.watch.clone();
        let _ = forward_rx.borrow_and_update();
        let shared = Mutex::new(WatchShared::new(state_a));

        let mut existing = open_watch(&shared, false, || control.watch.borrow().clone());
        assert_eq!(existing.initial[0]["state"], "starting");

        let _ = sup.state.send_replace(state_b);
        let mut interleaved = false;
        let synced = sync_state(&shared, || {
            let seen = forward_rx.borrow_and_update().clone();
            // If `shared` is unlocked while reading `forward_rx`, the supervisor can publish C
            // and a concurrent watch can spread C before the forwarder locks `shared`.
            let lock_was_free = shared.try_lock().is_ok();
            if lock_was_free {
                let _ = sup.state.send_replace(state_c.clone());
                let _ = open_watch(&shared, false, || control.watch.borrow().clone());
                interleaved = true;
            }
            seen
        });

        assert!(
            !interleaved,
            "sync_state read watch before locking shared; synced={:?}, latest={:?}, existing_frames={:?}",
            synced.state,
            shared.lock().unwrap().latest.state,
            std::iter::from_fn(|| existing.rx.try_recv().ok())
                .map(|frame| frame["state"].clone())
                .collect::<Vec<_>>(),
        );
        assert_eq!(synced.state, EngineProcessState::Running);
        assert_eq!(existing.rx.try_recv().unwrap()["state"], "running");
        assert!(existing.rx.try_recv().is_err());

        // Subsequent C read via `sync_state` (as in `Module::read`) advances monotonically.
        let _ = sup.state.send_replace(state_c);
        let read_state = sync_state(&shared, || control.watch.borrow().clone());
        assert_eq!(read_state.state, EngineProcessState::Stopped);
        assert_eq!(existing.rx.try_recv().unwrap()["state"], "stopped");
        assert!(existing.rx.try_recv().is_err());

        // Forwarder catching up to C afterwards emits no duplicate.
        let caught_up = sync_state(&shared, || forward_rx.borrow_and_update().clone());
        assert_eq!(caught_up.state, EngineProcessState::Stopped);
        assert!(existing.rx.try_recv().is_err());
    }
}
