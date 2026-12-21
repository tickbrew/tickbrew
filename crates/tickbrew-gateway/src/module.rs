//! The module contract: a namespace module sits behind a path prefix and never sees an unauthorized request.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use axum::http::StatusCode;
use serde_json::Value;
use tokio::sync::broadcast;

use crate::{access::Requirement, error::ApiError};

/// Operations of the namespace (`docs/gateway-api-v1.md`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Read,
    Watch,
    Exec,
}

/// The authenticated caller, as established before dispatch.
#[derive(Debug, Clone)]
pub struct Caller {
    pub user: String,
}

/// Fan-out of live events to open watches, one broadcast channel per topic (for example `orders:SIM-001` or
/// `quote:SYN`) so that activity on one topic can never lag a watcher of another.
#[derive(Clone, Default)]
pub struct Hub {
    topics: Arc<Mutex<HashMap<String, broadcast::Sender<Arc<Value>>>>>,
}

impl Hub {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, broadcast::Sender<Arc<Value>>>> {
        self.topics.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Publishes to the watchers of `topic`; nobody watching is fine.
    pub fn publish(&self, topic: &str, value: Value) {
        if let Some(tx) = self.lock().get(topic) {
            let _ = tx.send(Arc::new(value));
        }
    }

    pub fn subscribe(&self, topic: &str) -> broadcast::Receiver<Arc<Value>> {
        self.lock()
            .entry(topic.to_owned())
            .or_insert_with(|| broadcast::channel(256).0)
            .subscribe()
    }
}

/// What a watch starts with, and the live messages it follows.
pub struct WatchSource {
    pub initial: Vec<Value>,
    pub rx: broadcast::Receiver<Arc<Value>>,
    /// Explicit conflation the watcher asked for (`conflate_ms`, validated by the module): at most one message
    /// per interval, the latest event, with `"conflated":k` for the k events it stands for. `None` is a raw
    /// watch: every event, in order.
    pub conflate_ms: Option<u64>,
}

/// Reply of an `exec`.
pub struct ExecReply {
    pub status: StatusCode,
    pub body: Value,
}

/// A namespace module. `requirement` only classifies the request; the central authorization decides, and only
/// then are `read`, `watch` or `exec` called.
#[async_trait]
pub trait Module: Send + Sync {
    /// Path prefix without a trailing slash, for example `/adapter`.
    fn prefix(&self) -> &'static str;

    /// What the caller must hold for `op` on `sub` (the canonical path after the prefix, empty or starting with
    /// `/`, every segment percent-encoded). `body` is the parsed `exec` body. Unknown paths are `not_found`.
    fn requirement(&self, sub: &str, op: Op, body: Option<&Value>)
    -> Result<Requirement, ApiError>;

    /// Minimum requirement checked before an exec body is parsed on `sub`; `Some` for owned or private
    /// subtrees so a caller without it gets 403 regardless of the body and cannot tell unknown ids apart.
    fn exec_precheck(&self, sub: &str) -> Option<Requirement>;

    /// Whether a rejected exec body is an invalid command for this resource.
    fn exec_body_rejection_is_invalid(&self, _sub: &str) -> bool {
        false
    }

    /// `query` is the raw query string of the request (without the `?`), empty when there is none.
    async fn read(&self, caller: &Caller, sub: &str, query: &str) -> Result<Value, ApiError>;

    async fn watch(&self, caller: &Caller, sub: &str) -> Result<WatchSource, ApiError>;

    /// A `watch` that also sees the raw query string of the upgrade request (without the `?`). Called after
    /// authorization. A module that takes no watch parameters keeps this default.
    async fn watch_with_query(
        &self,
        caller: &Caller,
        sub: &str,
        _query: &str,
    ) -> Result<WatchSource, ApiError> {
        self.watch(caller, sub).await
    }

    async fn exec(&self, caller: &Caller, sub: &str, body: Value) -> Result<ExecReply, ApiError>;
}
