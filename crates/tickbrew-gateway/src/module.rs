//! The module contract: a namespace module sits behind a path prefix and never sees an unauthorized request.

use std::sync::Arc;

use async_trait::async_trait;
use axum::http::StatusCode;
use serde_json::Value;
use tokio::sync::broadcast;

use crate::{access::Requirement, error::ApiError};

/// Operations of the namespace (`docs/gateway-api-v0.md`).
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

/// One live event on a topic (for example `orders:SIM-001` or `quote:SYN`).
#[derive(Debug)]
pub struct Event {
    pub topic: String,
    pub value: Value,
}

/// Fan-out of live events to every open watch; each watch filters by its own topic.
#[derive(Clone)]
pub struct Hub {
    tx: broadcast::Sender<Arc<Event>>,
}

impl Default for Hub {
    fn default() -> Self {
        Self {
            tx: broadcast::channel(1024).0,
        }
    }
}

impl Hub {
    pub fn publish(&self, topic: String, value: Value) {
        // No receivers is fine: nobody is watching.
        let _ = self.tx.send(Arc::new(Event { topic, value }));
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Arc<Event>> {
        self.tx.subscribe()
    }
}

/// What a watch starts with, and which topic it follows.
pub struct WatchSource {
    pub initial: Vec<Value>,
    pub topic: String,
    pub rx: broadcast::Receiver<Arc<Event>>,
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
    /// Path prefix without a trailing slash, for example `/market`.
    fn prefix(&self) -> &'static str;

    /// What the caller must hold for `op` on `sub` (the path after the prefix, empty or starting with `/`).
    /// `body` is the parsed `exec` body. Unknown paths are `not_found`.
    fn requirement(&self, sub: &str, op: Op, body: Option<&Value>)
    -> Result<Requirement, ApiError>;

    async fn read(&self, caller: &Caller, sub: &str) -> Result<Value, ApiError>;

    async fn watch(&self, caller: &Caller, sub: &str) -> Result<WatchSource, ApiError>;

    async fn exec(&self, caller: &Caller, sub: &str, body: Value) -> Result<ExecReply, ApiError>;
}
