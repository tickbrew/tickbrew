//! `engine:/` status store, session-wide background feed, and manual `start_engine` operation
//! (`docs/gateway-api-v1.md` § `engine:/`).

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use serde_json::{Value, json};
use tokio::task::JoinHandle;

use crate::{
    ApiError, Client, ClientError, HttpReply, PostError, StreamStatus, Transport, Waits,
    WatchEvent, follow, path::request_path, types::EngineStatus,
};

/// Canonical namespace path of the supervised engine resource.
pub const ENGINE_PATH: &str = "engine:/";

/// Default timeout for [`Client::start_engine`], matching `tickbrew engine-start`.
pub const ENGINE_START_LIMIT: Duration = Duration::from_secs(10);

/// Cheap snapshot of the `engine:/` watch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineView {
    pub path: String,
    pub status: StreamStatus,
    pub engine: Option<Arc<EngineStatus>>,
}

impl EngineView {
    /// Current engine status when the watch is `Current`; `None` when loading, unsupported (`404`),
    /// lost, or failed.
    pub fn current(&self) -> Option<&EngineStatus> {
        if self.status.is_current() {
            self.engine.as_deref()
        } else {
            None
        }
    }

    /// True when the Gateway reported `404` for `engine:/` (resource not supported: "not known").
    pub fn is_not_found(&self) -> bool {
        matches!(
            self.status,
            StreamStatus::NotAvailable {
                cause: ClientError::NotFound(_)
            }
        )
    }
}

/// Pure store for the session-wide `engine:/` watch (no I/O).
pub struct EngineStore {
    path: String,
    status: StreamStatus,
    engine: Option<Arc<EngineStatus>>,
}

impl Default for EngineStore {
    fn default() -> Self {
        Self::new()
    }
}

impl EngineStore {
    pub fn new() -> Self {
        Self {
            path: ENGINE_PATH.to_owned(),
            status: StreamStatus::Loading,
            engine: None,
        }
    }

    pub fn view(&self) -> EngineView {
        EngineView {
            path: self.path.clone(),
            status: self.status.clone(),
            engine: self.engine.as_ref().map(Arc::clone),
        }
    }

    /// Applies one [`WatchEvent`]; returns `true` when state changed.
    pub fn apply(&mut self, event: WatchEvent) -> bool {
        match event {
            WatchEvent::Open => false,
            WatchEvent::Resyncing { cause, .. } => {
                let next = StreamStatus::LinkLost { cause };
                let changed = self.status != next;
                self.status = next;
                changed
            }
            WatchEvent::NotAvailable { cause, .. } => {
                // A Gateway without `engine:/` (`404`) means "not known" and shows nothing.
                let dropped = if matches!(cause, ClientError::NotFound(_)) {
                    self.engine.take().is_some()
                } else {
                    false
                };
                let next = StreamStatus::NotAvailable { cause };
                let changed = dropped || self.status != next;
                self.status = next;
                changed
            }
            WatchEvent::Renamed { to, .. } => {
                self.path = to.clone();
                let next = StreamStatus::LinkLost {
                    cause: ClientError::Renamed { path: Some(to) },
                };
                let changed = self.status != next;
                self.status = next;
                changed
            }
            WatchEvent::Forbidden => {
                let changed =
                    self.engine.take().is_some() || self.status != StreamStatus::Forbidden;
                self.status = StreamStatus::Forbidden;
                changed
            }
            WatchEvent::Removed => {
                let changed = self.engine.take().is_some() || self.status != StreamStatus::Removed;
                self.status = StreamStatus::Removed;
                changed
            }
            WatchEvent::Failed(cause) => {
                let next = StreamStatus::Failed { cause };
                let changed = self.status != next;
                self.status = next;
                changed
            }
            WatchEvent::Message(value) => match decode_engine_status(value) {
                Ok(status) => {
                    self.engine = Some(Arc::new(status));
                    self.status = StreamStatus::Current;
                    true
                }
                Err(cause) => {
                    self.status = StreamStatus::Failed { cause };
                    true
                }
            },
        }
    }
}

fn decode_engine_status(value: Value) -> Result<EngineStatus, ClientError> {
    let status: EngineStatus =
        serde_json::from_value(value).map_err(|e| ClientError::Decode(e.to_string()))?;
    if !status.path.is_empty() && status.path != ENGINE_PATH {
        return Err(ClientError::Decode(format!(
            "expected path {ENGINE_PATH:?}, got {:?}",
            status.path
        )));
    }
    Ok(status)
}

/// Runs the session-wide supervised `engine:/` watch (one per Gateway connection, not per account).
/// Dropping it aborts its task and closes the socket.
pub struct EngineFeed {
    store: Arc<Mutex<EngineStore>>,
    task: JoinHandle<()>,
}

impl EngineFeed {
    /// Starts watching `engine:/` on the current tokio runtime. `on_change` is called outside the
    /// store lock after each change so the UI can request a repaint.
    pub fn start<T, F>(client: Arc<Client<T>>, waits: Waits, on_change: F) -> Self
    where
        T: Transport + Send + Sync + 'static,
        T::Stream: 'static,
        F: Fn() + Send + Sync + 'static,
    {
        let store = Arc::new(Mutex::new(EngineStore::new()));
        let mut watch = follow(client, ENGINE_PATH, None, waits);
        let store_task = Arc::clone(&store);
        let task = tokio::spawn(async move {
            while let Some(event) = watch.next().await {
                let changed = {
                    let mut guard = store_task.lock().unwrap_or_else(|e| e.into_inner());
                    guard.apply(event)
                };
                if changed {
                    on_change();
                }
            }
        });
        Self { store, task }
    }

    /// Cheap snapshot of the engine status store.
    pub fn view(&self) -> EngineView {
        self.store.lock().unwrap_or_else(|e| e.into_inner()).view()
    }
}

impl Drop for EngineFeed {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Typed result of [`Client::start_engine`] (`POST /v1/ns/engine {"op":"start"}`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartEngineOutcome {
    /// The Gateway accepted the start (`200`) and returned the updated `engine:/` snapshot.
    Started(EngineStatus),
    /// The Gateway refused the start with a typed contract error (`code` and `message`).
    Refused { code: String, message: String },
    /// No conclusive answer came back (lost reply, timeout, unreachable, or non-contract reply).
    /// Nothing is repeated automatically.
    Unknown { cause: String },
}

impl<T: Transport> Client<T> {
    /// Sends `POST /v1/ns/engine` with `{"op":"start"}` once using [`ENGINE_START_LIMIT`].
    /// Never retried automatically.
    pub async fn start_engine(&self) -> StartEngineOutcome {
        self.start_engine_with_limit(ENGINE_START_LIMIT).await
    }

    /// Sends `POST /v1/ns/engine` with `{"op":"start"}` once with a custom timeout `limit`.
    /// Never retried automatically.
    pub async fn start_engine_with_limit(&self, limit: Duration) -> StartEngineOutcome {
        let path = match request_path(ENGINE_PATH) {
            Ok(path) => path,
            Err(e) => {
                return StartEngineOutcome::Unknown {
                    cause: e.to_string(),
                };
            }
        };
        let body = json!({"op": "start"}).to_string();
        match self
            .transport
            .post(&self.target(&path), body.into_bytes(), limit)
            .await
        {
            Ok(reply) => outcome_of(&reply),
            Err(PostError::NotSent(e) | PostError::Lost(e)) => StartEngineOutcome::Unknown {
                cause: e.to_string(),
            },
        }
    }
}

fn outcome_of(reply: &HttpReply) -> StartEngineOutcome {
    let error = ApiError::from_body(&reply.body);
    let refused = !error.code.is_empty()
        && match reply.status {
            400 | 401 | 403 | 404 | 409 => true,
            503 => error.code == "engine_unavailable",
            _ => false,
        };
    if refused {
        return StartEngineOutcome::Refused {
            code: error.code,
            message: error.message,
        };
    }
    if reply.status == 200 {
        match parse_started_reply(&reply.body) {
            Ok(status) => StartEngineOutcome::Started(status),
            Err(cause) => StartEngineOutcome::Unknown { cause },
        }
    } else {
        StartEngineOutcome::Unknown {
            cause: format!("unexpected reply (HTTP {})", reply.status),
        }
    }
}

fn parse_started_reply(body: &[u8]) -> Result<EngineStatus, String> {
    let status: EngineStatus =
        serde_json::from_slice(body).map_err(|_| "the reply is not the contract's".to_owned())?;
    if status.path != ENGINE_PATH {
        return Err("the reply is not for engine:/".to_owned());
    }
    Ok(status)
}
