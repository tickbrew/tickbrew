//! Supervised engine process state and control channel.
//!
//! This module holds only state types and channels; process management lives in `tickbrew` (`serve`).

use std::fmt;

use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot, watch};

/// Lifecycle state of the engine process as seen by the Gateway.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EngineProcessState {
    /// The supervised child process is alive and listening on its socket.
    Running,
    /// A supervised child process is starting or waiting to restart.
    Starting,
    /// No child and none being started. After a configuration error an explicit `start` is required;
    /// a start blocked by a foreign listener or a failed spawn is also tried again at `next_start_at`.
    Stopped,
    /// The Gateway connects to an external engine (`--no-spawn-engine`).
    External,
}

/// One recorded engine exit recent enough to count toward the wait before the next restart.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineExit {
    /// Wall-clock timestamp of the exit, in integer nanoseconds since the Unix epoch.
    pub at: u64,
    /// Human-readable exit status (for example `"exit 2"` or `"signal 9"`), or `"unknown"` for an engine that
    /// was taken back, which is not a child of this server.
    pub status: String,
}

impl EngineExit {
    pub fn exited(at: u64, code: i32) -> Self {
        Self {
            at,
            status: format!("exit {code}"),
        }
    }

    pub fn signaled(at: u64, signal: i32) -> Self {
        Self {
            at,
            status: format!("signal {signal}"),
        }
    }

    /// The end of an engine whose exit status cannot be known.
    pub fn unknown(at: u64) -> Self {
        Self {
            at,
            status: "unknown".into(),
        }
    }

    pub fn exit_code(&self) -> Option<i32> {
        self.status.strip_prefix("exit ")?.parse().ok()
    }
}

/// Snapshot of the supervised engine process state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineProcess {
    pub state: EngineProcessState,
    /// Human-readable reason when automatic restarts stopped, or when a `starting` engine has not
    /// opened its socket after 30 s.
    pub cause: Option<String>,
    pub exits: Vec<EngineExit>,
    pub next_start_at: Option<u64>,
    /// Process id of the running or starting child; never serialized.
    #[serde(skip)]
    pub pid: Option<u32>,
}

impl EngineProcess {
    pub fn external() -> Self {
        Self {
            state: EngineProcessState::External,
            cause: None,
            exits: Vec::new(),
            next_start_at: None,
            pid: None,
        }
    }
}

impl Default for EngineProcess {
    fn default() -> Self {
        Self::external()
    }
}

/// Why a `start()` request was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartRefused {
    pub reason: String,
}

impl StartRefused {
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }
}

impl fmt::Display for StartRefused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.reason)
    }
}

impl std::error::Error for StartRefused {}

/// Request sent over the control channel to start a stopped engine.
#[derive(Debug)]
pub struct StartRequest {
    reply: oneshot::Sender<Result<(), StartRefused>>,
}

impl StartRequest {
    pub fn respond(self, result: Result<(), StartRefused>) {
        let _ = self.reply.send(result);
    }
}

/// Handle passed to the Gateway to request starting a stopped engine.
#[derive(Debug, Clone)]
pub struct EngineProcessHandle {
    tx: Option<mpsc::Sender<StartRequest>>,
}

impl EngineProcessHandle {
    pub fn external() -> Self {
        Self { tx: None }
    }

    /// Requests starting a stopped engine and clearing its exit count.
    ///
    /// Refused with a reason when the engine is not `stopped` (including `external`, `running`,
    /// or `starting`). Concurrent calls are serialized by the supervisor so only one engine starts.
    pub async fn start(&self) -> Result<(), StartRefused> {
        let Some(tx) = &self.tx else {
            return Err(StartRefused::new(
                "engine is external and not managed by this server",
            ));
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        tx.send(StartRequest { reply: reply_tx })
            .await
            .map_err(|_| StartRefused::new("engine supervisor is not running"))?;
        reply_rx
            .await
            .unwrap_or_else(|_| Err(StartRefused::new("engine supervisor stopped")))
    }
}

/// Pair given to the Gateway via `Config`: live state watch plus start control handle.
#[derive(Debug, Clone)]
pub struct EngineProcessControl {
    pub watch: watch::Receiver<EngineProcess>,
    pub handle: EngineProcessHandle,
}

impl EngineProcessControl {
    pub fn external() -> Self {
        static EXTERNAL: std::sync::OnceLock<watch::Sender<EngineProcess>> =
            std::sync::OnceLock::new();
        let tx = EXTERNAL.get_or_init(|| watch::channel(EngineProcess::external()).0);
        Self {
            watch: tx.subscribe(),
            handle: EngineProcessHandle::external(),
        }
    }
}

impl Default for EngineProcessControl {
    fn default() -> Self {
        Self::external()
    }
}

/// Supervisor side of the channel pair returned by [`channel`].
#[derive(Debug)]
pub struct EngineProcessSupervisor {
    pub state: watch::Sender<EngineProcess>,
    pub requests: mpsc::Receiver<StartRequest>,
}

/// Creates a paired supervisor channel and Gateway control (`watch` + `handle`).
pub fn channel(initial: EngineProcess) -> (EngineProcessSupervisor, EngineProcessControl) {
    let (state_tx, state_rx) = watch::channel(initial);
    let (req_tx, req_rx) = mpsc::channel(16);
    (
        EngineProcessSupervisor {
            state: state_tx,
            requests: req_rx,
        },
        EngineProcessControl {
            watch: state_rx,
            handle: EngineProcessHandle { tx: Some(req_tx) },
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pid_is_never_serialized_and_times_are_integer_nanoseconds() {
        let process = EngineProcess {
            state: EngineProcessState::Starting,
            cause: None,
            exits: vec![
                EngineExit::signaled(1_765_000_000_000_000_000, 9),
                EngineExit::exited(1_765_000_002_000_000_000, 1),
            ],
            next_start_at: Some(1_765_000_007_000_000_000),
            pid: Some(42_424),
        };
        let value = serde_json::to_value(&process).unwrap();
        assert_eq!(value["state"], "starting");
        assert!(value["cause"].is_null());
        assert_eq!(value["next_start_at"], 1_765_000_007_000_000_000_u64);
        assert_eq!(value["exits"][0]["at"], 1_765_000_000_000_000_000_u64);
        assert_eq!(value["exits"][0]["status"], "signal 9");
        assert_eq!(value["exits"][1]["status"], "exit 1");
        assert!(
            value.get("pid").is_none(),
            "pid must never be serialized: {value}"
        );
    }

    #[tokio::test]
    async fn external_handle_refuses_start_with_reason() {
        let control = EngineProcessControl::external();
        assert_eq!(control.watch.borrow().state, EngineProcessState::External);
        let err = control.handle.start().await.unwrap_err();
        assert!(!err.reason.is_empty());
    }

    #[tokio::test]
    async fn channel_forwards_start_requests_and_refusals() {
        let (mut sup, control) = channel(EngineProcess {
            state: EngineProcessState::Stopped,
            cause: Some("stopped".into()),
            exits: vec![EngineExit::exited(1, 2)],
            next_start_at: None,
            pid: None,
        });
        let handle = control.handle.clone();
        let caller = tokio::spawn(async move { handle.start().await });
        let req = tokio::time::timeout(std::time::Duration::from_secs(1), sup.requests.recv())
            .await
            .expect("start request timed out")
            .unwrap();
        req.respond(Ok(()));
        caller.await.unwrap().unwrap();

        let handle2 = control.handle.clone();
        let caller2 = tokio::spawn(async move { handle2.start().await });
        let req2 = tokio::time::timeout(std::time::Duration::from_secs(1), sup.requests.recv())
            .await
            .expect("second start request timed out")
            .unwrap();
        req2.respond(Err(StartRefused::new("already running")));
        let err = caller2.await.unwrap().unwrap_err();
        assert_eq!(err.reason, "already running");
    }
}
