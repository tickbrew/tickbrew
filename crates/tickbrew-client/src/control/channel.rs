//! The side of the channel on the UI thread: it takes the queue, checks the rights right before it applies each
//! request, and tells the watches what changed.

use std::{sync::Arc, time::Instant};

use serde_json::{Value, json};
use tickbrew_client_core::control::{
    AgentGrant, ControlOperation, ControlSettings, ControlSettingsFile, RecordEntry, RecordPath,
    RecordResult, SettingsLoad, SettingsSnapshot, check_operation, required_rights,
};

use super::{
    ControlMark, ControlOptions,
    conn::{Conn, Pending, Refusal, Shared, locked},
    ops::{self, Request, Served, Verb},
    record::Recorder,
    server::{self, Socket},
    session,
};
use crate::state::{Action, AppState, Author, ConnectionState};

/// What the channel needs of the window.
pub(crate) trait Host {
    fn state(&self) -> &AppState;
    fn panic_close_idle(&self) -> bool;
    /// The function through which the window applies its own actions.
    fn apply(&mut self, action: Action, author: &Author);
}

struct Watch {
    conn: Arc<Conn>,
    id: u64,
    operation: ControlOperation,
    /// The last event sent, so that two equal ones never are.
    last: Option<Value>,
}

pub(crate) struct Channel {
    shared: Arc<Shared>,
    runtime: Option<tokio::runtime::Runtime>,
    socket: Socket,
    /// The settings as last read, or why they could not be.
    settings: Result<SettingsSnapshot, String>,
    watches: Vec<Watch>,
    clx: bool,
}

/// What a watch and a read of an operation show.
fn view(operation: ControlOperation, state: &AppState) -> Option<Value> {
    match operation {
        ControlOperation::ReadSession => Some(session::state_of(state)),
        _ => None,
    }
}

fn read_settings(file: &ControlSettingsFile) -> Result<SettingsSnapshot, String> {
    file.load().map_err(|e| e.to_string())
}

/// Why the settings let nothing through: what the record says of a request of a connection they close.
fn closing_result(settings: &Result<SettingsSnapshot, String>) -> RecordResult {
    match settings {
        Ok(SettingsSnapshot {
            load: SettingsLoad::Loaded(_),
            ..
        }) => RecordResult::Forbidden,
        Ok(SettingsSnapshot {
            load: SettingsLoad::Missing,
            ..
        }) => RecordResult::SettingsMissing,
        _ => RecordResult::SettingsInvalid,
    }
}

fn loaded(settings: &Result<SettingsSnapshot, String>) -> Option<&ControlSettings> {
    match settings {
        Ok(SettingsSnapshot {
            load: SettingsLoad::Loaded(settings),
            ..
        }) => Some(settings),
        _ => None,
    }
}

/// The rights of the agent of `conn`, if the settings still have it with the token it connected with.
fn grant<'a>(
    settings: &'a Result<SettingsSnapshot, String>,
    conn: &Conn,
) -> Option<&'a AgentGrant> {
    let settings = loaded(settings)?;
    (settings.agent_token_digest(&conn.agent) == Some(&conn.digest))
        .then(|| settings.agent(&conn.agent))
        .flatten()
}

/// Why `action` cannot be applied to the window as it is now.
fn conflict(host: &dyn Host, action: &Action) -> Option<&'static str> {
    let state = host.state();
    match action {
        Action::SelectAccount(_) | Action::RetryConnect if !host.panic_close_idle() => {
            Some("the panic close is not idle")
        }
        Action::SelectAccount(account) => {
            if !matches!(state.connection, ConnectionState::Connected { .. }) {
                Some("there is no connected session")
            } else if !state.accounts.iter().any(|known| known.path == *account) {
                Some("the client knows no such account")
            } else {
                None
            }
        }
        Action::RetryConnect if !state.can_retry() => Some("there is nothing to retry"),
        _ => None,
    }
}

impl Channel {
    pub(crate) fn start(
        options: ControlOptions,
        wake: Arc<dyn Fn() + Send + Sync>,
    ) -> Result<Self, String> {
        let runtime_dir = options
            .runtime_dir
            .as_deref()
            .ok_or("XDG_RUNTIME_DIR is not set")?;
        let settings_path = options
            .settings_path
            .ok_or("no directory for control.json: HOME is not set")?;
        let settings_file = ControlSettingsFile::new(settings_path);
        let recorder = Recorder::start(options.record_path, options.limits.record)?;
        let (listener, socket) = server::bind(runtime_dir)
            .map_err(|e| format!("cannot make the control socket: {e}"))?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("tickbrew-control")
            .enable_all()
            .build()
            .map_err(|e| format!("cannot start the control runtime: {e}"))?;
        let settings = read_settings(&settings_file);
        let shared = Arc::new(Shared::new(options.limits, settings_file, recorder, wake));
        {
            let _inside = runtime.enter();
            let listener = tokio::net::UnixListener::from_std(listener)
                .map_err(|e| format!("cannot listen on the control socket: {e}"))?;
            server::serve(listener, Arc::clone(&shared));
        }
        Ok(Self {
            shared,
            runtime: Some(runtime),
            socket,
            settings,
            watches: Vec::new(),
            clx: options.clx,
        })
    }

    pub(crate) fn socket_path(&self) -> &std::path::Path {
        &self.socket.path
    }

    pub(crate) fn clx_allowed(&self) -> bool {
        self.clx
    }

    pub(crate) fn queued(&self) -> usize {
        self.shared.queued()
    }

    pub(crate) fn has_watches(&self) -> bool {
        !self.watches.is_empty()
    }

    pub(crate) fn mark(&self) -> ControlMark {
        let cause = match &self.settings {
            Err(cause) => cause.clone(),
            Ok(snapshot) => match &snapshot.load {
                SettingsLoad::Loaded(_) => {
                    return ControlMark::Open {
                        agents: self.shared.agents(),
                    };
                }
                SettingsLoad::Missing => {
                    format!("{} does not exist", self.shared.settings.path().display())
                }
                SettingsLoad::Invalid(cause) => cause.clone(),
            },
        };
        ControlMark::Refusing { cause }
    }

    /// Reads the settings again if they changed, and closes the connections they no longer allow.
    fn refresh(&mut self) {
        let unchanged = self
            .settings
            .as_ref()
            .is_ok_and(|s| !s.stamp.has_changed(self.shared.settings.path()));
        if unchanged {
            return;
        }
        // Listed before reading: a connection made in between was let in by settings at least as new as these.
        let connections = locked(&self.shared.connections).clone();
        self.settings = read_settings(&self.shared.settings);
        let result = closing_result(&self.settings);
        for conn in connections {
            if grant(&self.settings, &conn).is_none() {
                self.shared.close(&conn, result);
                self.watches
                    .retain(|watch| !Arc::ptr_eq(&watch.conn, &conn));
            }
        }
    }

    /// Takes, in order, the requests that were queued when the frame began: what arrives meanwhile has asked for
    /// another frame, so that an agent that sends without pause does not stop this one.
    pub(crate) fn serve(&mut self, host: &mut dyn Host) {
        for _ in 0..self.shared.queued() {
            let Some(pending) = self.shared.take() else {
                return;
            };
            if pending.deadline <= Instant::now() {
                self.shared.withdraw(&pending);
                continue;
            }
            self.refresh();
            self.one(pending, host);
        }
    }

    /// Checks one request and applies it.
    fn one(&mut self, pending: Pending, host: &mut dyn Host) {
        let Pending { conn, request, .. } = pending;
        let Some(grant) = grant(&self.settings, &conn).cloned() else {
            // Its connection is closed: only the record is left to write.
            let refusal = Refusal::new(closing_result(&self.settings), "the settings closed it");
            self.shared.turn_down(&conn, &request, refusal);
            return;
        };
        let served = request
            .served()
            .filter(|served| check_operation(&grant, served.operation).is_ok());
        let Some(served) = served else {
            self.shared.turn_down(&conn, &request, Refusal::FORBIDDEN);
            return;
        };
        match served.verb {
            Verb::Exec => self.exec(&conn, &request, served, host),
            _ if !request.body.is_empty() => self.shared.turn_down(
                &conn,
                &request,
                Refusal::new(RecordResult::Invalid, "read and watch take no body"),
            ),
            Verb::Watch => {
                self.watches.push(Watch {
                    conn,
                    id: request.id,
                    operation: served.operation,
                    last: None,
                });
                self.publish(host.state());
            }
            Verb::Read => conn.answer(
                request.id,
                view(served.operation, host.state()).unwrap_or_else(|| ops::permitted(&grant)),
            ),
        }
    }

    fn exec(&mut self, conn: &Conn, request: &Request, served: &Served, host: &mut dyn Host) {
        let refusal = match request.action(served.operation) {
            None => Err(Refusal::new(
                RecordResult::Invalid,
                "the body does not have the fields of the operation",
            )),
            Some(action) => match conflict(host, &action) {
                Some(cause) => Err(Refusal::new(RecordResult::Conflict, cause)),
                None => Ok(action),
            },
        };
        let action = match refusal {
            Ok(action) => action,
            Err(refusal) => {
                self.shared.turn_down(conn, request, refusal);
                return;
            }
        };
        let path = RecordPath::parse(&request.path);
        let rights = required_rights(served.operation);
        let dispatched = self.shared.recorder.write(RecordEntry::dispatched(
            RecordEntry::now_ns(),
            std::process::id(),
            conn.agent.clone(),
            path.clone(),
            served.operation.into(),
            rights.clone(),
        ));
        if !dispatched {
            conn.refuse(
                request.id,
                Refusal::new(
                    RecordResult::Unavailable,
                    "the request could not be recorded, so it was not applied",
                ),
            );
            return;
        }
        host.apply(action, &Author::Agent(conn.agent.clone()));
        self.shared.recorder.write(RecordEntry::outcome(
            RecordEntry::now_ns(),
            std::process::id(),
            conn.agent.clone(),
            path,
            served.operation.into(),
            rights,
            RecordResult::Ok,
        ));
        conn.answer(request.id, json!({}));
        self.publish(host.state());
    }

    /// Sends each watch what changed, if its agent may still read it.
    pub(crate) fn publish(&mut self, state: &AppState) {
        self.refresh();
        let backlog = self.shared.limits.watch_backlog;
        let settings = &self.settings;
        let shared = &self.shared;
        let open = locked(&shared.connections).clone();
        self.watches.retain_mut(|watch| {
            if !open.iter().any(|conn| Arc::ptr_eq(conn, &watch.conn)) {
                return false;
            }
            let allowed = grant(settings, &watch.conn)
                .is_some_and(|grant| check_operation(grant, watch.operation).is_ok());
            if !allowed {
                watch.conn.end_watch(watch.id, "grant_revoked");
                return false;
            }
            let next = view(watch.operation, state);
            if next == watch.last {
                return true;
            }
            let Some(event) = &next else {
                return true;
            };
            let kept = watch.conn.event(watch.id, event, backlog);
            watch.last = next;
            kept
        });
    }
}

impl Drop for Channel {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}
