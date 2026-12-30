//! The side of the channel on the UI thread: it takes the queue, checks the rights right before it applies each
//! request, and tells the watches what changed.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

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

/// How long the end of the client waits for its connections and then for its record.
const AT_THE_END: Duration = Duration::from_millis(200);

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
            } else if state.is_read_only() {
                Some("the workspace is read-only or cannot be saved")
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

    /// Waits, at most `limit`, until the lines of the record that were queued are written.
    pub(crate) fn flush(&self, limit: Duration) -> bool {
        self.shared.recorder.flush(limit)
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

    /// Reads the settings again if they changed, and closes the connections they do not allow. Every connection is
    /// looked at every time: one may be registered after the settings that let it in were replaced.
    fn refresh(&mut self) {
        // Listed before the settings are looked at: one registered later was let in by settings at least as new.
        let connections = locked(&self.shared.connections).clone();
        let unchanged = self
            .settings
            .as_ref()
            .is_ok_and(|s| !s.stamp.has_changed(self.shared.settings.path()));
        if !unchanged {
            self.settings = read_settings(&self.shared.settings);
        }
        let result = closing_result(&self.settings);
        for conn in connections {
            if grant(&self.settings, &conn).is_none() {
                self.shared.close(&conn, result);
                self.watches
                    .retain(|watch| !Arc::ptr_eq(&watch.conn, &conn));
            }
        }
    }

    /// Takes, in order, requests that were queued when the frame began, up to the limits of a frame, so that an agent
    /// that sends without pause does not stop it. Says whether another frame is needed: requests are left, or one
    /// changed the window after it was brought up to date.
    pub(crate) fn serve(&mut self, host: &mut dyn Host) -> bool {
        let began = Instant::now();
        let limits = &self.shared.limits;
        let (most, time) = (limits.frame_requests.max(1), limits.frame_time);
        let mut applied = false;
        for taken in 0..self.shared.queued().min(most) {
            if taken > 0 && began.elapsed() >= time {
                break;
            }
            let Some(pending) = self.shared.take() else {
                break;
            };
            if pending.deadline <= Instant::now() {
                self.shared.withdraw(&pending);
                continue;
            }
            self.refresh();
            applied |= self.one(pending, host);
        }
        applied || self.shared.queued() > 0
    }

    /// Checks one request and serves it; says whether it was applied to the window.
    fn one(&mut self, pending: Pending, host: &mut dyn Host) -> bool {
        let Pending { conn, request, .. } = pending;
        // Closed by the settings after it was taken: nothing of it is applied. A connection that ended by itself is
        // another matter: what was taken is applied once.
        if let Some(result) = conn.closed()
            && result != RecordResult::Unavailable
        {
            self.shared.record_refusal(&conn, &request, result);
            return false;
        }
        let Some(grant) = grant(&self.settings, &conn).cloned() else {
            let result = closing_result(&self.settings);
            self.shared.record_refusal(&conn, &request, result);
            self.shared.close(&conn, result);
            return false;
        };
        let served = request
            .served()
            .filter(|served| check_operation(&grant, served.operation).is_ok());
        let Some(served) = served else {
            self.shared.turn_down(&conn, &request, Refusal::FORBIDDEN);
            return false;
        };
        match served.verb {
            Verb::Exec => return self.exec(&conn, &request, served, host),
            _ if !request.body.is_empty() => self.shared.turn_down(
                &conn,
                &request,
                Refusal::new(RecordResult::Invalid, "read and watch take no body"),
            ),
            // Its first event goes with those of the others, at the end of the frame.
            Verb::Watch => self.watches.push(Watch {
                conn,
                id: request.id,
                operation: served.operation,
                last: None,
            }),
            Verb::Read => conn.answer(
                request.id,
                view(served.operation, host.state()).unwrap_or_else(|| ops::permitted(&grant)),
            ),
        }
        false
    }

    fn exec(
        &mut self,
        conn: &Conn,
        request: &Request,
        served: &Served,
        host: &mut dyn Host,
    ) -> bool {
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
                return false;
            }
        };
        let path = RecordPath::parse(&request.path);
        let rights = required_rights(served.operation);
        let dispatched = self.shared.recorder.dispatched(RecordEntry::dispatched(
            RecordEntry::now_ns(),
            std::process::id(),
            conn.agent.clone(),
            path.clone(),
            served.operation.into(),
            rights.clone(),
        ));
        let Some(outcome) = dispatched else {
            conn.refuse(
                request.id,
                Refusal::new(
                    RecordResult::Unavailable,
                    "the request could not be recorded, so it was not applied",
                ),
            );
            return false;
        };
        host.apply(action, &Author::Agent(conn.agent.clone()));
        outcome.write(RecordEntry::outcome(
            RecordEntry::now_ns(),
            std::process::id(),
            conn.agent.clone(),
            path,
            served.operation.into(),
            rights,
            RecordResult::Ok,
        ));
        conn.answer(request.id, json!({}));
        true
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
        // Its own variable: closing one takes the lock of the list again.
        let connections = locked(&self.shared.connections).clone();
        for conn in connections {
            self.shared.close(&conn, RecordResult::Unavailable);
        }
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_timeout(AT_THE_END);
        }
        self.shared.recorder.flush(AT_THE_END);
    }
}

/// The orders of threads that a test through the socket cannot make happen.
#[cfg(test)]
mod tests {
    use std::{fs, os::unix::fs::PermissionsExt, path::Path};

    use serde_json::Map;
    use tempfile::TempDir;
    use tickbrew_client_core::control::{AgentName, AgentToken, ControlModule, ControlRights};

    use super::*;
    use crate::{
        config::{CliConfig, DEFAULT_SERVER},
        control::ControlLimits,
        state::AccountOption,
    };

    const SIM_2: &str = "adapter:/sim/demo/SIM-002";

    struct Window {
        state: AppState,
        applied: usize,
    }

    impl Host for Window {
        fn state(&self) -> &AppState {
            &self.state
        }

        fn panic_close_idle(&self) -> bool {
            true
        }

        fn apply(&mut self, action: Action, author: &Author) {
            self.applied += 1;
            self.state.dispatch_as(action, author, Instant::now());
        }
    }

    struct Rig {
        dir: TempDir,
        channel: Channel,
        window: Window,
    }

    fn settings(dir: &Path) -> ControlSettingsFile {
        ControlSettingsFile::new(dir.join("config/control.json"))
    }

    fn add_agent(dir: &Path) -> AgentToken {
        let name = AgentName::parse("helper").unwrap();
        let token = settings(dir).add_agent(&name).unwrap();
        for module in [ControlModule::Session, ControlModule::Workspace] {
            settings(dir)
                .set_module_rights(&name, module, ControlRights::parse("rwx").unwrap())
                .unwrap();
        }
        token
    }

    fn rig() -> Rig {
        let dir = TempDir::new().unwrap();
        fs::create_dir(dir.path().join("run")).unwrap();
        fs::set_permissions(dir.path().join("run"), fs::Permissions::from_mode(0o700)).unwrap();
        add_agent(dir.path());
        let options = ControlOptions {
            runtime_dir: Some(dir.path().join("run")),
            settings_path: Some(settings(dir.path()).path().to_owned()),
            record_path: Some(dir.path().join("state/control.jsonl")),
            clx: false,
            limits: ControlLimits::default(),
        };
        let channel = Channel::start(options, Arc::new(|| {})).unwrap();
        let mut state = AppState::new(CliConfig::default());
        state.connection = ConnectionState::Connected {
            server: DEFAULT_SERVER.to_owned(),
            user: "alice".to_owned(),
        };
        state.accounts = vec![AccountOption {
            path: SIM_2.to_owned(),
            title: "SIM-002".to_owned(),
            broker: None,
            environment: None,
            currency: None,
        }];
        Rig {
            dir,
            channel,
            window: Window { state, applied: 0 },
        }
    }

    impl Rig {
        /// A connection let in by the settings as they are now, which the window does not know of yet.
        fn let_in(&self) -> Arc<Conn> {
            let SettingsLoad::Loaded(loaded) = settings(self.dir.path()).load().unwrap().load
            else {
                panic!("the settings are valid");
            };
            let (name, _) = loaded.grants().next().unwrap();
            let digest = loaded.agent_token_digest(name).unwrap();
            Arc::new(Conn::new(name.clone(), digest.clone()))
        }

        fn register(&self, conn: &Arc<Conn>) {
            locked(&self.channel.shared.connections).push(Arc::clone(conn));
        }

        fn open(&self) -> usize {
            locked(&self.channel.shared.connections).len()
        }

        fn last_result(&self) -> String {
            assert!(self.channel.flush(Duration::from_secs(20)));
            let record = fs::read_to_string(self.dir.path().join("state/control.jsonl")).unwrap();
            let line: Value = serde_json::from_str(record.lines().last().unwrap()).unwrap();
            line["result"].as_str().unwrap().to_owned()
        }
    }

    /// An admitted `select_account`, as the socket queues it.
    fn request(conn: &Arc<Conn>) -> Pending {
        conn.admit(1, false).unwrap();
        let body = json!({"op": "exec", "path": "client:/session",
                          "body": {"op": "select_account", "account": SIM_2}});
        let object: Map<String, Value> = body.as_object().unwrap().clone();
        Pending {
            conn: Arc::clone(conn),
            request: Request::parse(1, object).unwrap(),
            deadline: Instant::now() + Duration::from_secs(20),
        }
    }

    /// Whether the connection was told to close.
    fn stopped(conn: &Conn) -> bool {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                tokio::time::timeout(Duration::ZERO, conn.stop.notified())
                    .await
                    .is_ok()
            })
    }

    fn line(conn: &Conn) -> Value {
        let text = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(conn.next_line());
        serde_json::from_str(&text).unwrap()
    }

    #[test]
    fn a_connection_registered_after_its_agent_was_removed_is_closed_by_the_next_frame() {
        let mut rig = rig();
        let conn = rig.let_in();
        settings(rig.dir.path())
            .remove_agent(&AgentName::parse("helper").unwrap())
            .unwrap();
        rig.channel.publish(&rig.window.state);
        rig.register(&conn);
        rig.channel.publish(&rig.window.state);
        assert_eq!(rig.open(), 0);
        assert!(stopped(&conn));
    }

    #[test]
    fn a_request_of_an_agent_without_a_grant_closes_its_connection() {
        let mut rig = rig();
        let conn = rig.let_in();
        // The same name with another token is another agent.
        settings(rig.dir.path())
            .remove_agent(&AgentName::parse("helper").unwrap())
            .unwrap();
        add_agent(rig.dir.path());
        rig.channel.shared.push(request(&conn));
        rig.channel.serve(&mut rig.window);
        assert!(stopped(&conn));
        assert_eq!(rig.window.applied, 0);
        assert_eq!(rig.last_result(), "forbidden");
    }

    #[test]
    fn a_closed_connection_admits_and_queues_nothing() {
        let rig = rig();
        let conn = rig.let_in();
        rig.register(&conn);
        let pending = request(&conn);
        rig.channel
            .shared
            .close(&conn, RecordResult::SettingsInvalid);
        rig.channel.shared.push(pending);
        assert_eq!(rig.channel.queued(), 0);
        assert_eq!(rig.last_result(), "settings_invalid");
        assert!(conn.admit(2, false).is_err());
    }

    #[test]
    fn a_request_taken_from_a_connection_the_settings_closed_is_not_applied() {
        let mut rig = rig();
        let conn = rig.let_in();
        rig.register(&conn);
        let pending = request(&conn);
        rig.channel
            .shared
            .close(&conn, RecordResult::SettingsInvalid);
        // The settings are valid again by the time it is served.
        rig.channel.one(pending, &mut rig.window);
        assert_eq!(rig.window.applied, 0);
        assert_eq!(rig.last_result(), "settings_invalid");
    }

    #[test]
    fn a_request_taken_before_its_connection_ended_is_applied_once() {
        let mut rig = rig();
        let conn = rig.let_in();
        rig.register(&conn);
        let pending = request(&conn);
        rig.channel.shared.close(&conn, RecordResult::Unavailable);
        rig.channel.one(pending, &mut rig.window);
        assert_eq!(rig.window.applied, 1);
    }

    #[test]
    fn the_id_of_a_watch_is_free_once_its_last_line_was_taken() {
        let rig = rig();
        let conn = rig.let_in();
        conn.admit(1, true).unwrap();
        assert!(conn.event(1, &json!({}), 4));
        assert!(line(&conn).get("event").is_some());
        conn.end_watch(1, "lagged");
        assert!(conn.admit(1, false).is_err(), "its last line still waits");
        assert_eq!(line(&conn), json!({"id": 1, "closed": "lagged"}));
        conn.admit(1, false).unwrap();
    }
}
