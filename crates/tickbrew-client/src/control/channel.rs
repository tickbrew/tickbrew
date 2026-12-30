//! The side of the channel on the UI thread: it takes the queue, checks the rights right before it
//! applies each request, and tells the watches what changed.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use tickbrew_client_core::{
    WorkspaceError,
    control::{
        AgentGrant, ApplyCheckError, ControlModule, ControlOperation, ControlRight,
        ControlSettings, ControlSettingsFile, RecordEntry, RecordOperation, RecordPath,
        RecordResult, RequiredRight, SettingsLoad, SettingsSnapshot, check_apply_rights,
        check_operation, required_rights, required_rights_for_apply,
    },
};

use super::{
    ControlMark, ControlOptions,
    conn::{Conn, Pending, Refusal, Shared, locked},
    ops::{self, Request, ResolvedOp, Target, Verb},
    record::Recorder,
    server::{self, Socket},
    session,
    views::{self, ChartWatchState},
    window, workspace,
};
use crate::{
    state::{Action, AppState, Author, ConnectionState},
    ui::chart::Charts,
};

/// How long the end of the client waits for its connections and then for its record.
const AT_THE_END: Duration = Duration::from_millis(200);

/// What the channel needs of the window.
pub(crate) trait Host {
    fn state(&self) -> &AppState;
    fn charts(&self) -> &Charts;
    fn panic_close_idle(&self) -> bool;
    fn user_dragging_or_resizing(&self) -> bool;
    /// The function through which the window applies its own actions.
    fn apply(&mut self, action: Action, author: &Author);
}

enum WatchTarget {
    Session,
    Window,
    Workspace,
    WorkspaceView(String),
    ClientView { id: String, module: ControlModule },
}

enum WatchState {
    Value(Option<Value>),
    WorkspaceView { last_key: Option<Value> },
    Chart(ChartWatchState),
}

struct Watch {
    conn: Arc<Conn>,
    id: u64,
    operation: ControlOperation,
    target: WatchTarget,
    workspace_path: String,
    workspace_generation: u64,
    state: WatchState,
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

fn read_target(
    target: &Target,
    grant: &AgentGrant,
    state: &AppState,
    charts: &Charts,
) -> Option<Value> {
    match target {
        Target::Root => Some(ops::permitted(grant, state)),
        Target::Session => Some(session::state_of(state)),
        Target::Window => Some(window::state_of(state)),
        Target::Workspace => Some(workspace::document_of(state)),
        Target::WorkspaceView(id) => workspace::view_of(state, id).map(|(payload, _)| payload),
        Target::ClientView { id, .. } => views::read_view(state, charts, id),
    }
}

fn read_settings(file: &ControlSettingsFile) -> Result<SettingsSnapshot, String> {
    file.load().map_err(|e| e.to_string())
}

/// Why the settings let nothing through: what the record says of a request of a connection they
/// close.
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

/// The rights of the agent of `conn`, if the settings still have it with the token it connected
/// with.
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
fn static_action_refusal(host: &dyn Host, action: &Action) -> Option<Refusal> {
    let state = host.state();
    match action {
        Action::SelectAccount(_) | Action::RetryConnect if !host.panic_close_idle() => Some(
            Refusal::new(RecordResult::Conflict, "the panic close is not idle"),
        ),
        Action::SelectAccount(account) => {
            if !matches!(state.connection, ConnectionState::Connected { .. }) {
                Some(Refusal::new(
                    RecordResult::Conflict,
                    "there is no connected session",
                ))
            } else if !state.accounts.iter().any(|known| known.path == *account) {
                Some(Refusal::new(
                    RecordResult::Conflict,
                    "the client knows no such account",
                ))
            } else if state.is_read_only() {
                Some(Refusal::new(
                    RecordResult::Conflict,
                    "the workspace is read-only or cannot be saved",
                ))
            } else {
                None
            }
        }
        Action::RetryConnect if !state.can_retry() => Some(Refusal::new(
            RecordResult::Conflict,
            "there is nothing to retry",
        )),
        Action::FocusView { view_id } => {
            if host.user_dragging_or_resizing() {
                Some(Refusal::new(
                    RecordResult::Conflict,
                    "a module is being dragged or resized",
                ))
            } else if !state
                .workspace
                .layout
                .views
                .iter()
                .any(|v| v.id == *view_id)
            {
                Some(Refusal::new(
                    RecordResult::Conflict,
                    "the workspace has no such view",
                ))
            } else {
                None
            }
        }
        Action::SelectLinkGroup(group_id) => {
            if !state
                .workspace
                .layout
                .link_groups
                .iter()
                .any(|g| g.id == *group_id)
            {
                Some(Refusal::new(
                    RecordResult::Conflict,
                    "the workspace has no such link group",
                ))
            } else {
                None
            }
        }
        Action::SetInterval { .. } if state.is_read_only() => Some(Refusal::new(
            RecordResult::Conflict,
            "the workspace is read-only or cannot be saved",
        )),
        Action::ChartSetRange {
            view_id,
            from_ns,
            to_ns,
        } => {
            if !host.charts().has_bars(view_id) {
                Some(Refusal::new(
                    RecordResult::Conflict,
                    "the chart has no bars",
                ))
            } else if !host.charts().can_set_range(view_id, *from_ns, *to_ns) {
                Some(Refusal::new(
                    RecordResult::Invalid,
                    "the range is outside the chart's bars",
                ))
            } else {
                None
            }
        }
        Action::ChartFollowLatest { view_id } if !host.charts().has_bars(view_id) => Some(
            Refusal::new(RecordResult::Conflict, "the chart has no bars"),
        ),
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

    /// Reads the settings again if they changed, and closes the connections they do not allow.
    /// Every connection is looked at every time: one may be registered after the settings that let
    /// it in were replaced.
    fn refresh(&mut self) {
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

    /// Takes, in order, requests that were queued when the frame began, up to the limits of a
    /// frame, so that an agent that sends without pause does not stop it. Says whether another
    /// frame is needed: requests are left, or one changed the window after it was brought up to
    /// date.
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

        let Some((target, resolved)) = request.resolve(host.state()) else {
            self.shared.turn_down(&conn, &request, Refusal::FORBIDDEN);
            return false;
        };

        let record_op = resolved.record_operation(request.verb);
        match resolved {
            ResolvedOp::Apply => self.exec_apply(&conn, &request, &grant, host),
            ResolvedOp::Static(operation) => {
                let rights = required_rights(operation);
                if check_operation(&grant, operation).is_err() {
                    self.shared.turn_down_with(
                        &conn,
                        &request,
                        record_op,
                        rights,
                        Refusal::FORBIDDEN,
                    );
                    return false;
                }
                match request.verb {
                    Verb::Exec => {
                        self.exec_static(&conn, &request, &target, operation, rights, host)
                    }
                    _ if !request.body.is_empty() => {
                        self.shared.turn_down_with(
                            &conn,
                            &request,
                            record_op,
                            rights,
                            Refusal::new(RecordResult::Invalid, "read and watch take no body"),
                        );
                        false
                    }
                    Verb::Watch => {
                        self.add_watch(conn, request.id, target, operation, host.state());
                        false
                    }
                    Verb::Read => {
                        let Some(value) = read_target(&target, &grant, host.state(), host.charts())
                        else {
                            self.shared.turn_down_with(
                                &conn,
                                &request,
                                record_op,
                                rights,
                                Refusal::FORBIDDEN,
                            );
                            return false;
                        };
                        conn.answer(request.id, value);
                        false
                    }
                }
            }
        }
    }

    fn add_watch(
        &mut self,
        conn: Arc<Conn>,
        id: u64,
        target: Target,
        operation: ControlOperation,
        state: &AppState,
    ) {
        let (watch_target, watch_state) = match target {
            Target::Session => (WatchTarget::Session, WatchState::Value(None)),
            Target::Window => (WatchTarget::Window, WatchState::Value(None)),
            Target::Workspace => (WatchTarget::Workspace, WatchState::Value(None)),
            Target::WorkspaceView(view_id) => (
                WatchTarget::WorkspaceView(view_id),
                WatchState::WorkspaceView { last_key: None },
            ),
            Target::ClientView {
                id: view_id,
                module,
            } => {
                let st = if module == ControlModule::Chart {
                    WatchState::Chart(ChartWatchState::default())
                } else {
                    WatchState::Value(None)
                };
                (
                    WatchTarget::ClientView {
                        id: view_id,
                        module,
                    },
                    st,
                )
            }
            Target::Root => return,
        };
        self.watches.push(Watch {
            conn,
            id,
            operation,
            target: watch_target,
            workspace_path: state.workspace.path.clone(),
            workspace_generation: state.workspace_generation,
            state: watch_state,
        });
    }

    fn exec_static(
        &mut self,
        conn: &Conn,
        request: &Request,
        target: &Target,
        operation: ControlOperation,
        rights: Vec<RequiredRight>,
        host: &mut dyn Host,
    ) -> bool {
        let record_op: RecordOperation = operation.into();
        let action = match request.action(target, operation) {
            None => {
                self.shared.turn_down_with(
                    conn,
                    request,
                    record_op,
                    rights,
                    Refusal::new(
                        RecordResult::Invalid,
                        "the body does not have the fields of the operation",
                    ),
                );
                return false;
            }
            Some(action) => action,
        };
        if let Some(refusal) = static_action_refusal(host, &action) {
            self.shared
                .turn_down_with(conn, request, record_op, rights, refusal);
            return false;
        }
        let path = RecordPath::parse(&request.path);
        let dispatched = self.shared.recorder.dispatched(RecordEntry::dispatched(
            RecordEntry::now_ns(),
            std::process::id(),
            conn.agent.clone(),
            path.clone(),
            record_op,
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
            record_op,
            rights,
            RecordResult::Ok,
        ));
        conn.answer(request.id, json!({}));
        true
    }

    fn exec_apply(
        &mut self,
        conn: &Conn,
        request: &Request,
        grant: &AgentGrant,
        host: &mut dyn Host,
    ) -> bool {
        let ws_write = vec![RequiredRight::new(
            ControlModule::Workspace,
            ControlRight::Write,
        )];
        if !grant.has(ControlModule::Workspace, ControlRight::Write) {
            self.shared.turn_down_with(
                conn,
                request,
                RecordOperation::Apply,
                ws_write,
                Refusal::FORBIDDEN,
            );
            return false;
        }

        let ops = match request.parse_apply_ops() {
            Ok(ops) => ops,
            Err(msg) => {
                self.shared.turn_down_with(
                    conn,
                    request,
                    RecordOperation::Apply,
                    ws_write,
                    Refusal::new(RecordResult::Invalid, msg),
                );
                return false;
            }
        };

        let rights = match check_apply_rights(grant, &host.state().workspace, &ops) {
            Ok(rights) => rights,
            Err(err) => {
                let recorded_rights = required_rights_for_apply(&host.state().workspace, &ops)
                    .unwrap_or_else(|_| ws_write.clone());
                let refusal = match err {
                    ApplyCheckError::Forbidden(_) => Refusal::FORBIDDEN,
                    ApplyCheckError::Unsupported(_) => Refusal::new(
                        RecordResult::Unsupported,
                        "set_window is unsupported in this delivery",
                    ),
                    ApplyCheckError::Invalid(WorkspaceError::Invalid(_)) => {
                        Refusal::new(RecordResult::Invalid, "invalid workspace operation")
                    }
                    ApplyCheckError::Invalid(WorkspaceError::Conflict(_)) => Refusal::new(
                        RecordResult::Conflict,
                        "workspace operation conflicts with current workspace",
                    ),
                };
                self.shared.turn_down_with(
                    conn,
                    request,
                    RecordOperation::Apply,
                    recorded_rights,
                    refusal,
                );
                return false;
            }
        };

        if host.user_dragging_or_resizing() {
            self.shared.turn_down_with(
                conn,
                request,
                RecordOperation::Apply,
                rights,
                Refusal::new(
                    RecordResult::Conflict,
                    "a module is being dragged or resized",
                ),
            );
            return false;
        }
        if host.state().is_read_only() {
            self.shared.turn_down_with(
                conn,
                request,
                RecordOperation::Apply,
                rights,
                Refusal::new(
                    RecordResult::Conflict,
                    "the workspace is read-only or cannot be saved",
                ),
            );
            return false;
        }
        if !host.panic_close_idle() && workspace::touches_bindings(&host.state().workspace, &ops) {
            self.shared.turn_down_with(
                conn,
                request,
                RecordOperation::Apply,
                rights,
                Refusal::new(RecordResult::Conflict, "the panic close is not idle"),
            );
            return false;
        }
        if let Some(cause) = workspace::bind_conflict(host.state(), &ops) {
            self.shared.turn_down_with(
                conn,
                request,
                RecordOperation::Apply,
                rights,
                Refusal::new(RecordResult::Conflict, cause),
            );
            return false;
        }

        let path = RecordPath::parse(&request.path);
        let dispatched = self.shared.recorder.dispatched(RecordEntry::dispatched(
            RecordEntry::now_ns(),
            std::process::id(),
            conn.agent.clone(),
            path.clone(),
            RecordOperation::Apply,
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
        host.apply(
            Action::ApplyWorkspace { ops },
            &Author::Agent(conn.agent.clone()),
        );
        outcome.write(RecordEntry::outcome(
            RecordEntry::now_ns(),
            std::process::id(),
            conn.agent.clone(),
            path,
            RecordOperation::Apply,
            rights,
            RecordResult::Ok,
        ));
        conn.answer(
            request.id,
            json!({
                "path": host.state().workspace.path,
                "revision": host.state().workspace.revision,
            }),
        );
        true
    }

    /// Sends each watch what changed, if its agent may still read it.
    pub(crate) fn publish(&mut self, state: &AppState, charts: &Charts) {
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
            let ws_changed = state.workspace.path != watch.workspace_path
                || state.workspace_generation != watch.workspace_generation;
            match &watch.target {
                WatchTarget::Workspace
                | WatchTarget::WorkspaceView(_)
                | WatchTarget::ClientView { .. }
                    if ws_changed =>
                {
                    watch.conn.end_watch(watch.id, "workspace_changed");
                    return false;
                }
                WatchTarget::WorkspaceView(view_id) => {
                    if !state
                        .workspace
                        .layout
                        .views
                        .iter()
                        .any(|v| v.id == *view_id)
                    {
                        watch.conn.end_watch(watch.id, "view_removed");
                        return false;
                    }
                }
                WatchTarget::ClientView { id, module } => {
                    let exists = state.workspace.layout.views.iter().any(|v| {
                        v.id == *id && ControlModule::from_view_kind(&v.kind) == Some(*module)
                    });
                    if !exists {
                        watch.conn.end_watch(watch.id, "view_removed");
                        return false;
                    }
                }
                _ => {}
            }

            let next_event = match (&watch.target, &mut watch.state) {
                (WatchTarget::Session, WatchState::Value(last)) => {
                    let next = session::state_of(state);
                    if last.as_ref() == Some(&next) {
                        None
                    } else {
                        *last = Some(next.clone());
                        Some(next)
                    }
                }
                (WatchTarget::Window, WatchState::Value(last)) => {
                    let next = window::state_of(state);
                    if last.as_ref() == Some(&next) {
                        None
                    } else {
                        *last = Some(next.clone());
                        Some(next)
                    }
                }
                (WatchTarget::Workspace, WatchState::Value(last)) => {
                    let next = workspace::document_of(state);
                    if last.as_ref() == Some(&next) {
                        None
                    } else {
                        *last = Some(next.clone());
                        Some(next)
                    }
                }
                (WatchTarget::WorkspaceView(view_id), WatchState::WorkspaceView { last_key }) => {
                    let Some((payload, key)) = workspace::view_of(state, view_id) else {
                        watch.conn.end_watch(watch.id, "view_removed");
                        return false;
                    };
                    if last_key.as_ref() == Some(&key) {
                        None
                    } else {
                        *last_key = Some(key);
                        Some(payload)
                    }
                }
                (WatchTarget::ClientView { id, .. }, WatchState::Chart(chart_state)) => {
                    chart_state.next_event(state, charts, id)
                }
                (WatchTarget::ClientView { id, .. }, WatchState::Value(last)) => {
                    let Some(next) = views::read_view(state, charts, id) else {
                        watch.conn.end_watch(watch.id, "view_removed");
                        return false;
                    };
                    if last.as_ref() == Some(&next) {
                        None
                    } else {
                        *last = Some(next.clone());
                        Some(next)
                    }
                }
                _ => None,
            };

            let Some(event) = next_event else {
                return true;
            };
            watch.conn.event(watch.id, &event, backlog)
        });
    }
}

impl Drop for Channel {
    fn drop(&mut self) {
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
        charts: Charts,
        applied: usize,
    }

    impl Host for Window {
        fn state(&self) -> &AppState {
            &self.state
        }

        fn charts(&self) -> &Charts {
            &self.charts
        }

        fn panic_close_idle(&self) -> bool {
            true
        }

        fn user_dragging_or_resizing(&self) -> bool {
            false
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
            window: Window {
                state,
                charts: Charts::default(),
                applied: 0,
            },
        }
    }

    impl Rig {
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
        rig.channel.publish(&rig.window.state, &rig.window.charts);
        rig.register(&conn);
        rig.channel.publish(&rig.window.state, &rig.window.charts);
        assert_eq!(rig.open(), 0);
        assert!(stopped(&conn));
    }

    #[test]
    fn a_request_of_an_agent_without_a_grant_closes_its_connection() {
        let mut rig = rig();
        let conn = rig.let_in();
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
