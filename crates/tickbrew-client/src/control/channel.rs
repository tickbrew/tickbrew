//! The side of the channel on the UI thread: it takes the queue, checks the rights right before it
//! applies each request, and tells the watches what changed.

use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use tickbrew_client_core::{
    EngineStatus, StreamStatus, WorkspaceError,
    control::{
        AgentGrant, ApplyCheckError, ControlModule, ControlOperation, ControlRight,
        ControlSettings, ControlSettingsFile, RecordOperation, RecordResult, RequiredRight,
        SettingsLoad, SettingsSnapshot, check_apply_rights, check_operation, required_rights,
        required_rights_for_apply,
    },
};

use super::{
    ControlMark, ControlOptions,
    clx::{self, AgentClose},
    conn::{Conn, Pending, Refusal, Shared, locked},
    ops::{self, Request, ResolvedOp, Target, Verb},
    record::Recorder,
    screen::Screen,
    server::{self, Socket},
    session,
    views::{self, ChartSnapshot, ChartWatchState, ViewSourceKey},
    window, workspace,
};
use crate::{
    adapter::RangeCheck,
    clx::{Clx, Phase},
    rules::OrderFilter,
    state::{Action, AppState, Author, ConnectionState, ReconnectAttempt, WorkspaceStatus},
    theme::ThemeMode,
    ui::chart::Charts,
};

/// How long the end of the client waits for its connections and then for its record.
const AT_THE_END: Duration = Duration::from_millis(200);

/// What the channel needs of the window.
pub(crate) trait Host {
    fn state(&self) -> &AppState;
    fn charts(&self) -> &Charts;
    fn clx(&self) -> &Clx;
    fn panic_close_idle(&self) -> bool {
        matches!(self.clx().phase(), Phase::Idle)
    }
    fn user_dragging_or_resizing(&self) -> bool;
    /// The context that draws the window, for its accessibility tree.
    fn context(&self) -> Option<&egui::Context> {
        None
    }
    /// Whether the system says that the window is minimized or covered.
    fn window_reported_hidden(&self) -> bool {
        false
    }
    /// Whether the frame before this one was not drawn: how a hidden window is known where the system does not say.
    fn window_undrawn(&self) -> bool {
        false
    }
    /// Whether the input of this frame has a press or release of the pointer, a key press or an accessibility
    /// action: what a person does with them takes effect when the frame is drawn, after the queue is served.
    fn person_acts(&self) -> bool {
        false
    }
    /// The function through which the window applies its own actions. Returns `false` if the
    /// action was refused by the target (for example a chart range rejected by the chart library).
    fn apply(&mut self, action: Action, author: &Author) -> bool;
}

enum WatchTarget {
    Session,
    Window,
    Clx,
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
    seen_version: Option<u64>,
}

#[derive(PartialEq, Eq)]
struct WorkspaceSourceKey {
    generation: u64,
    revision: u64,
    path: String,
}

impl WorkspaceSourceKey {
    fn capture(state: &AppState) -> Self {
        Self {
            generation: state.workspace_generation,
            revision: state.workspace.revision,
            path: state.workspace.path.clone(),
        }
    }
}

struct SessionSourceKey {
    connection: ConnectionState,
    reconnect_attempt: ReconnectAttempt,
    gateway_link_lost: bool,
    engine_link_lost: bool,
    engine_status: Option<StreamStatus>,
    engine_value: Option<Arc<EngineStatus>>,
    selected_account: Option<String>,
    workspace_path: String,
    workspace_save: (&'static str, Option<String>),
}

impl PartialEq for SessionSourceKey {
    fn eq(&self, other: &Self) -> bool {
        let engine_eq = match (&self.engine_value, &other.engine_value) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        };
        self.connection == other.connection
            && self.reconnect_attempt == other.reconnect_attempt
            && self.gateway_link_lost == other.gateway_link_lost
            && self.engine_link_lost == other.engine_link_lost
            && self.engine_status == other.engine_status
            && engine_eq
            && self.selected_account == other.selected_account
            && self.workspace_path == other.workspace_path
            && self.workspace_save == other.workspace_save
    }
}

impl SessionSourceKey {
    fn capture(state: &AppState) -> Self {
        let workspace_save = match &state.workspace_status {
            WorkspaceStatus::InMemory => ("memory", None),
            WorkspaceStatus::Clean => ("clean", None),
            WorkspaceStatus::Dirty { .. } => ("dirty", None),
            WorkspaceStatus::Saved => ("saved", None),
            WorkspaceStatus::Conflict(cause) => ("conflict", Some(cause.clone())),
            WorkspaceStatus::ReadOnlyNewerSchema { schema, supported } => {
                ("read_only", Some(format!("{schema}/{supported}")))
            }
            WorkspaceStatus::MovedAside { reason, .. } => ("moved_aside", Some(reason.clone())),
            WorkspaceStatus::SaveError(cause) => ("error", Some(cause.clone())),
        };
        Self {
            connection: state.connection.clone(),
            reconnect_attempt: state.reconnect_attempt.clone(),
            gateway_link_lost: state.is_gateway_link_lost(),
            engine_link_lost: state.is_engine_link_lost(),
            engine_status: state.engine_view.as_ref().map(|e| e.status.clone()),
            engine_value: state
                .engine_view
                .as_ref()
                .and_then(|e| e.engine.as_ref().map(Arc::clone)),
            selected_account: state.selected_account.clone(),
            workspace_path: state.workspace.path.clone(),
            workspace_save,
        }
    }
}

#[derive(PartialEq, Eq)]
struct WindowSourceKey {
    focus: Option<String>,
    active_tabs: Vec<String>,
    active_link_group: Option<String>,
    theme: ThemeMode,
    interval: String,
    order_filter: OrderFilter,
    show_closed: bool,
    restart_notice: bool,
    symbol_search_open: bool,
    connect_form_open: bool,
}

impl WindowSourceKey {
    fn capture(state: &AppState) -> Self {
        Self {
            focus: state.active_view_id.clone(),
            active_tabs: state.active_tabs.clone(),
            active_link_group: state.active_link_group.clone(),
            theme: state.theme_mode,
            interval: state.interval.clone(),
            order_filter: state.order_filter,
            show_closed: state.show_closed_positions,
            restart_notice: state.visible_restart_loss().is_some(),
            symbol_search_open: state.symbol_search.is_some(),
            connect_form_open: state.show_connect_form,
        }
    }
}

/// What `client:/clx` is built from, apart from what never changes in a run.
#[derive(PartialEq, Eq)]
struct ClxSourceKey {
    revision: u64,
    session: Option<(String, String)>,
    closes_ns: Option<u64>,
}

impl ClxSourceKey {
    fn capture(state: &AppState, clx: &Clx, close: &AgentClose) -> Self {
        Self {
            revision: clx.revision(),
            session: match &state.connection {
                ConnectionState::Connected { server, user } => Some((server.clone(), user.clone())),
                _ => None,
            },
            closes_ns: close.closes_ns(clx),
        }
    }
}

enum CachedClientView {
    Chart(ChartSnapshot),
    Value(Value),
}

struct CachedEntry<K, V> {
    checked_frame: u64,
    version: u64,
    key: K,
    value: V,
}

#[cfg(test)]
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct PublishBuildCounts {
    session: usize,
    window: usize,
    workspace: usize,
    workspace_view: usize,
    client_view: usize,
}

#[derive(Default)]
struct PublishCache {
    frame: u64,
    next_version: u64,
    session: Option<CachedEntry<SessionSourceKey, Value>>,
    window: Option<CachedEntry<WindowSourceKey, Value>>,
    clx: Option<CachedEntry<ClxSourceKey, Value>>,
    workspace: Option<CachedEntry<WorkspaceSourceKey, Value>>,
    workspace_views: HashMap<String, CachedEntry<WorkspaceSourceKey, Option<(Value, Value)>>>,
    client_views:
        HashMap<(String, ControlModule), CachedEntry<ViewSourceKey, Option<CachedClientView>>>,
    #[cfg(test)]
    builds: PublishBuildCounts,
}

impl PublishCache {
    fn bump_version(&mut self) -> u64 {
        self.next_version = self.next_version.wrapping_add(1).max(1);
        self.next_version
    }

    fn session(&mut self, state: &AppState) -> (u64, &Value) {
        let frame = self.frame;
        let unchanged = self.session.as_mut().is_some_and(|entry| {
            if entry.checked_frame == frame {
                return true;
            }
            let key = SessionSourceKey::capture(state);
            if entry.key == key {
                entry.checked_frame = frame;
                true
            } else {
                false
            }
        });
        if !unchanged {
            let key = SessionSourceKey::capture(state);
            let value = session::state_of(state);
            let version = self.bump_version();
            #[cfg(test)]
            {
                self.builds.session += 1;
            }
            self.session = Some(CachedEntry {
                checked_frame: frame,
                version,
                key,
                value,
            });
        }
        let entry = self.session.as_ref().expect("populated");
        (entry.version, &entry.value)
    }

    fn window(&mut self, state: &AppState) -> (u64, &Value) {
        let frame = self.frame;
        let unchanged = self.window.as_mut().is_some_and(|entry| {
            if entry.checked_frame == frame {
                return true;
            }
            let key = WindowSourceKey::capture(state);
            if entry.key == key {
                entry.checked_frame = frame;
                true
            } else {
                false
            }
        });
        if !unchanged {
            let key = WindowSourceKey::capture(state);
            let value = window::state_of(state);
            let version = self.bump_version();
            #[cfg(test)]
            {
                self.builds.window += 1;
            }
            self.window = Some(CachedEntry {
                checked_frame: frame,
                version,
                key,
                value,
            });
        }
        let entry = self.window.as_ref().expect("populated");
        (entry.version, &entry.value)
    }

    fn clx(&mut self, state: &AppState, clx: &Clx, close: &AgentClose) -> (u64, &Value) {
        let key = ClxSourceKey::capture(state, clx, close);
        if self.clx.as_ref().is_none_or(|entry| entry.key != key) {
            let value = close.state_of(state, clx);
            let version = self.bump_version();
            self.clx = Some(CachedEntry {
                checked_frame: self.frame,
                version,
                key,
                value,
            });
        }
        let entry = self.clx.as_ref().expect("populated");
        (entry.version, &entry.value)
    }

    fn workspace(&mut self, state: &AppState) -> (u64, &Value) {
        let frame = self.frame;
        let unchanged = self.workspace.as_mut().is_some_and(|entry| {
            if entry.checked_frame == frame {
                return true;
            }
            let key = WorkspaceSourceKey::capture(state);
            if entry.key == key {
                entry.checked_frame = frame;
                true
            } else {
                false
            }
        });
        if !unchanged {
            let key = WorkspaceSourceKey::capture(state);
            let value = workspace::document_of(state);
            let version = self.bump_version();
            #[cfg(test)]
            {
                self.builds.workspace += 1;
            }
            self.workspace = Some(CachedEntry {
                checked_frame: frame,
                version,
                key,
                value,
            });
        }
        let entry = self.workspace.as_ref().expect("populated");
        (entry.version, &entry.value)
    }

    fn workspace_view(
        &mut self,
        state: &AppState,
        view_id: &str,
    ) -> (u64, Option<&(Value, Value)>) {
        let frame = self.frame;
        let unchanged = self.workspace_views.get_mut(view_id).is_some_and(|entry| {
            if entry.checked_frame == frame {
                return true;
            }
            let key = WorkspaceSourceKey::capture(state);
            if entry.key == key {
                entry.checked_frame = frame;
                true
            } else {
                false
            }
        });
        if !unchanged {
            let key = WorkspaceSourceKey::capture(state);
            let value = workspace::view_of(state, view_id);
            let version = self.bump_version();
            #[cfg(test)]
            {
                self.builds.workspace_view += 1;
            }
            self.workspace_views.insert(
                view_id.to_owned(),
                CachedEntry {
                    checked_frame: frame,
                    version,
                    key,
                    value,
                },
            );
        }
        let entry = self.workspace_views.get(view_id).expect("populated");
        (entry.version, entry.value.as_ref())
    }

    fn client_view(
        &mut self,
        state: &AppState,
        charts: &Charts,
        view_id: &str,
        module: ControlModule,
    ) -> (u64, Option<&CachedClientView>) {
        let frame = self.frame;
        let map_key = (view_id.to_owned(), module);
        let unchanged = self.client_views.get_mut(&map_key).is_some_and(|entry| {
            if entry.checked_frame == frame {
                return true;
            }
            let key = ViewSourceKey::capture(state, charts, view_id, module);
            if entry.key == key {
                entry.checked_frame = frame;
                true
            } else {
                false
            }
        });
        if !unchanged {
            let key = ViewSourceKey::capture(state, charts, view_id, module);
            let value = if module == ControlModule::Chart {
                views::chart_snapshot(state, charts, view_id).map(CachedClientView::Chart)
            } else {
                views::read_view(state, charts, view_id).map(CachedClientView::Value)
            };
            let version = self.bump_version();
            #[cfg(test)]
            {
                self.builds.client_view += 1;
            }
            self.client_views.insert(
                map_key.clone(),
                CachedEntry {
                    checked_frame: frame,
                    version,
                    key,
                    value,
                },
            );
        }
        let entry = self.client_views.get(&map_key).expect("populated");
        (entry.version, entry.value.as_ref())
    }
}

pub(crate) struct Channel {
    pub(super) shared: Arc<Shared>,
    runtime: Option<tokio::runtime::Runtime>,
    pub(super) screen: Screen,
    socket: Socket,
    /// The settings as last read, or why they could not be.
    pub(super) settings: Result<SettingsSnapshot, String>,
    watches: Vec<Watch>,
    cache: PublishCache,
    /// The panic close of agents.
    pub(super) close: AgentClose,
}

fn read_target(
    target: &Target,
    grant: &AgentGrant,
    state: &AppState,
    charts: &Charts,
    control_clx: bool,
) -> Option<Value> {
    match target {
        Target::Root => Some(ops::permitted(grant, state, control_clx)),
        // Not of the state: see `Channel::one`.
        Target::Clx | Target::Screen(_) => None,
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
pub(super) fn closing_result(settings: &Result<SettingsSnapshot, String>) -> RecordResult {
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
pub(super) fn grant<'a>(
    settings: &'a Result<SettingsSnapshot, String>,
    conn: &Conn,
) -> Option<&'a AgentGrant> {
    let settings = loaded(settings)?;
    (settings.agent_token_digest(&conn.agent) == Some(&conn.digest))
        .then(|| settings.agent(&conn.agent))
        .flatten()
}

/// Why `action` cannot be applied to the window as it is now.
fn static_action_refusal(host: &dyn Host, grant: &AgentGrant, action: &Action) -> Option<Refusal> {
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
                if grant.has(ControlModule::Workspace, ControlRight::Read) {
                    Some(Refusal::new(
                        RecordResult::Conflict,
                        "the workspace has no such view",
                    ))
                } else {
                    Some(Refusal::FORBIDDEN)
                }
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
                if grant.has(ControlModule::Workspace, ControlRight::Read) {
                    Some(Refusal::new(
                        RecordResult::Conflict,
                        "the workspace has no such link group",
                    ))
                } else {
                    Some(Refusal::FORBIDDEN)
                }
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
        } => match host.charts().check_range(state, view_id, *from_ns, *to_ns) {
            None => Some(Refusal::new(
                RecordResult::Conflict,
                "the chart has no bars",
            )),
            Some(RangeCheck::NoWidth) => Some(Refusal::new(
                RecordResult::Conflict,
                "the chart has no width",
            )),
            Some(RangeCheck::Invalid) => Some(Refusal::new(
                RecordResult::Invalid,
                "the range is outside the chart's bars",
            )),
            Some(RangeCheck::Ok) => None,
        },
        Action::ChartFollowLatest { view_id } if !host.charts().has_bars(state, view_id) => Some(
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
            screen: Screen::default(),
            cache: PublishCache::default(),
            close: AgentClose::new(options.clx),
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
        self.close.allowed
    }

    /// Asks for a frame once `wait` has passed: a deadline is met also while the window is hidden.
    pub(super) fn wake_after(&self, wait: Duration) {
        if let Some(runtime) = &self.runtime {
            let wake = Arc::clone(&self.shared.wake);
            runtime.spawn(async move {
                tokio::time::sleep(wait).await;
                wake();
            });
        }
    }

    pub(crate) fn queued(&self) -> usize {
        self.shared.queued()
    }

    /// Runs `work`, which takes long, away from the UI thread.
    pub(super) fn off_the_window(&self, work: impl FnOnce() + Send + 'static) {
        if let Some(runtime) = &self.runtime {
            runtime.spawn_blocking(work);
        }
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
    pub(super) fn refresh(&mut self) {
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
        // Before the queue: what a person or the Gateway did since the last frame.
        let mut applied = self.follow_clx(host);
        self.follow_screen(host);
        let limits = &self.shared.limits;
        let (most, time) = (limits.frame_requests.max(1), limits.frame_time);
        // A person wins a tie: the `confirm` of an agent waits for what they did to take effect.
        let tie = host.person_acts();
        for taken in 0..self.shared.queued().min(most) {
            if taken > 0 && began.elapsed() >= time {
                break;
            }
            if tie && self.shared.hold_back(Request::is_clx_confirm) {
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
            if self.one(pending, host) {
                applied = true;
                self.follow_clx(host);
            }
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
                let confirm = operation == ControlOperation::ClxConfirm;
                if check_operation(&grant, operation).is_err() || (confirm && !self.close.allowed) {
                    self.shared.turn_down_with(
                        &conn,
                        &request,
                        record_op,
                        rights,
                        Refusal::FORBIDDEN,
                    );
                    return confirm && self.close_on_refused_confirm(&conn, &request, host);
                }
                match request.verb {
                    Verb::Exec if target == Target::Clx => {
                        self.exec_clx(&conn, &request, operation, host)
                    }
                    Verb::Exec => {
                        self.exec_static(&conn, &request, &grant, &target, operation, host)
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
                    Verb::Read if matches!(target, Target::Screen(_)) => {
                        if let Target::Screen(picture) = target {
                            self.take_screen(conn, request, picture, host);
                        }
                        false
                    }
                    Verb::Read => {
                        let value = if target == Target::Clx {
                            Some(self.close.state_of(host.state(), host.clx()))
                        } else {
                            read_target(
                                &target,
                                &grant,
                                host.state(),
                                host.charts(),
                                self.close.allowed,
                            )
                        };
                        let Some(value) = value else {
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

    /// The rights of the agent of `conn` as the settings have them now, for an `exec` about to act: the wait for
    /// its `dispatched` line may have been long. Refused when the settings closed the connection meanwhile; one that
    /// only ended is still applied once (`docs/client-control.md` § Order and lost requests).
    fn grant_now(&mut self, conn: &Conn) -> Result<AgentGrant, Refusal> {
        self.refresh();
        grant(&self.settings, conn).cloned().ok_or_else(|| {
            Refusal::new(
                closing_result(&self.settings),
                "the right to the operation was lost",
            )
        })
    }

    /// [`Self::grant_now`], if it still has the rights of `operation`.
    pub(super) fn still_allowed(
        &mut self,
        conn: &Conn,
        operation: ControlOperation,
    ) -> Result<AgentGrant, Refusal> {
        let grant = self.grant_now(conn)?;
        check_operation(&grant, operation).map_err(|_| Refusal::FORBIDDEN)?;
        Ok(grant)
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
            Target::Clx => (WatchTarget::Clx, WatchState::Value(None)),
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
            Target::Root | Target::Screen(_) => return,
        };
        self.watches.push(Watch {
            conn,
            id,
            operation,
            target: watch_target,
            workspace_path: state.workspace.path.clone(),
            workspace_generation: state.workspace_generation,
            state: watch_state,
            seen_version: None,
        });
    }

    fn exec_static(
        &mut self,
        conn: &Conn,
        request: &Request,
        grant: &AgentGrant,
        target: &Target,
        operation: ControlOperation,
        host: &mut dyn Host,
    ) -> bool {
        let rights = required_rights(operation);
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
        if let Some(refusal) = static_action_refusal(host, grant, &action) {
            self.shared
                .turn_down_with(conn, request, record_op, rights, refusal);
            return false;
        }
        let Some(owed) = self.shared.dispatch(conn, request, record_op, rights) else {
            return false;
        };
        if let Err(refusal) = self.still_allowed(conn, operation) {
            owed.settle(refusal.result);
            conn.refuse(request.id, refusal);
            return false;
        }
        if !host.apply(action, &Author::Agent(conn.agent.clone())) {
            let refusal = Refusal::new(
                RecordResult::Invalid,
                "the chart refused the requested range",
            );
            owed.settle(refusal.result);
            conn.refuse(request.id, refusal);
            return false;
        }
        owed.settle(RecordResult::Ok);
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

        let Some(owed) = self
            .shared
            .dispatch(conn, request, RecordOperation::Apply, rights)
        else {
            return false;
        };
        let allowed = self.grant_now(conn).and_then(|grant| {
            check_apply_rights(&grant, &host.state().workspace, &ops)
                .map_err(|_| Refusal::FORBIDDEN)
        });
        if let Err(refusal) = allowed {
            owed.settle(refusal.result);
            conn.refuse(request.id, refusal);
            return false;
        }
        host.apply(
            Action::ApplyWorkspace { ops },
            &Author::Agent(conn.agent.clone()),
        );
        owed.settle(RecordResult::Ok);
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
    /// Each unique target is built at most once per frame across all watches, and skipped when
    /// its cheap source fingerprint (shared `Arc`s, workspace revision/generation, stream statuses)
    /// has not changed since the previous frame.
    pub(crate) fn publish(&mut self, state: &AppState, charts: &Charts, clx: &Clx) {
        self.refresh();
        let backlog = self.shared.limits.watch_backlog;
        let settings = &self.settings;
        let shared = &self.shared;
        let cache = &mut self.cache;
        let close = &self.close;
        cache.frame = cache.frame.wrapping_add(1).max(1);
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
                    let (version, next) = cache.session(state);
                    if watch.seen_version == Some(version) {
                        None
                    } else {
                        watch.seen_version = Some(version);
                        if last.as_ref() == Some(next) {
                            None
                        } else {
                            *last = Some(next.clone());
                            Some(next.clone())
                        }
                    }
                }
                (WatchTarget::Window, WatchState::Value(last)) => {
                    let (version, next) = cache.window(state);
                    if watch.seen_version == Some(version) {
                        None
                    } else {
                        watch.seen_version = Some(version);
                        if last.as_ref() == Some(next) {
                            None
                        } else {
                            *last = Some(next.clone());
                            Some(next.clone())
                        }
                    }
                }
                (WatchTarget::Clx, WatchState::Value(last)) => {
                    let (version, next) = cache.clx(state, clx, close);
                    if watch.seen_version == Some(version) {
                        None
                    } else {
                        watch.seen_version = Some(version);
                        if last.as_ref() == Some(next) {
                            None
                        } else {
                            *last = Some(next.clone());
                            Some(next.clone())
                        }
                    }
                }
                (WatchTarget::Workspace, WatchState::Value(last)) => {
                    let (version, next) = cache.workspace(state);
                    if watch.seen_version == Some(version) {
                        None
                    } else {
                        watch.seen_version = Some(version);
                        if last.as_ref() == Some(next) {
                            None
                        } else {
                            *last = Some(next.clone());
                            Some(next.clone())
                        }
                    }
                }
                (WatchTarget::WorkspaceView(view_id), WatchState::WorkspaceView { last_key }) => {
                    let (version, entry) = cache.workspace_view(state, view_id);
                    let Some((payload, key)) = entry else {
                        watch.conn.end_watch(watch.id, "view_removed");
                        return false;
                    };
                    if watch.seen_version == Some(version) {
                        None
                    } else {
                        watch.seen_version = Some(version);
                        if last_key.as_ref() == Some(key) {
                            None
                        } else {
                            *last_key = Some(key.clone());
                            Some(payload.clone())
                        }
                    }
                }
                (WatchTarget::ClientView { id, module }, WatchState::Chart(chart_state)) => {
                    let (version, entry) = cache.client_view(state, charts, id, *module);
                    let Some(CachedClientView::Chart(snapshot)) = entry else {
                        watch.conn.end_watch(watch.id, "view_removed");
                        return false;
                    };
                    if watch.seen_version == Some(version) {
                        None
                    } else {
                        watch.seen_version = Some(version);
                        chart_state.next_event_from_snapshot(snapshot)
                    }
                }
                (WatchTarget::ClientView { id, module }, WatchState::Value(last)) => {
                    let (version, entry) = cache.client_view(state, charts, id, *module);
                    let Some(CachedClientView::Value(next)) = entry else {
                        watch.conn.end_watch(watch.id, "view_removed");
                        return false;
                    };
                    if watch.seen_version == Some(version) {
                        None
                    } else {
                        watch.seen_version = Some(version);
                        if last.as_ref() == Some(next) {
                            None
                        } else {
                            *last = Some(next.clone());
                            Some(next.clone())
                        }
                    }
                }
                _ => None,
            };

            let Some(event) = next_event else {
                return true;
            };
            watch.conn.event(watch.id, &event, backlog)
        });

        // Drop cached entries for targets that no longer have any active watch.
        if !self
            .watches
            .iter()
            .any(|w| matches!(w.target, WatchTarget::Session))
        {
            self.cache.session = None;
        }
        if !self
            .watches
            .iter()
            .any(|w| matches!(w.target, WatchTarget::Window))
        {
            self.cache.window = None;
        }
        if !self
            .watches
            .iter()
            .any(|w| matches!(w.target, WatchTarget::Clx))
        {
            self.cache.clx = None;
        }
        if !self
            .watches
            .iter()
            .any(|w| matches!(w.target, WatchTarget::Workspace))
        {
            self.cache.workspace = None;
        }
        self.cache.workspace_views.retain(|id, _| {
            self.watches
                .iter()
                .any(|w| matches!(&w.target, WatchTarget::WorkspaceView(wid) if wid == id))
        });
        self.cache.client_views.retain(|(id, module), _| {
            self.watches.iter().any(|w| {
                matches!(&w.target, WatchTarget::ClientView { id: wid, module: m } if wid == id && m == module)
            })
        });
    }
}

impl Drop for Channel {
    fn drop(&mut self) {
        let connections = locked(&self.shared.connections).clone();
        for conn in connections {
            self.shared.close(&conn, RecordResult::Unavailable);
        }
        for (conn, request) in self.screen.take_all() {
            self.shared
                .record_refusal(&conn, &request, RecordResult::Unavailable);
        }
        clx::at_the_end(&mut self.close);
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
        clx: Clx,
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

        fn clx(&self) -> &Clx {
            &self.clx
        }

        fn user_dragging_or_resizing(&self) -> bool {
            false
        }

        fn apply(&mut self, action: Action, author: &Author) -> bool {
            self.applied += 1;
            self.state.dispatch_as(action, author, Instant::now());
            true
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
                clx: Clx::default(),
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
            held: false,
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
        rig.channel
            .publish(&rig.window.state, &rig.window.charts, &rig.window.clx);
        rig.register(&conn);
        rig.channel
            .publish(&rig.window.state, &rig.window.charts, &rig.window.clx);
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

    #[test]
    fn a_connection_has_one_picture_waiting_until_it_is_written() {
        let rig = rig();
        let conn = rig.let_in();
        conn.admit(1, false).unwrap();
        assert!(conn.claim_screen(1));
        assert!(!conn.claim_screen(2));
        conn.answer_screen(1, r#"{"png":""}"#);
        assert!(!conn.claim_screen(2), "it waits to be written");
        assert_eq!(line(&conn), json!({"id": 1, "ok": {"png": ""}}));
        assert!(!conn.claim_screen(2), "it is being written");
        conn.sent();
        assert!(conn.claim_screen(2));
        // A refusal frees it too.
        conn.admit(2, false).unwrap();
        conn.refuse(2, Refusal::FORBIDDEN);
        assert!(conn.claim_screen(3));
    }

    #[test]
    fn a_refusal_that_reuses_the_id_of_a_picture_being_written_does_not_free_the_limit() {
        let rig = rig();
        let conn = rig.let_in();
        conn.admit(1, false).unwrap();
        assert!(conn.claim_screen(1));
        conn.answer_screen(1, "{}");
        line(&conn);
        // Its id is free once it was taken to be written.
        conn.admit(1, false).unwrap();
        assert!(!conn.claim_screen(1));
        conn.refuse(1, Refusal::FORBIDDEN);
        assert!(!conn.claim_screen(2), "a second picture would be queued");
        conn.sent();
        assert!(conn.claim_screen(2));
    }

    #[test]
    fn a_picture_that_is_not_read_leaves_the_other_lines_their_own_limits() {
        let rig = rig();
        let conn = rig.let_in();
        conn.admit(1, false).unwrap();
        assert!(conn.claim_screen(1));
        conn.answer_screen(1, &json!("x".repeat(2 * 1024 * 1024)).to_string());
        let room = |conn: &Conn| {
            tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap()
                .block_on(async {
                    tokio::time::timeout(Duration::from_millis(20), conn.room())
                        .await
                        .is_ok()
                })
        };
        assert!(room(&conn), "no more requests would be read");
        conn.admit(2, true).unwrap();
        assert!(conn.event(2, &json!({}), 4), "the watch would lag");
        // The others have their limit of bytes as before.
        conn.admit(3, false).unwrap();
        conn.answer(3, json!("x".repeat(2 * 1024 * 1024)));
        assert!(!room(&conn));
        assert!(!conn.event(2, &json!({}), 4));
    }

    #[test]
    fn publish_builds_each_target_once_per_frame_skips_unchanged_and_checks_rights_per_watch() {
        let mut rig = rig();
        // Add a second agent with workspace:r so we can revoke one while keeping the other.
        let other_name = AgentName::parse("other").unwrap();
        settings(rig.dir.path()).add_agent(&other_name).unwrap();
        settings(rig.dir.path())
            .set_module_rights(
                &other_name,
                ControlModule::Workspace,
                ControlRights::parse("r--").unwrap(),
            )
            .unwrap();
        settings(rig.dir.path())
            .set_module_rights(
                &other_name,
                ControlModule::Positions,
                ControlRights::parse("r--").unwrap(),
            )
            .unwrap();
        settings(rig.dir.path())
            .set_module_rights(
                &AgentName::parse("helper").unwrap(),
                ControlModule::Positions,
                ControlRights::parse("r--").unwrap(),
            )
            .unwrap();

        let loaded = match settings(rig.dir.path()).load().unwrap().load {
            SettingsLoad::Loaded(s) => s,
            _ => panic!("valid settings"),
        };
        let helper_conn = rig.let_in();
        let other_conn = Arc::new(Conn::new(
            other_name.clone(),
            loaded.agent_token_digest(&other_name).unwrap().clone(),
        ));
        rig.register(&helper_conn);
        rig.register(&other_conn);

        let pos_id = rig
            .window
            .state
            .workspace
            .layout
            .views
            .iter()
            .find(|v| v.kind == "positions")
            .unwrap()
            .id
            .clone();

        // Three watches on Workspace, two on Positions, two on Window, two on Session.
        for (conn, id) in [(&helper_conn, 1), (&helper_conn, 2), (&other_conn, 1)] {
            conn.admit(id, true).unwrap();
            rig.channel.add_watch(
                Arc::clone(conn),
                id,
                Target::Workspace,
                ControlOperation::ReadWorkspace,
                &rig.window.state,
            );
        }
        for (conn, id) in [(&helper_conn, 3), (&other_conn, 2)] {
            conn.admit(id, true).unwrap();
            rig.channel.add_watch(
                Arc::clone(conn),
                id,
                Target::ClientView {
                    id: pos_id.clone(),
                    module: ControlModule::Positions,
                },
                ControlOperation::ReadView(ControlModule::Positions),
                &rig.window.state,
            );
        }
        for (conn, id) in [(&helper_conn, 4), (&other_conn, 3)] {
            conn.admit(id, true).unwrap();
            rig.channel.add_watch(
                Arc::clone(conn),
                id,
                Target::Window,
                ControlOperation::ReadWindow,
                &rig.window.state,
            );
        }

        // Frame 1: each target is built ONCE, even with multiple watches!
        rig.channel
            .publish(&rig.window.state, &rig.window.charts, &rig.window.clx);
        assert_eq!(rig.channel.cache.builds.workspace, 1);
        assert_eq!(rig.channel.cache.builds.client_view, 1);
        assert_eq!(rig.channel.cache.builds.window, 1);
        for _ in 0..4 {
            assert!(line(&helper_conn).get("event").is_some());
        }
        for _ in 0..3 {
            assert!(line(&other_conn).get("event").is_some());
        }

        // Frame 2 & 3 with NO source changes: ZERO additional builds!
        rig.channel
            .publish(&rig.window.state, &rig.window.charts, &rig.window.clx);
        rig.channel
            .publish(&rig.window.state, &rig.window.charts, &rig.window.clx);
        assert_eq!(rig.channel.cache.builds.workspace, 1);
        assert_eq!(rig.channel.cache.builds.client_view, 1);
        assert_eq!(rig.channel.cache.builds.window, 1);

        // Revoke `other`'s workspace right: `other`'s workspace and window watches close with
        // `grant_revoked`, while `helper`'s watches stay open and still see changes!
        settings(rig.dir.path())
            .set_module_rights(&other_name, ControlModule::Workspace, ControlRights::NONE)
            .unwrap();
        rig.window.state.workspace.revision += 1;
        rig.channel
            .publish(&rig.window.state, &rig.window.charts, &rig.window.clx);
        assert_eq!(rig.channel.cache.builds.workspace, 2);
        assert_eq!(rig.channel.cache.builds.client_view, 1);
        assert_eq!(rig.channel.cache.builds.window, 1);
        let closed_1 = line(&other_conn);
        let closed_2 = line(&other_conn);
        assert_eq!(closed_1["closed"], "grant_revoked");
        assert_eq!(closed_2["closed"], "grant_revoked");
        assert!(line(&helper_conn).get("event").is_some());
        assert!(line(&helper_conn).get("event").is_some());
    }
}
