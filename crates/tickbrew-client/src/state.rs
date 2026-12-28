use std::{
    collections::BTreeMap,
    path::PathBuf,
    time::{Duration, Instant},
};

use serde_json::json;
use tickbrew_client_core::{
    ArrangementNode, View, WORKSPACE_SCHEMA, Workspace, WorkspaceFile, WorkspaceFileError,
    WorkspaceLoad, WorkspaceOp,
};

use crate::{
    config::{CliConfig, default_workspace_path},
    gateway::GatewayEvent,
    layout::{largest_tabs_path, tabs_path_for_view},
    theme::ThemeMode,
};

pub const INTERVALS: &[&str] = &["1m", "5m", "15m", "1h", "4h", "1D"];
pub const KNOWN_MODULE_KINDS: &[&str] = &["chart", "watchlist", "positions", "orders", "account"];

pub fn module_title(kind: &str) -> String {
    match kind {
        "chart" => "Chart".to_owned(),
        "watchlist" => "Watchlist".to_owned(),
        "positions" => "Positions".to_owned(),
        "orders" => "Orders".to_owned(),
        "account" => "Account".to_owned(),
        other => other.to_owned(),
    }
}

pub fn module_placeholder_copy(kind: &str) -> String {
    match kind {
        "chart" => "Time bars built from live quotes will appear here.".to_owned(),
        "watchlist" => "Account instruments and live quotes will appear here.".to_owned(),
        "positions" => "Open and closed positions will appear here.".to_owned(),
        "orders" => "Working, pending and unknown orders will appear here.".to_owned(),
        "account" => "Account balance, link state and details will appear here.".to_owned(),
        other => format!("Unknown module \"{other}\" — layout slot and settings preserved."),
    }
}

/// Extracts the display symbol from a canonical instrument path
/// (`adapter:/.../instruments/<kind>/<symbol>`), falling back to the raw string.
pub fn display_symbol(instrument_path: &str) -> &str {
    instrument_path
        .rsplit('/')
        .next()
        .filter(|s| !s.is_empty())
        .unwrap_or(instrument_path)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountOption {
    pub path: String,
    pub title: String,
    pub broker: Option<String>,
    pub environment: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectionState {
    Disconnected,
    Connecting { server: String },
    Connected { server: String, user: String },
    Failed { server: String, cause: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkspaceStatus {
    InMemory,
    Clean,
    Dirty { since: Instant },
    Saved,
    Conflict(String),
    ReadOnlyNewerSchema { schema: u64, supported: u64 },
    MovedAside { moved_to: PathBuf, reason: String },
    SaveError(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    AddModule {
        kind: String,
    },
    CloseModule {
        view_id: String,
    },
    SetModuleLinkGroup {
        view_id: String,
        link_group: Option<String>,
    },
    SetInterval {
        interval: String,
    },
    ApplyArrangement {
        arrangement: ArrangementNode,
    },
    FocusView {
        view_id: String,
    },
    ToggleTheme,
    SetTheme(ThemeMode),
    SelectAccount(String),
    SubmitConnect {
        server: String,
        token: String,
    },
    RetryConnect,
    OpenConnectForm,
    CloseConnectForm,
    SaveWorkspaceNow,
}

#[derive(Debug, Default)]
pub struct DispatchOutcome {
    pub tree_needs_rebuild: bool,
    pub focus_view: Option<String>,
    pub connect_request: Option<(String, String)>,
    pub theme_changed: bool,
}

pub struct AppState {
    pub workspace: Workspace,
    pub workspace_file: Option<WorkspaceFile>,
    pub workspace_status: WorkspaceStatus,
    pub save_blocked: bool,
    pub theme_mode: ThemeMode,
    pub active_view_id: Option<String>,
    pub active_link_group: Option<String>,
    pub interval: String,
    pub connection: ConnectionState,
    pub accounts: Vec<AccountOption>,
    pub selected_account: Option<String>,
    pub show_connect_form: bool,
    pub connect_server_input: String,
    pub connect_token_input: String,
    pub explicit_workspace_path: Option<PathBuf>,
    pub save_debounce: Duration,
    last_connect_token: Option<String>,
}

impl std::fmt::Debug for AppState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AppState")
            .field("workspace_path", &self.workspace.path)
            .field("revision", &self.workspace.revision)
            .field("workspace_status", &self.workspace_status)
            .field("save_blocked", &self.save_blocked)
            .field("theme_mode", &self.theme_mode)
            .field("connection", &self.connection)
            .field("selected_account", &self.selected_account)
            .field("connect_token_input", &"<redacted>")
            .finish()
    }
}

impl AppState {
    pub fn new(config: CliConfig) -> Self {
        let explicit = config.workspace_path.clone();
        if let Some(path) = explicit {
            return Self::from_workspace_file(path, config);
        }

        let workspace = Workspace::first("local", "main");
        Self::init_with_workspace(workspace, None, WorkspaceStatus::InMemory, false, config)
    }

    pub fn from_workspace_file(path: PathBuf, config: CliConfig) -> Self {
        let mut state = Self::init_with_workspace(
            Workspace::first("local", "main"),
            None,
            WorkspaceStatus::InMemory,
            false,
            config,
        );
        state.explicit_workspace_path = Some(path.clone());
        state.load_workspace_file(path, "local");
        state
    }

    fn init_with_workspace(
        workspace: Workspace,
        workspace_file: Option<WorkspaceFile>,
        workspace_status: WorkspaceStatus,
        save_blocked: bool,
        config: CliConfig,
    ) -> Self {
        let active_view_id = workspace.layout.views.first().map(|v| v.id.clone());
        let active_link_group = workspace.layout.link_groups.first().map(|g| g.id.clone());
        let interval = read_chart_interval(&workspace).unwrap_or_else(|| "1m".to_owned());
        let has_token = config.token.as_ref().is_some_and(|t| !t.is_empty());

        Self {
            workspace,
            workspace_file,
            workspace_status,
            save_blocked,
            theme_mode: ThemeMode::Dark,
            active_view_id,
            active_link_group,
            interval,
            connection: ConnectionState::Disconnected,
            accounts: Vec::new(),
            selected_account: None,
            show_connect_form: !has_token,
            connect_server_input: config.server,
            connect_token_input: String::new(),
            explicit_workspace_path: config.workspace_path,
            save_debounce: Duration::from_secs(1),
            last_connect_token: config.token,
        }
    }

    pub fn initial_connect_credentials(&self) -> Option<(String, String)> {
        self.last_connect_token
            .as_ref()
            .filter(|t| !t.is_empty())
            .map(|t| (self.connect_server_input.clone(), t.clone()))
    }

    pub fn load_workspace_file(&mut self, path: PathBuf, owner: &str) {
        match WorkspaceFile::load(&path) {
            Ok((file, WorkspaceLoad::Loaded(ws))) => {
                self.workspace = ws;
                self.workspace_file = Some(file);
                self.workspace_status = WorkspaceStatus::Clean;
                self.save_blocked = false;
            }
            Ok((file, WorkspaceLoad::Missing)) => {
                self.workspace = Workspace::first(owner, "main");
                self.workspace_file = Some(file);
                self.workspace_status = WorkspaceStatus::Clean;
                self.save_blocked = false;
            }
            Ok((file, WorkspaceLoad::NewerSchema(ws))) => {
                let schema = ws.schema;
                self.workspace = ws;
                self.workspace_file = Some(file);
                self.workspace_status = WorkspaceStatus::ReadOnlyNewerSchema {
                    schema,
                    supported: WORKSPACE_SCHEMA,
                };
                self.save_blocked = true;
            }
            Ok((file, WorkspaceLoad::MovedAside { moved_to, reason })) => {
                self.workspace = Workspace::first(owner, "main");
                self.workspace_file = Some(file);
                self.workspace_status = WorkspaceStatus::MovedAside { moved_to, reason };
                self.save_blocked = true;
            }
            Err(err) => {
                self.workspace = Workspace::first(owner, "main");
                self.workspace_file = None;
                self.workspace_status = WorkspaceStatus::SaveError(err.to_string());
                self.save_blocked = true;
            }
        }
        self.sync_derived_from_workspace();
    }

    fn sync_derived_from_workspace(&mut self) {
        if let Some(active) = &self.active_view_id
            && !self.workspace.layout.views.iter().any(|v| v.id == *active)
        {
            self.active_view_id = None;
        }
        if self.active_view_id.is_none() {
            self.active_view_id = self.workspace.layout.views.first().map(|v| v.id.clone());
        }
        if self.active_link_group.is_none() {
            self.active_link_group = self
                .workspace
                .layout
                .link_groups
                .first()
                .map(|g| g.id.clone());
        }
        if let Some(iv) = read_chart_interval(&self.workspace) {
            self.interval = iv;
        }
    }

    pub fn active_link_group_symbol(&self) -> Option<&str> {
        let group = self.active_link_group.as_deref()?;
        self.workspace
            .live
            .bindings
            .get(group)
            .map(|s| display_symbol(s))
    }

    pub fn active_link_group_color(&self) -> Option<&str> {
        let group = self.active_link_group.as_deref()?;
        self.workspace
            .layout
            .link_groups
            .iter()
            .find(|g| g.id == group)
            .map(|g| g.color.as_str())
    }

    pub fn link_group_color(&self, group_id: &str) -> Option<&str> {
        self.workspace
            .layout
            .link_groups
            .iter()
            .find(|g| g.id == group_id)
            .map(|g| g.color.as_str())
    }

    pub fn is_read_only(&self) -> bool {
        self.workspace.schema > WORKSPACE_SCHEMA
            || self
                .workspace_file
                .as_ref()
                .is_some_and(WorkspaceFile::is_read_only)
    }

    pub fn dispatch(&mut self, action: Action, now: Instant) -> DispatchOutcome {
        let mut outcome = DispatchOutcome::default();
        match action {
            Action::AddModule { kind } => {
                if self.is_read_only() {
                    return outcome;
                }
                let Some(window) = self.workspace.layout.windows.first() else {
                    return outcome;
                };
                let window_id = window.id.clone();
                let path = self
                    .active_view_id
                    .as_deref()
                    .and_then(|vid| tabs_path_for_view(&window.arrangement, vid))
                    .unwrap_or_else(|| largest_tabs_path(&window.arrangement));

                let link_group = if matches!(kind.as_str(), "chart" | "watchlist") {
                    self.active_link_group.clone()
                } else {
                    None
                };

                let new_id = self.workspace.new_view_id();
                let view = View {
                    id: new_id.clone(),
                    kind,
                    link_group,
                    settings: None,
                    extra: BTreeMap::new(),
                };
                if self
                    .workspace
                    .apply(&[WorkspaceOp::AddView {
                        view,
                        window: window_id,
                        path,
                    }])
                    .is_ok()
                {
                    self.active_view_id = Some(new_id.clone());
                    self.mark_dirty(now);
                    outcome.tree_needs_rebuild = true;
                    outcome.focus_view = Some(new_id);
                }
            }

            Action::CloseModule { view_id } => {
                if self.is_read_only() {
                    return outcome;
                }
                if self
                    .workspace
                    .apply(&[WorkspaceOp::RemoveView { id: view_id }])
                    .is_ok()
                {
                    self.sync_derived_from_workspace();
                    self.mark_dirty(now);
                    outcome.tree_needs_rebuild = true;
                }
            }

            Action::SetModuleLinkGroup {
                view_id,
                link_group,
            } => {
                if self.is_read_only() {
                    return outcome;
                }
                let existing_settings = self
                    .workspace
                    .layout
                    .views
                    .iter()
                    .find(|v| v.id == view_id)
                    .and_then(|v| v.settings.clone());
                if self
                    .workspace
                    .apply(&[WorkspaceOp::SetView {
                        id: view_id,
                        settings: existing_settings,
                        link_group: Some(link_group),
                    }])
                    .is_ok()
                {
                    self.mark_dirty(now);
                }
            }

            Action::SetInterval { interval } => {
                self.interval = interval.clone();
                if self.is_read_only() {
                    return outcome;
                }
                let target_chart = self
                    .active_view_id
                    .as_deref()
                    .and_then(|id| {
                        self.workspace
                            .layout
                            .views
                            .iter()
                            .find(|v| v.id == id && v.kind == "chart")
                    })
                    .or_else(|| {
                        self.workspace
                            .layout
                            .views
                            .iter()
                            .find(|v| v.kind == "chart")
                    })
                    .cloned();
                if let Some(chart) = target_chart {
                    let mut settings = chart.settings.unwrap_or_else(|| json!({}));
                    if let Some(obj) = settings.as_object_mut() {
                        obj.insert(
                            "bars".to_owned(),
                            json!({ "type": "time", "size": interval }),
                        );
                    }
                    if self
                        .workspace
                        .apply(&[WorkspaceOp::SetView {
                            id: chart.id,
                            settings: Some(settings),
                            link_group: None,
                        }])
                        .is_ok()
                    {
                        self.mark_dirty(now);
                    }
                }
            }

            Action::ApplyArrangement { arrangement } => {
                if self.is_read_only() {
                    return outcome;
                }
                let Some(window) = self.workspace.layout.windows.first() else {
                    return outcome;
                };
                if window.arrangement == arrangement {
                    return outcome;
                }
                let window_id = window.id.clone();
                if self
                    .workspace
                    .apply(&[WorkspaceOp::Arrange {
                        window: window_id,
                        arrangement,
                    }])
                    .is_ok()
                {
                    self.mark_dirty(now);
                }
            }

            Action::FocusView { view_id } => {
                if let Some(view) = self.workspace.layout.views.iter().find(|v| v.id == view_id) {
                    self.active_view_id = Some(view_id);
                    if let Some(group) = &view.link_group {
                        self.active_link_group = Some(group.clone());
                    }
                }
            }

            Action::ToggleTheme => {
                self.theme_mode = self.theme_mode.toggle();
                outcome.theme_changed = true;
            }

            Action::SetTheme(mode) => {
                if self.theme_mode != mode {
                    self.theme_mode = mode;
                    outcome.theme_changed = true;
                }
            }

            Action::SelectAccount(path) => {
                if self.accounts.iter().any(|a| a.path == path) {
                    self.selected_account = Some(path);
                }
            }

            Action::SubmitConnect { server, token } => {
                let server = server.trim().to_owned();
                let token = token.trim().to_owned();
                self.connect_server_input = server.clone();
                if token.is_empty() {
                    self.connection = ConnectionState::Failed {
                        server,
                        cause: "token is required".to_owned(),
                    };
                    self.show_connect_form = true;
                    return outcome;
                }
                self.last_connect_token = Some(token.clone());
                self.connection = ConnectionState::Connecting {
                    server: server.clone(),
                };
                outcome.connect_request = Some((server, token));
            }

            Action::RetryConnect => {
                if let Some(token) = self.last_connect_token.clone() {
                    let server = self.connect_server_input.trim().to_owned();
                    self.connection = ConnectionState::Connecting {
                        server: server.clone(),
                    };
                    outcome.connect_request = Some((server, token));
                } else {
                    self.show_connect_form = true;
                }
            }

            Action::OpenConnectForm => {
                self.show_connect_form = true;
            }

            Action::CloseConnectForm => {
                self.show_connect_form = false;
            }

            Action::SaveWorkspaceNow => {
                self.save_workspace_now();
            }
        }
        outcome
    }

    pub fn apply_gateway_event(&mut self, event: GatewayEvent) -> bool {
        match event {
            GatewayEvent::Connected {
                server,
                user,
                accounts,
            } => {
                self.connection = ConnectionState::Connected {
                    server,
                    user: user.clone(),
                };
                self.accounts = accounts;
                self.selected_account = self.accounts.first().map(|a| a.path.clone());
                self.show_connect_form = false;

                // Load the user's default workspace file if no --workspace override was given.
                if self.explicit_workspace_path.is_none()
                    && self.workspace_file.is_none()
                    && let Some(path) = default_workspace_path(&user)
                {
                    self.load_workspace_file(path, &user);
                    return true;
                }
                false
            }
            GatewayEvent::ConnectFailed { server, cause } => {
                self.connection = ConnectionState::Failed { server, cause };
                self.show_connect_form = true;
                false
            }
        }
    }

    fn mark_dirty(&mut self, now: Instant) {
        if self.workspace_file.is_some() && !self.save_blocked {
            self.workspace_status = WorkspaceStatus::Dirty { since: now };
        }
    }

    pub fn poll_autosave(&mut self, now: Instant) {
        if self.save_blocked {
            return;
        }
        if let WorkspaceStatus::Dirty { since } = self.workspace_status
            && now.duration_since(since) >= self.save_debounce
        {
            self.save_workspace_now();
        }
    }

    pub fn save_workspace_now(&mut self) {
        if self.save_blocked {
            return;
        }
        let Some(file) = self.workspace_file.as_mut() else {
            return;
        };
        match file.save(&self.workspace) {
            Ok(()) => {
                self.workspace_status = WorkspaceStatus::Saved;
            }
            Err(WorkspaceFileError::Conflict { expected, actual }) => {
                self.save_blocked = true;
                self.workspace_status = WorkspaceStatus::Conflict(format!(
                    "Workspace conflict on disk (expected rev {:?}, found {:?}); file left untouched",
                    expected, actual
                ));
            }
            Err(WorkspaceFileError::NewerSchema { schema, supported }) => {
                self.save_blocked = true;
                self.workspace_status = WorkspaceStatus::ReadOnlyNewerSchema { schema, supported };
            }
            Err(other) => {
                self.workspace_status = WorkspaceStatus::SaveError(other.to_string());
            }
        }
    }

    pub fn save_on_exit(&mut self) {
        if self.save_blocked {
            return;
        }
        if matches!(self.workspace_status, WorkspaceStatus::Dirty { .. }) {
            self.save_workspace_now();
        }
    }
}

fn read_chart_interval(workspace: &Workspace) -> Option<String> {
    workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "chart")
        .and_then(|v| v.settings.as_ref())
        .and_then(|s| s.get("bars"))
        .and_then(|b| b.get("size"))
        .and_then(|s| s.as_str())
        .map(str::to_owned)
}
