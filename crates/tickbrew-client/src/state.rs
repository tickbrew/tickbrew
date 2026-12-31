use std::{
    collections::BTreeMap,
    path::PathBuf,
    time::{Duration, Instant},
};

use serde_json::json;
use tickbrew_client_core::{
    AccountView, ArrangementNode, BarsView, EngineRestartLoss, EngineView, QuoteView, SplitAxis,
    View, WORKSPACE_SCHEMA, Workspace, WorkspaceFile, WorkspaceFileError, WorkspaceLoad,
    WorkspaceOp, control::AgentName,
};

use crate::{
    clx::ClxChange,
    config::{CliConfig, config_base_dir},
    gateway::GatewayEvent,
    layout::{
        largest_tabs_path, split_tabs_at, sync_active_tabs, tabs_at_path, tabs_path_for_view,
    },
    rules::{
        OrderFilter, QuoteFlashState, account_of_instrument, account_parts_from_path,
        can_follow_link_group, canonical_instrument_path, engine_is_down,
        extract_group_symbol_targets, extract_view_symbol_targets, initial_selected_account,
        is_account_view_healthy, is_engine_link_lost, kind_symbol_of_instrument,
        next_link_group_color, next_link_group_id, parse_watchlist_symbols, rebind_ops_for_account,
        rebind_view_ops_for_account, unbind_other_account_ops, watchlist_add_symbol_settings,
        watchlist_remove_symbol_settings,
    },
    theme::{LINK_GROUP_COLORS, ThemeMode},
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
    pub currency: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct LiveData {
    pub account_path: Option<String>,
    pub account_view: Option<AccountView>,
    pub quotes: BTreeMap<String, QuoteView>,
    /// Bars of the instruments the charts show, at the chosen interval.
    pub bars: BTreeMap<String, BarsView>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SymbolSearchTarget {
    BindLinkGroup { group_id: String },
    BindView { view_id: String },
    AddToWatchlist { view_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SymbolSearchState {
    pub target: SymbolSearchTarget,
    pub query: String,
    pub selected_index: usize,
    pub just_opened: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectionState {
    Disconnected,
    Connecting { server: String },
    Connected { server: String, user: String },
    Failed { server: String, cause: String },
}

/// State of a manual reconnect attempt made to the same server with the same token while a session
/// already exists (preserving the session, its marked rows, and its automatic reconnection).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum ReconnectAttempt {
    #[default]
    Idle,
    Connecting {
        server: String,
    },
    Failed {
        server: String,
        cause: String,
    },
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
    CreateLinkGroup {
        view_id: String,
        color: Option<String>,
    },
    SelectLinkGroup(String),
    SetInterval {
        interval: String,
    },
    ApplyArrangement {
        arrangement: ArrangementNode,
    },
    FocusView {
        view_id: String,
    },
    ActivateTab {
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
    OpenSymbolSearch(SymbolSearchTarget),
    CloseSymbolSearch,
    BindLinkGroup {
        group_id: String,
        instrument: Option<String>,
    },
    BindView {
        view_id: String,
        instrument: Option<String>,
    },
    WatchlistAddSymbol {
        view_id: String,
        symbol_key: String,
    },
    WatchlistRemoveSymbol {
        view_id: String,
        symbol_key: String,
    },
    ToggleShowClosedPositions,
    SetShowClosedPositions(bool),
    SetOrderFilter(OrderFilter),
    DismissRestartNotice,
    ApplyWorkspace {
        ops: Vec<WorkspaceOp>,
    },
    ChartSetRange {
        view_id: String,
        from_ns: u64,
        to_ns: u64,
    },
    ChartFollowLatest {
        view_id: String,
    },
    /// The panic close, which the window keeps outside this state.
    Clx(ClxChange),
}

/// Who asks for a change: the person at the window, or an agent through the control channel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Author {
    User,
    Agent(AgentName),
}

pub struct ConnectRequest {
    pub server: String,
    pub token: String,
    pub preserve_session: bool,
}

impl std::fmt::Debug for ConnectRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectRequest")
            .field("server", &self.server)
            .field("token", &"<redacted>")
            .field("preserve_session", &self.preserve_session)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChartRangeAction {
    SetRange {
        view_id: String,
        from_ns: u64,
        to_ns: u64,
    },
    FollowLatest {
        view_id: String,
    },
}

#[derive(Debug, Default)]
pub struct DispatchOutcome {
    pub tree_needs_rebuild: bool,
    pub focus_view: Option<String>,
    pub chart_range: Option<ChartRangeAction>,
    pub connect_request: Option<ConnectRequest>,
    pub theme_changed: bool,
    pub feeds_reset: bool,
    pub account_feeds_reset: bool,
}

#[derive(Debug, Clone, Default)]
struct AccountRebindTargets {
    groups: BTreeMap<String, String>,
    views: BTreeMap<String, String>,
}

impl AccountRebindTargets {
    fn is_empty(&self) -> bool {
        self.groups.is_empty() && self.views.is_empty()
    }
}

pub struct AppState {
    pub workspace: Workspace,
    pub workspace_file: Option<WorkspaceFile>,
    pub workspace_status: WorkspaceStatus,
    pub save_blocked: bool,
    pub theme_mode: ThemeMode,
    pub active_view_id: Option<String>,
    pub active_tabs: Vec<String>,
    pub active_link_group: Option<String>,
    pub workspace_generation: u64,
    pub interval: String,
    pub connection: ConnectionState,
    pub reconnect_attempt: ReconnectAttempt,
    pub accounts: Vec<AccountOption>,
    pub selected_account: Option<String>,
    pub show_connect_form: bool,
    pub connect_server_input: String,
    pub connect_token_input: String,
    pub connect_form_error: Option<String>,
    pub explicit_workspace_path: Option<PathBuf>,
    pub workspace_base_dir: Option<PathBuf>,
    pub moved_aside: Option<(PathBuf, String)>,
    pub previous_workspace_notice: Option<String>,
    pub save_debounce: Duration,
    pub live_data: LiveData,
    pub engine_view: Option<EngineView>,
    pub show_closed_positions: bool,
    pub order_filter: OrderFilter,
    pub symbol_search: Option<SymbolSearchState>,
    pub quote_flashes: QuoteFlashState,
    pub clock_override: Option<(jiff::tz::TimeZone, jiff::civil::Date)>,
    dismissed_restart_loss: Option<(String, EngineRestartLoss)>,
    pending_account_rebind: Option<(String, AccountRebindTargets)>,
    loaded_workspace_owner: Option<(String, String)>,
    last_connect_server: Option<String>,
    last_connect_token: Option<String>,
    session_token: Option<String>,
    pending_connect_token: Option<String>,
    connect_form_from_reconnect_failure: bool,
    pane_sizes: BTreeMap<String, (f32, f32)>,
    agent_selected_account: bool,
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
            .field("reconnect_attempt", &self.reconnect_attempt)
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
        let active_tabs = workspace
            .layout
            .windows
            .first()
            .map(|w| sync_active_tabs(&w.arrangement, &[], None))
            .unwrap_or_default();
        let active_link_group = workspace.layout.link_groups.first().map(|g| g.id.clone());
        let interval = read_chart_interval(&workspace).unwrap_or_else(|| "1m".to_owned());
        let has_token = config.token.as_ref().is_some_and(|t| !t.is_empty());
        let last_connect_server = has_token.then(|| config.server.trim().to_owned());

        Self {
            workspace,
            workspace_file,
            workspace_status,
            save_blocked,
            theme_mode: ThemeMode::Dark,
            active_view_id,
            active_tabs,
            active_link_group,
            workspace_generation: 0,
            interval,
            connection: ConnectionState::Disconnected,
            reconnect_attempt: ReconnectAttempt::Idle,
            accounts: Vec::new(),
            selected_account: None,
            show_connect_form: !has_token,
            connect_server_input: config.server,
            connect_token_input: String::new(),
            connect_form_error: None,
            explicit_workspace_path: config.workspace_path,
            workspace_base_dir: None,
            moved_aside: None,
            previous_workspace_notice: None,
            save_debounce: Duration::from_secs(1),
            live_data: LiveData::default(),
            engine_view: None,
            show_closed_positions: false,
            order_filter: OrderFilter::Working,
            symbol_search: None,
            quote_flashes: QuoteFlashState::new(),
            clock_override: None,
            dismissed_restart_loss: None,
            pending_account_rebind: None,
            loaded_workspace_owner: None,
            last_connect_server,
            last_connect_token: config.token,
            session_token: None,
            pending_connect_token: None,
            connect_form_from_reconnect_failure: false,
            pane_sizes: BTreeMap::new(),
            agent_selected_account: false,
        }
    }

    pub fn set_live_data(&mut self, data: LiveData) {
        self.live_data = data;
    }

    pub fn active_account_view(&self) -> Option<&AccountView> {
        if !matches!(self.connection, ConnectionState::Connected { .. }) {
            return None;
        }
        let selected = self.selected_account.as_deref()?;
        if self.live_data.account_path.as_deref() != Some(selected) {
            return None;
        }
        self.live_data
            .account_view
            .as_ref()
            .filter(|v| v.account == selected)
    }

    pub fn active_quotes(&self) -> Option<&BTreeMap<String, QuoteView>> {
        if !matches!(self.connection, ConnectionState::Connected { .. }) {
            return None;
        }
        let selected = self.selected_account.as_deref()?;
        if self.live_data.account_path.as_deref() != Some(selected) {
            return None;
        }
        Some(&self.live_data.quotes)
    }

    pub fn active_bars(&self, instrument: &str) -> Option<&BarsView> {
        if !matches!(self.connection, ConnectionState::Connected { .. }) {
            return None;
        }
        let selected = self.selected_account.as_deref()?;
        if self.live_data.account_path.as_deref() != Some(selected) {
            return None;
        }
        if account_of_instrument(instrument) != Some(selected) {
            return None;
        }
        if !self.live_data.quotes.contains_key(instrument) {
            return None;
        }
        self.live_data.bars.get(instrument)
    }

    /// Returns the view's bound instrument only if it belongs to the currently selected account
    /// (so an old-account binding awaiting rebind is never painted under the new account).
    pub fn instrument_of_active_account(&self, view_id: &str) -> Option<&str> {
        let instrument = self.workspace.instrument_of(view_id)?;
        if let Some(selected) = self.selected_account.as_deref()
            && account_of_instrument(instrument) != Some(selected)
        {
            return None;
        }
        Some(instrument)
    }

    /// True while an account switch is waiting for the newly selected account's instruments list
    /// to become `Current` before rebinding or unbinding old-account bindings.
    pub fn is_pending_account_rebind(&self) -> bool {
        self.pending_account_rebind
            .as_ref()
            .is_some_and(|(target, _)| self.selected_account.as_deref() == Some(target.as_str()))
    }

    /// True when `view_id` (or its link group) has a symbol awaiting rebind after an account switch.
    pub fn is_view_pending_rebind(&self, view_id: &str) -> bool {
        let Some((target, targets)) = self.pending_account_rebind.as_ref() else {
            return false;
        };
        if self.selected_account.as_deref() != Some(target.as_str()) {
            return false;
        }
        let Some(view) = self.workspace.layout.views.iter().find(|v| v.id == view_id) else {
            return false;
        };
        match view.link_group.as_deref() {
            Some(group) => targets.groups.contains_key(group),
            None => targets.views.contains_key(view_id),
        }
    }

    fn pending_symbol_target_of(&self, view_id: &str) -> Option<String> {
        let (target, targets) = self.pending_account_rebind.as_ref()?;
        if self.selected_account.as_deref() != Some(target.as_str()) {
            return None;
        }
        let view = self
            .workspace
            .layout
            .views
            .iter()
            .find(|v| v.id == view_id)?;
        match view.link_group.as_deref() {
            Some(group) => targets.groups.get(group).cloned(),
            None => targets.views.get(view_id).cloned(),
        }
        .or_else(|| {
            self.workspace
                .instrument_of(view_id)
                .and_then(kind_symbol_of_instrument)
                .map(str::to_owned)
        })
    }

    /// True when the active account's primary streams report `StreamStatus::LinkLost`.
    pub fn is_gateway_link_lost(&self) -> bool {
        let Some(view) = self.active_account_view() else {
            return false;
        };
        matches!(
            view.orders.status,
            tickbrew_client_core::StreamStatus::LinkLost { .. }
        ) || matches!(
            view.positions.status,
            tickbrew_client_core::StreamStatus::LinkLost { .. }
        ) || matches!(
            view.balance.status,
            tickbrew_client_core::StreamStatus::LinkLost { .. }
        )
    }

    /// True when the Gateway reports `state == "unknown"` on `<account>/link` (engine link lost).
    pub fn is_engine_link_lost(&self) -> bool {
        self.active_account_view().is_some_and(is_engine_link_lost)
    }

    /// True when the engine is unavailable (either `<account>/link` is `unknown` or `engine:/`
    /// reports the engine is not running).
    pub fn is_engine_down(&self) -> bool {
        self.is_engine_link_lost() || engine_is_down(self.engine_view.as_ref())
    }

    /// Visible simulated-engine restart loss notice for the selected account, unless already
    /// dismissed.
    pub fn visible_restart_loss(&self) -> Option<&EngineRestartLoss> {
        let view = self.active_account_view()?;
        let loss = view.restart_loss.as_ref()?;
        if let Some((acc, dismissed)) = &self.dismissed_restart_loss
            && acc == &view.account
            && dismissed.restart_id == loss.restart_id
            && loss.positions <= dismissed.positions
            && loss.orders <= dismissed.orders
        {
            return None;
        }
        Some(loss)
    }

    /// True when the active account's core streams are healthy (`orders`, `positions`, and
    /// `balance` are `Current`, or `balance` has not been reported by the Gateway yet).
    pub fn is_session_healthy(&self) -> bool {
        self.active_account_view()
            .is_some_and(is_account_view_healthy)
    }

    /// Records the last rendered screen dimensions `(width, height)` of each view's containing pane.
    pub fn set_pane_sizes(&mut self, sizes: BTreeMap<String, (f32, f32)>) {
        self.pane_sizes = sizes;
    }

    /// Clears a prior same-session manual reconnect failure whenever the preserved session is
    /// healthy (level-triggered on orders, positions, and balance).
    pub fn note_stream_health(&mut self) {
        if !self.is_session_healthy() {
            return;
        }
        if matches!(self.reconnect_attempt, ReconnectAttempt::Failed { .. }) {
            self.reconnect_attempt = ReconnectAttempt::Idle;
            if self.connect_form_from_reconnect_failure {
                let same_server = match &self.connection {
                    ConnectionState::Connected { server, .. } => {
                        normalize_server(&self.connect_server_input) == normalize_server(server)
                    }
                    _ => false,
                };
                if same_server {
                    self.show_connect_form = false;
                }
                self.connect_form_from_reconnect_failure = false;
            }
        }
    }

    fn last_submitted_credentials(&self) -> Option<(&str, &str)> {
        let server = self.last_connect_server.as_deref()?;
        let token = self.last_connect_token.as_deref()?;
        if server.is_empty() || token.is_empty() {
            return None;
        }
        Some((server, token))
    }

    fn is_same_session(&self, server: &str, token: &str) -> bool {
        let ConnectionState::Connected {
            server: current_server,
            ..
        } = &self.connection
        else {
            return false;
        };
        let Some(current_token) = self
            .session_token
            .as_deref()
            .or(self.last_connect_token.as_deref())
        else {
            return false;
        };
        !token.is_empty()
            && normalize_server(server) == normalize_server(current_server)
            && token == current_token
    }

    pub fn can_retry_same_server(&self, server_input: &str) -> bool {
        let Some((submitted_server, _)) = self.last_submitted_credentials() else {
            return false;
        };
        let target = normalize_server(server_input);
        if normalize_server(submitted_server) != target {
            return false;
        }
        match (&self.connection, &self.reconnect_attempt) {
            (_, ReconnectAttempt::Failed { server, .. })
            | (ConnectionState::Failed { server, .. }, _) => normalize_server(server) == target,
            _ => false,
        }
    }

    /// Whether a retry has something to do: the last attempt failed, and the address and token the window submitted
    /// last are the ones of that attempt. What a person is writing in the connect form plays no part.
    pub fn can_retry(&self) -> bool {
        self.last_submitted_credentials()
            .is_some_and(|(server, _)| self.can_retry_same_server(server))
    }

    /// True after an agent selected an account and until a person selects one: the next panic close of a person asks
    /// for confirmation, whatever the settings of the account say.
    pub fn agent_selected_account(&self) -> bool {
        self.agent_selected_account
    }

    /// A person answered the confirmation of their own panic close: they saw which account is selected.
    pub(crate) fn agent_selection_seen(&mut self) {
        self.agent_selected_account = false;
    }

    pub fn display_clock(&self) -> (jiff::tz::TimeZone, jiff::civil::Date) {
        if let Some((tz, today)) = &self.clock_override {
            return (tz.clone(), *today);
        }
        let now = jiff::Zoned::now();
        (now.time_zone().clone(), now.date())
    }

    pub fn apply_pending_rebind_if_ready(&mut self, now: Instant) {
        let Some((target_acc, _)) = self.pending_account_rebind.as_ref() else {
            return;
        };
        if self.selected_account.as_deref() != Some(target_acc.as_str()) {
            self.pending_account_rebind = None;
            return;
        }
        let Some(view) = self.active_account_view() else {
            return;
        };
        if !view.instruments.status.is_current() {
            return;
        }
        let instruments = std::sync::Arc::clone(&view.instruments.items);
        let Some((target_acc, targets)) = self.pending_account_rebind.take() else {
            return;
        };
        if self.keeps_its_bindings() {
            return;
        }
        let mut ops =
            rebind_ops_for_account(&self.workspace, &targets.groups, &target_acc, &instruments);
        ops.extend(rebind_view_ops_for_account(
            &self.workspace,
            &targets.views,
            &target_acc,
            &instruments,
        ));
        for unbind_op in unbind_other_account_ops(&self.workspace, &target_acc) {
            let already_handled = match &unbind_op {
                WorkspaceOp::Bind {
                    group: Some(g),
                    view: None,
                    ..
                } => targets.groups.contains_key(g),
                WorkspaceOp::Bind {
                    group: None,
                    view: Some(v),
                    ..
                } => targets.views.contains_key(v),
                _ => false,
            };
            if !already_handled {
                ops.push(unbind_op);
            }
        }
        if !ops.is_empty() && self.workspace.apply(&ops).is_ok() {
            self.mark_dirty(now);
        }
    }

    pub fn initial_connect_credentials(&self) -> Option<(String, String)> {
        self.last_submitted_credentials()
            .map(|(server, token)| (server.to_owned(), token.to_owned()))
    }

    pub fn follow_account_rename(&mut self, old: &str, new: &str, now: Instant) {
        if old == new {
            return;
        }
        if self.selected_account.as_deref() == Some(old) {
            self.selected_account = Some(new.to_owned());
        }
        if self.live_data.account_path.as_deref() == Some(old) {
            self.live_data.account_path = Some(new.to_owned());
        }
        if let Some((target, _)) = self.pending_account_rebind.as_mut()
            && target == old
        {
            *target = new.to_owned();
        }
        if self.accounts.iter().any(|a| a.path == new) {
            self.accounts.retain(|a| a.path != old);
        } else if let Some(acc) = self.accounts.iter_mut().find(|a| a.path == old) {
            let (broker, env, name) = account_parts_from_path(new);
            acc.path = new.to_owned();
            if let Some(name) = name {
                acc.title = name;
            }
            if broker.is_some() {
                acc.broker = broker;
            }
            if env.is_some() {
                acc.environment = env;
            }
        }

        if !self.keeps_its_bindings() {
            let mut ops = Vec::new();
            for (group_id, instrument) in &self.workspace.live.bindings {
                if account_of_instrument(instrument) == Some(old)
                    && let Some(key) = kind_symbol_of_instrument(instrument)
                {
                    ops.push(WorkspaceOp::Bind {
                        group: Some(group_id.clone()),
                        view: None,
                        instrument: Some(canonical_instrument_path(new, key)),
                    });
                }
            }
            for (view_id, live) in &self.workspace.live.views {
                if let Some(instrument) = &live.instrument
                    && account_of_instrument(instrument) == Some(old)
                    && let Some(key) = kind_symbol_of_instrument(instrument)
                    && self
                        .workspace
                        .layout
                        .views
                        .iter()
                        .any(|v| v.id == *view_id && v.link_group.is_none())
                {
                    ops.push(WorkspaceOp::Bind {
                        group: None,
                        view: Some(view_id.clone()),
                        instrument: Some(canonical_instrument_path(new, key)),
                    });
                }
            }
            if !ops.is_empty() && self.workspace.apply(&ops).is_ok() {
                self.mark_dirty(now);
            }
        }
    }

    pub fn load_workspace_file(&mut self, path: PathBuf, owner: &str) {
        self.moved_aside = None;
        match WorkspaceFile::load(&path) {
            Ok((file, WorkspaceLoad::Loaded(ws))) => {
                self.workspace = ws;
                self.workspace_file = Some(file);
                self.workspace_status = WorkspaceStatus::Clean;
                self.save_blocked = false;
            }
            Ok((file, WorkspaceLoad::ReadOnly(ws))) => {
                self.workspace = ws;
                self.workspace_file = Some(file);
                self.workspace_status = WorkspaceStatus::Conflict(
                    "Read-only: workspace directory is not writable; changes will not be saved"
                        .to_owned(),
                );
                self.save_blocked = true;
            }
            Ok((file, WorkspaceLoad::Missing)) => {
                self.workspace = Workspace::first(owner, "main");
                let read_only = file.is_read_only();
                self.workspace_file = Some(file);
                if read_only {
                    self.workspace_status = WorkspaceStatus::Conflict(
                        "Read-only: workspace directory is not writable; changes will not be saved"
                            .to_owned(),
                    );
                    self.save_blocked = true;
                } else {
                    self.workspace_status = WorkspaceStatus::Clean;
                    self.save_blocked = false;
                }
            }
            Ok((file, WorkspaceLoad::NewerSchema { schema, workspace })) => {
                self.workspace = workspace.unwrap_or_else(|| Workspace::first(owner, "main"));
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
                self.moved_aside = Some((moved_to.clone(), reason.clone()));
                self.workspace_status = WorkspaceStatus::MovedAside { moved_to, reason };
                self.save_blocked = false;
            }
            Err(err) => {
                self.workspace = Workspace::first(owner, "main");
                self.workspace_file = None;
                self.workspace_status = WorkspaceStatus::SaveError(err.to_string());
                self.save_blocked = true;
            }
        }
        self.workspace_generation = self.workspace_generation.wrapping_add(1);
        self.active_tabs.clear();
        self.sync_derived_from_workspace();
    }

    fn sync_active_tabs_for(&mut self, focus_view: Option<&str>) {
        self.active_tabs = self
            .workspace
            .layout
            .windows
            .first()
            .map(|w| sync_active_tabs(&w.arrangement, &self.active_tabs, focus_view))
            .unwrap_or_default();
    }

    /// Returns `true` when `instrument` is an instrument of the connected session's selected
    /// account that the window could bind.
    pub fn can_bind_instrument(&self, instrument: &str) -> bool {
        if !matches!(self.connection, ConnectionState::Connected { .. }) {
            return false;
        }
        let Some(selected) = self.selected_account.as_deref() else {
            return false;
        };
        if account_of_instrument(instrument) != Some(selected) {
            return false;
        }
        let Some(account_view) = self.active_account_view() else {
            return false;
        };
        account_view.instruments.items.iter().any(|entry| {
            entry.path == instrument
                || kind_symbol_of_instrument(&entry.path)
                    .is_some_and(|key| canonical_instrument_path(selected, key) == instrument)
        })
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
        if let Some(active) = &self.active_link_group
            && !self
                .workspace
                .layout
                .link_groups
                .iter()
                .any(|g| g.id == *active)
        {
            self.active_link_group = None;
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
        self.sync_active_tabs_for(None);
    }

    pub fn link_group_symbol(&self, group_id: &str) -> Option<&str> {
        let instrument = self.workspace.live.bindings.get(group_id)?;
        if let Some(selected) = self.selected_account.as_deref()
            && account_of_instrument(instrument) != Some(selected)
        {
            return None;
        }
        Some(display_symbol(instrument))
    }

    /// Returns a warning message when the open symbol search cannot apply to its target.
    pub fn symbol_search_target_warning(&self) -> Option<&'static str> {
        let search = self.symbol_search.as_ref()?;
        if self.is_read_only() {
            return Some("Workspace is read-only");
        }
        match &search.target {
            SymbolSearchTarget::BindLinkGroup { group_id } => {
                if self
                    .workspace
                    .layout
                    .link_groups
                    .iter()
                    .any(|g| g.id == *group_id)
                {
                    None
                } else {
                    Some("No link group in workspace")
                }
            }
            SymbolSearchTarget::BindView { view_id } => match self
                .workspace
                .layout
                .views
                .iter()
                .find(|v| v.id == *view_id)
            {
                None => Some("Module is no longer open"),
                Some(v) if v.link_group.is_some() => Some("Module is linked to a group"),
                Some(_) => None,
            },
            SymbolSearchTarget::AddToWatchlist { view_id } => {
                if self.workspace.layout.views.iter().any(|v| v.id == *view_id) {
                    None
                } else {
                    Some("Module is no longer open")
                }
            }
        }
    }

    fn clear_bind_view_search(&mut self, view_id: &str) {
        if self.symbol_search.as_ref().is_some_and(
            |s| matches!(&s.target, SymbolSearchTarget::BindView { view_id: id } if id == view_id),
        ) {
            self.symbol_search = None;
        }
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

    /// True when the workspace takes no edit: it cannot be written, or what changed would never be saved.
    pub fn is_read_only(&self) -> bool {
        self.save_blocked || self.keeps_its_bindings()
    }

    /// True when the views do not even follow the account that is shown, in memory: the document cannot be written.
    /// A workspace whose saving is only blocked keeps following it.
    fn keeps_its_bindings(&self) -> bool {
        self.workspace.schema > WORKSPACE_SCHEMA
            || self
                .workspace_file
                .as_ref()
                .is_some_and(WorkspaceFile::is_read_only)
    }

    /// Applies an action of the person at the window.
    pub fn dispatch(&mut self, action: Action, now: Instant) -> DispatchOutcome {
        self.dispatch_as(action, &Author::User, now)
    }

    /// Applies an action of `author`: the one function through which the window and the agents change the state.
    pub fn dispatch_as(
        &mut self,
        action: Action,
        author: &Author,
        now: Instant,
    ) -> DispatchOutcome {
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
                let target_tabs = tabs_at_path(&window.arrangement, &path)
                    .map(|t| t.to_vec())
                    .unwrap_or_default();

                let link_group = if can_follow_link_group(&kind) {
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
                let ops = if target_tabs.is_empty() {
                    vec![WorkspaceOp::AddView {
                        view,
                        window: window_id,
                        path,
                    }]
                } else {
                    let pane_size = target_tabs
                        .iter()
                        .find_map(|vid| self.pane_sizes.get(vid).copied());
                    let axis = match pane_size {
                        Some((w, h)) if h > w => SplitAxis::Vertical,
                        _ => SplitAxis::Horizontal,
                    };
                    let arranged = split_tabs_at(&window.arrangement, &path, &new_id, axis);
                    vec![
                        WorkspaceOp::AddView {
                            view,
                            window: window_id.clone(),
                            path,
                        },
                        WorkspaceOp::Arrange {
                            window: window_id,
                            arrangement: arranged,
                        },
                    ]
                };
                if self.workspace.apply(&ops).is_ok() {
                    self.active_view_id = Some(new_id.clone());
                    self.sync_active_tabs_for(Some(&new_id));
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
                    .apply(&[WorkspaceOp::RemoveView {
                        id: view_id.clone(),
                    }])
                    .is_ok()
                {
                    if let Some((_, targets)) = self.pending_account_rebind.as_mut() {
                        targets.views.remove(&view_id);
                    }
                    if self.symbol_search.as_ref().is_some_and(|s| {
                        matches!(
                            &s.target,
                            SymbolSearchTarget::BindView { view_id: id }
                                | SymbolSearchTarget::AddToWatchlist { view_id: id }
                                if id == &view_id
                        )
                    }) {
                        self.symbol_search = None;
                    }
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
                let view_info = self
                    .workspace
                    .layout
                    .views
                    .iter()
                    .find(|v| v.id == view_id)
                    .map(|v| (v.kind.clone(), v.link_group.clone()));
                let Some((view_kind, prev_group)) = view_info else {
                    return outcome;
                };
                match link_group {
                    None => {
                        if prev_group.is_none() {
                            return outcome;
                        }
                        let keeps_instrument = can_follow_link_group(&view_kind);
                        let current_inst = keeps_instrument
                            .then(|| self.workspace.instrument_of(&view_id).map(str::to_owned))
                            .flatten();
                        let mut bind_instrument = None;
                        let mut pending_target = None;
                        if keeps_instrument {
                            match current_inst {
                                Some(inst) => match self.selected_account.as_deref() {
                                    Some(sel) if account_of_instrument(&inst) != Some(sel) => {
                                        if self.is_pending_account_rebind() {
                                            pending_target =
                                                self.pending_symbol_target_of(&view_id);
                                        }
                                    }
                                    _ => bind_instrument = Some(inst),
                                },
                                None if self.is_pending_account_rebind() => {
                                    pending_target = self.pending_symbol_target_of(&view_id);
                                }
                                None => {}
                            }
                        }
                        // Unlink first, then bind in the same apply (core rejects Bind on a linked view).
                        let mut ops = vec![WorkspaceOp::SetView {
                            id: view_id.clone(),
                            settings: None,
                            link_group: Some(None),
                        }];
                        if let Some(inst) = bind_instrument {
                            ops.push(WorkspaceOp::Bind {
                                group: None,
                                view: Some(view_id.clone()),
                                instrument: Some(inst),
                            });
                        }
                        if self.workspace.apply(&ops).is_ok() {
                            if let Some((_, targets)) = self.pending_account_rebind.as_mut() {
                                if let Some(sym_key) = pending_target {
                                    targets.views.insert(view_id, sym_key);
                                } else {
                                    targets.views.remove(&view_id);
                                }
                            }
                            self.mark_dirty(now);
                        }
                    }
                    Some(target_group) => {
                        let had_unlinked_binding = prev_group.is_none()
                            && self
                                .workspace
                                .live
                                .views
                                .get(&view_id)
                                .is_some_and(|l| l.instrument.is_some());
                        let mut ops = Vec::with_capacity(2);
                        if had_unlinked_binding {
                            ops.push(WorkspaceOp::Bind {
                                group: None,
                                view: Some(view_id.clone()),
                                instrument: None,
                            });
                        }
                        ops.push(WorkspaceOp::SetView {
                            id: view_id.clone(),
                            settings: None,
                            link_group: Some(Some(target_group)),
                        });
                        if self.workspace.apply(&ops).is_ok() {
                            if let Some((_, targets)) = self.pending_account_rebind.as_mut() {
                                targets.views.remove(&view_id);
                            }
                            self.clear_bind_view_search(&view_id);
                            self.mark_dirty(now);
                        }
                    }
                }
            }

            Action::CreateLinkGroup { view_id, color } => {
                if self.is_read_only() {
                    return outcome;
                }
                let Some(view) = self.workspace.layout.views.iter().find(|v| v.id == view_id)
                else {
                    return outcome;
                };
                if !can_follow_link_group(&view.kind) {
                    return outcome;
                }
                let had_unlinked_binding = view.link_group.is_none()
                    && self
                        .workspace
                        .live
                        .views
                        .get(&view_id)
                        .is_some_and(|l| l.instrument.is_some());
                let color_hex = match color {
                    Some(c) => c,
                    None => {
                        next_link_group_color(&self.workspace.layout.link_groups, LINK_GROUP_COLORS)
                            .hex
                            .to_owned()
                    }
                };
                let new_group_id = next_link_group_id(&self.workspace.layout.link_groups);
                let current_inst = self.workspace.instrument_of(&view_id).map(str::to_owned);

                let mut bind_instrument = None;
                let mut pending_target = None;
                match current_inst {
                    Some(inst) => match self.selected_account.as_deref() {
                        Some(sel) if account_of_instrument(&inst) != Some(sel) => {
                            if self.is_pending_account_rebind() {
                                pending_target = self.pending_symbol_target_of(&view_id);
                            }
                        }
                        _ => bind_instrument = Some(inst),
                    },
                    None if self.is_pending_account_rebind() => {
                        pending_target = self.pending_symbol_target_of(&view_id);
                    }
                    None => {}
                }

                let mut ops = Vec::with_capacity(4);
                ops.push(WorkspaceOp::SetLinkGroup {
                    id: new_group_id.clone(),
                    color: Some(color_hex),
                });
                if had_unlinked_binding {
                    ops.push(WorkspaceOp::Bind {
                        group: None,
                        view: Some(view_id.clone()),
                        instrument: None,
                    });
                }
                ops.push(WorkspaceOp::SetView {
                    id: view_id.clone(),
                    settings: None,
                    link_group: Some(Some(new_group_id.clone())),
                });
                if let Some(inst) = bind_instrument {
                    ops.push(WorkspaceOp::Bind {
                        group: Some(new_group_id.clone()),
                        view: None,
                        instrument: Some(inst),
                    });
                }

                if self.workspace.apply(&ops).is_ok() {
                    self.active_link_group = Some(new_group_id.clone());
                    if let Some((_, targets)) = self.pending_account_rebind.as_mut() {
                        targets.views.remove(&view_id);
                        if let Some(sym_key) = pending_target {
                            targets.groups.insert(new_group_id, sym_key);
                        }
                    }
                    self.clear_bind_view_search(&view_id);
                    self.sync_derived_from_workspace();
                    self.mark_dirty(now);
                }
            }

            Action::SelectLinkGroup(group_id) => {
                if self
                    .workspace
                    .layout
                    .link_groups
                    .iter()
                    .any(|g| g.id == group_id)
                {
                    self.active_link_group = Some(group_id);
                }
            }

            Action::SetInterval { interval } => {
                if self.is_read_only() {
                    return outcome;
                }
                self.interval = interval.clone();
                let ops: Vec<WorkspaceOp> = self
                    .workspace
                    .layout
                    .views
                    .iter()
                    .filter(|v| v.kind == "chart")
                    .map(|chart| {
                        let mut settings = chart.settings.clone().unwrap_or_else(|| json!({}));
                        if let Some(obj) = settings.as_object_mut() {
                            match obj
                                .get_mut("bars")
                                .and_then(serde_json::Value::as_object_mut)
                            {
                                Some(bars) => {
                                    bars.insert("type".to_owned(), json!("time"));
                                    bars.insert("size".to_owned(), json!(interval));
                                }
                                None => {
                                    obj.insert(
                                        "bars".to_owned(),
                                        json!({ "type": "time", "size": interval }),
                                    );
                                }
                            }
                        }
                        WorkspaceOp::SetView {
                            id: chart.id.clone(),
                            settings: Some(settings),
                            link_group: None,
                        }
                    })
                    .collect();
                if !ops.is_empty() && self.workspace.apply(&ops).is_ok() {
                    self.mark_dirty(now);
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
                    self.sync_active_tabs_for(None);
                    self.mark_dirty(now);
                }
            }

            Action::FocusView { view_id } => {
                if let Some(view) = self.workspace.layout.views.iter().find(|v| v.id == view_id) {
                    let group = view.link_group.clone();
                    self.active_view_id = Some(view_id.clone());
                    if let Some(group) = group {
                        self.active_link_group = Some(group);
                    }
                    self.sync_active_tabs_for(Some(&view_id));
                    outcome.focus_view = Some(view_id);
                }
            }

            Action::ActivateTab { view_id } => {
                if self.workspace.layout.views.iter().any(|v| v.id == view_id) {
                    self.sync_active_tabs_for(Some(&view_id));
                    outcome.focus_view = Some(view_id);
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
                if !self.accounts.iter().any(|a| a.path == path) {
                    return outcome;
                }
                self.agent_selected_account = matches!(author, Author::Agent(_));
                if self.selected_account.as_deref() == Some(path.as_str()) {
                    return outcome;
                }
                let targets = self
                    .pending_account_rebind
                    .take()
                    .map(|(_, targets)| targets)
                    .unwrap_or_else(|| AccountRebindTargets {
                        groups: extract_group_symbol_targets(&self.workspace),
                        views: extract_view_symbol_targets(&self.workspace),
                    });

                self.selected_account = Some(path.clone());
                self.live_data = LiveData {
                    account_path: Some(path.clone()),
                    ..LiveData::default()
                };
                self.quote_flashes.clear();
                self.symbol_search = None;
                outcome.account_feeds_reset = true;

                // Keep existing bindings intact in the workspace document until the new account's
                // instruments list is Current (rebind or unbind only then).
                let has_other_bindings =
                    !unbind_other_account_ops(&self.workspace, &path).is_empty();
                if !targets.is_empty() || has_other_bindings {
                    self.pending_account_rebind = Some((path, targets));
                }
            }

            Action::SubmitConnect { server, token } => {
                let server = server.trim().to_owned();
                let token = token.trim().to_owned();
                self.connect_server_input = server.clone();
                if token.is_empty() {
                    self.connect_form_error = Some("token is required".to_owned());
                    self.show_connect_form = true;
                    return outcome;
                }
                self.connect_form_error = None;
                let preserve_session = self.is_same_session(&server, &token);
                self.last_connect_server = Some(server.clone());
                self.last_connect_token = Some(token.clone());
                self.pending_connect_token = Some(token.clone());
                if preserve_session {
                    self.reconnect_attempt = ReconnectAttempt::Connecting {
                        server: server.clone(),
                    };
                } else {
                    self.session_token = None;
                    self.reconnect_attempt = ReconnectAttempt::Idle;
                    self.connect_form_from_reconnect_failure = false;
                    self.connection = ConnectionState::Connecting {
                        server: server.clone(),
                    };
                    self.accounts.clear();
                    self.selected_account = None;
                    self.live_data = LiveData::default();
                    self.engine_view = None;
                    self.dismissed_restart_loss = None;
                    self.quote_flashes.clear();
                    self.symbol_search = None;
                    self.pending_account_rebind = None;
                    outcome.feeds_reset = true;
                }
                outcome.connect_request = Some(ConnectRequest {
                    server,
                    token,
                    preserve_session,
                });
            }

            Action::RetryConnect => {
                self.connect_form_error = None;
                let failed_server = match (&self.connection, &self.reconnect_attempt) {
                    (_, ReconnectAttempt::Failed { server, .. })
                    | (ConnectionState::Failed { server, .. }, _) => Some(server.as_str()),
                    _ => None,
                };
                let retry_target =
                    self.last_submitted_credentials()
                        .and_then(|(submitted_server, token)| match failed_server {
                            Some(failed)
                                if normalize_server(failed)
                                    == normalize_server(submitted_server) =>
                            {
                                Some((failed.to_owned(), token.to_owned()))
                            }
                            Some(_) => None,
                            None => Some((submitted_server.to_owned(), token.to_owned())),
                        });
                if let Some((server, token)) = retry_target {
                    let preserve_session = self.is_same_session(&server, &token);
                    self.pending_connect_token = Some(token.clone());
                    if preserve_session {
                        self.reconnect_attempt = ReconnectAttempt::Connecting {
                            server: server.clone(),
                        };
                    } else {
                        self.session_token = None;
                        self.reconnect_attempt = ReconnectAttempt::Idle;
                        self.connect_form_from_reconnect_failure = false;
                        self.connection = ConnectionState::Connecting {
                            server: server.clone(),
                        };
                        self.accounts.clear();
                        self.selected_account = None;
                        self.live_data = LiveData::default();
                        self.engine_view = None;
                        self.dismissed_restart_loss = None;
                        self.quote_flashes.clear();
                        self.symbol_search = None;
                        self.pending_account_rebind = None;
                        outcome.feeds_reset = true;
                    }
                    outcome.connect_request = Some(ConnectRequest {
                        server,
                        token,
                        preserve_session,
                    });
                } else {
                    self.show_connect_form = true;
                }
            }

            Action::OpenConnectForm => {
                self.connect_form_error = None;
                self.connect_form_from_reconnect_failure = false;
                self.show_connect_form = true;
            }

            Action::CloseConnectForm => {
                self.connect_form_error = None;
                self.connect_form_from_reconnect_failure = false;
                self.show_connect_form = false;
            }

            Action::SaveWorkspaceNow => {
                self.save_workspace_now();
            }

            Action::OpenSymbolSearch(target) => {
                self.symbol_search = Some(SymbolSearchState {
                    target,
                    query: String::new(),
                    selected_index: 0,
                    just_opened: true,
                });
            }

            Action::CloseSymbolSearch => {
                self.symbol_search = None;
            }

            Action::BindLinkGroup {
                group_id,
                instrument,
            } => {
                if let Some((_, targets)) = self.pending_account_rebind.as_mut() {
                    targets.groups.remove(&group_id);
                }
                if self
                    .workspace
                    .layout
                    .link_groups
                    .iter()
                    .any(|g| g.id == group_id)
                {
                    self.active_link_group = Some(group_id.clone());
                }
                if self.is_read_only() {
                    return outcome;
                }
                if self
                    .workspace
                    .apply(&[WorkspaceOp::Bind {
                        group: Some(group_id),
                        view: None,
                        instrument,
                    }])
                    .is_ok()
                {
                    self.mark_dirty(now);
                }
            }

            Action::BindView {
                view_id,
                instrument,
            } => {
                if let Some((_, targets)) = self.pending_account_rebind.as_mut() {
                    targets.views.remove(&view_id);
                }
                if self.is_read_only() {
                    return outcome;
                }
                if self
                    .workspace
                    .apply(&[WorkspaceOp::Bind {
                        group: None,
                        view: Some(view_id),
                        instrument,
                    }])
                    .is_ok()
                {
                    self.mark_dirty(now);
                }
            }

            Action::WatchlistAddSymbol {
                view_id,
                symbol_key,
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
                let instruments_current = self
                    .active_account_view()
                    .is_some_and(|v| v.instruments.status.is_current());
                if parse_watchlist_symbols(existing_settings.as_ref()).is_none()
                    && !instruments_current
                {
                    return outcome;
                }
                let instruments = self
                    .active_account_view()
                    .map(|v| v.instruments.items.as_slice())
                    .unwrap_or(&[]);
                let next = watchlist_add_symbol_settings(
                    existing_settings.as_ref(),
                    instruments,
                    &symbol_key,
                );
                if self
                    .workspace
                    .apply(&[WorkspaceOp::SetView {
                        id: view_id,
                        settings: Some(next),
                        link_group: None,
                    }])
                    .is_ok()
                {
                    self.mark_dirty(now);
                }
            }

            Action::WatchlistRemoveSymbol {
                view_id,
                symbol_key,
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
                let instruments_current = self
                    .active_account_view()
                    .is_some_and(|v| v.instruments.status.is_current());
                if parse_watchlist_symbols(existing_settings.as_ref()).is_none()
                    && !instruments_current
                {
                    return outcome;
                }
                let instruments = self
                    .active_account_view()
                    .map(|v| v.instruments.items.as_slice())
                    .unwrap_or(&[]);
                let next = watchlist_remove_symbol_settings(
                    existing_settings.as_ref(),
                    instruments,
                    &symbol_key,
                );
                if self
                    .workspace
                    .apply(&[WorkspaceOp::SetView {
                        id: view_id,
                        settings: Some(next),
                        link_group: None,
                    }])
                    .is_ok()
                {
                    self.mark_dirty(now);
                }
            }

            Action::ToggleShowClosedPositions => {
                self.show_closed_positions = !self.show_closed_positions;
            }

            Action::SetShowClosedPositions(show) => {
                self.show_closed_positions = show;
            }

            Action::SetOrderFilter(filter) => {
                self.order_filter = filter;
            }

            Action::DismissRestartNotice => {
                if let Some(view) = self.active_account_view()
                    && let Some(loss) = view.restart_loss.clone()
                {
                    self.dismissed_restart_loss = Some((view.account.clone(), loss));
                }
            }

            Action::ApplyWorkspace { ops } => {
                if self.is_read_only() {
                    return outcome;
                }
                let prev_arrangement = self
                    .workspace
                    .layout
                    .windows
                    .first()
                    .map(|w| w.arrangement.clone());
                if self.workspace.apply(&ops).is_ok() {
                    let mut last_added: Option<String> = None;
                    let mut last_bound_group: Option<String> = None;
                    for op in &ops {
                        match op {
                            WorkspaceOp::AddView { view, .. } => {
                                last_added = Some(view.id.clone());
                            }
                            WorkspaceOp::RemoveView { id } => {
                                if let Some((_, targets)) = self.pending_account_rebind.as_mut() {
                                    targets.views.remove(id);
                                }
                            }
                            WorkspaceOp::SetLinkGroup { id, color: None } => {
                                if let Some((_, targets)) = self.pending_account_rebind.as_mut() {
                                    targets.groups.remove(id);
                                }
                            }
                            WorkspaceOp::Bind {
                                group: Some(group), ..
                            } => {
                                if let Some((_, targets)) = self.pending_account_rebind.as_mut() {
                                    targets.groups.remove(group);
                                }
                                last_bound_group = Some(group.clone());
                            }
                            WorkspaceOp::Bind {
                                view: Some(view_id),
                                ..
                            } => {
                                if let Some((_, targets)) = self.pending_account_rebind.as_mut() {
                                    targets.views.remove(view_id);
                                }
                            }
                            WorkspaceOp::SetView {
                                id,
                                link_group: Some(_),
                                ..
                            } => {
                                if let Some((_, targets)) = self.pending_account_rebind.as_mut() {
                                    targets.views.remove(id);
                                }
                            }
                            _ => {}
                        }
                    }

                    if let Some(search) = &self.symbol_search {
                        let invalid = match &search.target {
                            SymbolSearchTarget::BindLinkGroup { group_id } => !self
                                .workspace
                                .layout
                                .link_groups
                                .iter()
                                .any(|g| g.id == *group_id),
                            SymbolSearchTarget::BindView { view_id } => !self
                                .workspace
                                .layout
                                .views
                                .iter()
                                .any(|v| v.id == *view_id && v.link_group.is_none()),
                            SymbolSearchTarget::AddToWatchlist { view_id } => !self
                                .workspace
                                .layout
                                .views
                                .iter()
                                .any(|v| v.id == *view_id && v.kind == "watchlist"),
                        };
                        if invalid {
                            self.symbol_search = None;
                        }
                    }

                    if let Some(added) = last_added
                        && self.workspace.layout.views.iter().any(|v| v.id == added)
                    {
                        self.active_view_id = Some(added.clone());
                        outcome.focus_view = Some(added);
                    }
                    if let Some(group) = last_bound_group
                        && self
                            .workspace
                            .layout
                            .link_groups
                            .iter()
                            .any(|g| g.id == group)
                    {
                        self.active_link_group = Some(group);
                    }

                    self.sync_derived_from_workspace();
                    if outcome.focus_view.is_some() {
                        self.sync_active_tabs_for(outcome.focus_view.as_deref());
                    }
                    self.mark_dirty(now);

                    let next_arrangement = self
                        .workspace
                        .layout
                        .windows
                        .first()
                        .map(|w| &w.arrangement);
                    if next_arrangement != prev_arrangement.as_ref() {
                        outcome.tree_needs_rebuild = true;
                    }
                }
            }

            Action::ChartSetRange {
                view_id,
                from_ns,
                to_ns,
            } => {
                if self
                    .workspace
                    .layout
                    .views
                    .iter()
                    .any(|v| v.id == view_id && v.kind == "chart")
                {
                    outcome.chart_range = Some(ChartRangeAction::SetRange {
                        view_id,
                        from_ns,
                        to_ns,
                    });
                }
            }

            Action::ChartFollowLatest { view_id } => {
                if self
                    .workspace
                    .layout
                    .views
                    .iter()
                    .any(|v| v.id == view_id && v.kind == "chart")
                {
                    outcome.chart_range = Some(ChartRangeAction::FollowLatest { view_id });
                }
            }

            // Made by the window, which keeps the panic close.
            Action::Clx(_) => {}
        }
        outcome
    }

    fn default_workspace_path_for(&self, server: &str, user: &str) -> Option<PathBuf> {
        let base = self
            .workspace_base_dir
            .clone()
            .or_else(|| config_base_dir(&|k| std::env::var(k)))?;
        Some(
            base.join("tickbrew")
                .join("workspaces")
                .join(safe_path_segment(&normalize_server(server)))
                .join(safe_path_segment(user))
                .join("main.json"),
        )
    }

    pub fn apply_gateway_event(&mut self, event: GatewayEvent) -> bool {
        match event {
            GatewayEvent::Connected {
                server,
                user,
                accounts,
            } => {
                let same_owner = matches!(
                    &self.connection,
                    ConnectionState::Connected {
                        server: prev_server,
                        user: prev_user,
                    } if normalize_server(prev_server) == normalize_server(&server)
                        && prev_user == &user
                );
                let prev_selected = same_owner.then(|| self.selected_account.clone()).flatten();
                let was_healthy = same_owner && self.is_session_healthy();
                self.connect_form_error = None;
                self.reconnect_attempt = ReconnectAttempt::Idle;
                self.connect_form_from_reconnect_failure = false;
                self.session_token = self
                    .pending_connect_token
                    .take()
                    .or_else(|| self.last_connect_token.clone());
                self.connection = ConnectionState::Connected {
                    server: server.clone(),
                    user: user.clone(),
                };
                self.accounts = accounts;
                self.show_connect_form = false;
                self.symbol_search = None;
                self.pending_account_rebind = None;

                // Load the (server, user)'s default workspace file before picking the initial
                // account so link-group bindings in the loaded document decide the initial account.
                let owner_key = (normalize_server(&server), user.clone());
                let mut rebuilt = false;
                if self.explicit_workspace_path.is_none()
                    && self.loaded_workspace_owner.as_ref() != Some(&owner_key)
                {
                    self.previous_workspace_notice = None;
                    let mut tried_save = false;
                    if self.workspace_file.is_some()
                        && !self.save_blocked
                        && matches!(
                            self.workspace_status,
                            WorkspaceStatus::Dirty { .. } | WorkspaceStatus::SaveError(_)
                        )
                    {
                        tried_save = true;
                        self.save_workspace_now();
                    }
                    match &self.workspace_status {
                        WorkspaceStatus::SaveError(msg) | WorkspaceStatus::Conflict(msg) => {
                            self.previous_workspace_notice =
                                Some(format!("Previous workspace could not be saved: {msg}"));
                        }
                        WorkspaceStatus::ReadOnlyNewerSchema { schema, supported }
                            if tried_save =>
                        {
                            self.previous_workspace_notice = Some(format!(
                                "Previous workspace could not be saved (schema {schema} > {supported})"
                            ));
                        }
                        _ => {}
                    }

                    if let Some(path) = self.default_workspace_path_for(&server, &user) {
                        self.load_workspace_file(path, &user);
                    } else {
                        self.workspace = Workspace::first(&user, "main");
                        self.workspace_file = None;
                        self.moved_aside = None;
                        self.workspace_status = WorkspaceStatus::InMemory;
                        self.save_blocked = false;
                        self.workspace_generation = self.workspace_generation.wrapping_add(1);
                        self.active_tabs.clear();
                        self.sync_derived_from_workspace();
                    }
                    self.loaded_workspace_owner = Some(owner_key);
                    rebuilt = true;
                }

                let selected = prev_selected
                    .filter(|sel| !rebuilt && self.accounts.iter().any(|a| a.path == *sel))
                    .or_else(|| initial_selected_account(&self.workspace, &self.accounts));
                let keep_live_data = was_healthy
                    && !rebuilt
                    && selected.is_some()
                    && selected == self.live_data.account_path;
                self.selected_account = selected.clone();
                if !keep_live_data {
                    self.live_data = LiveData {
                        account_path: selected,
                        ..LiveData::default()
                    };
                    self.quote_flashes.clear();
                }
                rebuilt
            }
            GatewayEvent::ConnectFailed { server, cause } => {
                self.connect_form_error = None;
                self.pending_connect_token = None;
                if matches!(self.connection, ConnectionState::Connected { .. })
                    && matches!(self.reconnect_attempt, ReconnectAttempt::Connecting { .. })
                {
                    if self.is_session_healthy() {
                        self.reconnect_attempt = ReconnectAttempt::Idle;
                        self.connect_form_error = Some(cause);
                        self.connect_form_from_reconnect_failure = false;
                        self.show_connect_form = true;
                    } else {
                        self.reconnect_attempt = ReconnectAttempt::Failed { server, cause };
                        self.connect_form_from_reconnect_failure = true;
                        self.show_connect_form = true;
                    }
                    return false;
                }
                self.session_token = None;
                self.reconnect_attempt = ReconnectAttempt::Idle;
                self.connect_form_from_reconnect_failure = false;
                self.connection = ConnectionState::Failed { server, cause };
                self.accounts.clear();
                self.selected_account = None;
                self.live_data = LiveData::default();
                self.engine_view = None;
                self.dismissed_restart_loss = None;
                self.quote_flashes.clear();
                self.symbol_search = None;
                self.pending_account_rebind = None;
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
        if matches!(
            self.workspace_status,
            WorkspaceStatus::Dirty { .. } | WorkspaceStatus::SaveError(_)
        ) {
            self.save_workspace_now();
        }
    }
}

pub(crate) fn normalize_server(server: &str) -> String {
    server.trim().trim_end_matches('/').to_owned()
}

fn safe_path_segment(segment: &str) -> String {
    match segment {
        // The Gateway rejects empty user names (crates/tickbrew-gateway/src/config.rs:108).
        "" => return "default".to_owned(),
        "." => return "%2E".to_owned(),
        ".." => return "%2E%2E".to_owned(),
        _ => {}
    }
    let mut out = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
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
