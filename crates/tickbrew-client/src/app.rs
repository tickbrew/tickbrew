use std::{
    sync::{Arc, mpsc},
    time::{Duration, Instant},
};

use egui_tiles::Tree;
use tickbrew_client_core::StartEngineOutcome;

use crate::{
    clx::Clx,
    config::CliConfig,
    gateway::GatewayWorker,
    layout::{
        arrangement_to_tree, capture_active_views, pane_sizes_from_tree, restore_active_views,
        stabilize_weights, tree_has_container_in_tabs, tree_to_arrangement_with_prev,
    },
    rules::{ViewBuildCounts, ViewCache, interval_ns, required_quote_instruments},
    state::{Action, AppState, ConnectRequest, ConnectionState, LiveData, WorkspaceStatus},
    theme::Theme,
    ui::{self, chart::Charts},
};

pub struct TickBrewApp {
    state: AppState,
    theme: Theme,
    tree: Tree<String>,
    charts: Charts,
    clx: Clx,
    view_cache: ViewCache,
    worker: Option<GatewayWorker>,
    engine_start_attempt: u64,
    engine_start_tx: mpsc::Sender<(u64, StartEngineOutcome)>,
    engine_start_rx: mpsc::Receiver<(u64, StartEngineOutcome)>,
    theme_applied: bool,
    initial_connect_sent: bool,
    pending_resize_commit: bool,
}

impl TickBrewApp {
    pub fn new(config: CliConfig) -> Self {
        let state = AppState::new(config);
        let worker = GatewayWorker::new().ok();
        let mut app = Self::with_state(state);
        app.worker = worker;
        app
    }

    pub fn with_state(state: AppState) -> Self {
        let theme = Theme::for_mode(state.theme_mode);
        let tree = build_tree_from_state(&state);
        let (engine_start_tx, engine_start_rx) = mpsc::channel();
        Self {
            state,
            theme,
            tree,
            charts: Charts::default(),
            clx: Clx::default(),
            view_cache: ViewCache::default(),
            worker: None,
            engine_start_attempt: 0,
            engine_start_tx,
            engine_start_rx,
            theme_applied: false,
            initial_connect_sent: false,
            pending_resize_commit: false,
        }
    }

    pub fn state(&self) -> &AppState {
        &self.state
    }

    pub fn state_mut(&mut self) -> &mut AppState {
        &mut self.state
    }

    pub fn theme(&self) -> &Theme {
        &self.theme
    }

    pub fn tree(&self) -> &Tree<String> {
        &self.tree
    }

    pub fn charts(&self) -> &Charts {
        &self.charts
    }

    pub fn clx_mut(&mut self) -> &mut Clx {
        &mut self.clx
    }

    pub fn view_build_counts(&self) -> ViewBuildCounts {
        self.view_cache.counts()
    }

    pub fn dispatch(&mut self, action: Action) {
        self.apply_action(action, None);
    }

    fn apply_action(&mut self, action: Action, ctx: Option<&egui::Context>) {
        let now = Instant::now();
        let outcome = self.state.dispatch(action, now);
        if outcome.feeds_reset {
            self.engine_start_attempt = self.engine_start_attempt.wrapping_add(1);
            if let Some(worker) = self.worker.as_mut() {
                worker.drop_all_feeds();
            }
        } else if outcome.account_feeds_reset
            && let Some(worker) = self.worker.as_mut()
        {
            worker.drop_account_feeds();
        }
        if outcome.theme_changed {
            self.theme = Theme::for_mode(self.state.theme_mode);
            self.theme_applied = false;
            if let Some(ctx) = ctx {
                self.theme.apply_to_egui(ctx);
                self.theme_applied = true;
            }
        }
        if outcome.tree_needs_rebuild {
            self.rebuild_tree(outcome.focus_view.as_deref());
        }
        if let Some(req) = outcome.connect_request {
            self.start_connect(req, ctx);
        }
        if outcome.start_engine {
            self.dispatch_start_engine();
        }
    }

    fn dispatch_start_engine(&mut self) {
        self.engine_start_attempt = self.engine_start_attempt.wrapping_add(1);
        let attempt = self.engine_start_attempt;
        let tx = self.engine_start_tx.clone();
        let sent = self.worker.as_ref().is_some_and(|worker| {
            worker.detached(move |client| async move {
                let outcome = client.start_engine().await;
                let _ = tx.send((attempt, outcome));
            })
        });
        if !sent && self.worker.is_some() {
            let _ = self.engine_start_tx.send((
                attempt,
                StartEngineOutcome::Unknown {
                    cause: "not connected to a Gateway".to_owned(),
                },
            ));
        }
    }

    fn poll_engine_start(&mut self) {
        while let Ok((attempt, outcome)) = self.engine_start_rx.try_recv() {
            if attempt == self.engine_start_attempt {
                self.state.apply_engine_start_outcome(outcome);
            }
        }
    }

    fn start_connect(&mut self, req: ConnectRequest, ctx: Option<&egui::Context>) {
        let Some(worker) = self.worker.as_mut() else {
            return;
        };
        let repaint: Arc<dyn Fn() + Send + Sync> = match ctx.cloned() {
            Some(ctx) => Arc::new(move || ctx.request_repaint()),
            None => Arc::new(|| {}),
        };
        worker.connect(req.server, req.token, req.preserve_session, repaint);
    }

    fn rebuild_tree(&mut self, focus_view: Option<&str>) {
        let prev_active = capture_active_views(&self.tree);
        let mut next = build_tree_from_state(&self.state);
        restore_active_views(&mut next, &prev_active, focus_view);
        self.tree = next;
    }

    fn drain_gateway_events(&mut self) {
        let current_session = match &self.state.connection {
            ConnectionState::Connected { server, user } => Some((server.as_str(), user.as_str())),
            _ => None,
        };
        let events = match self.worker.as_mut() {
            Some(worker) => worker.drain_events(current_session),
            None => Vec::new(),
        };
        for event in events {
            if self.state.apply_gateway_event(event) {
                self.rebuild_tree(None);
            }
        }
    }

    fn sync_and_snapshot_feeds(&mut self, now: Instant) {
        if !matches!(self.state.connection, ConnectionState::Connected { .. }) {
            if let Some(worker) = self.worker.as_mut() {
                worker.drop_all_feeds();
            }
            self.state.live_data = LiveData::default();
            self.state.sync_engine_view(None);
            return;
        }

        let Some(worker) = self.worker.as_mut() else {
            self.state.note_stream_health();
            self.state.apply_pending_rebind_if_ready(now);
            return;
        };

        worker.sync_engine_feed();
        self.state.sync_engine_view(worker.snapshot_engine());

        let selected = self.state.selected_account.clone();
        worker.sync_account_feed(selected.as_deref());

        let Some(account) = selected else {
            worker.drop_account_feeds();
            self.state.live_data = LiveData::default();
            return;
        };

        // Read AccountFeed::view() once for this frame.
        let account_view = worker.snapshot_account(&account);
        let account = if let Some(view) = account_view.as_ref()
            && view.account != account
        {
            let new_account = view.account.clone();
            worker.follow_account_rename(&account, &new_account);
            self.state
                .follow_account_rename(&account, &new_account, now);
            new_account
        } else {
            account
        };
        self.state.live_data.account_path = Some(account.clone());
        self.state.live_data.account_view = account_view;
        self.state.note_stream_health();

        // Apply any pending account-switch rebinding once the new account's instruments arrive.
        self.state.apply_pending_rebind_if_ready(now);

        let instruments = self
            .state
            .active_account_view()
            .map(|v| v.instruments.items.as_slice())
            .unwrap_or(&[]);
        let needed_quotes =
            required_quote_instruments(&self.state.workspace, Some(&account), instruments);
        worker.sync_quote_feeds(&needed_quotes);
        if self.state.is_engine_down() {
            worker.mark_quote_gaps(&account);
        }

        // Read each QuoteFeed::view() once for this frame.
        self.state.live_data.quotes = worker.snapshot_quotes(&account);
        let interval = interval_ns(&self.state.interval);
        self.state.live_data.bars = self
            .state
            .workspace
            .layout
            .views
            .iter()
            .filter(|view| view.kind == "chart")
            .filter_map(|view| self.state.instrument_of_active_account(&view.id))
            .filter_map(|instrument| {
                let bars = worker.snapshot_bars(&account, instrument, interval)?;
                Some((instrument.to_owned(), bars))
            })
            .collect();
    }

    fn sync_tree_to_workspace(&mut self, dragged_view: Option<&str>) {
        let Some(window) = self.state.workspace.layout.windows.first() else {
            return;
        };
        let needs_rebuild = tree_has_container_in_tabs(&self.tree);
        let mut candidate =
            tree_to_arrangement_with_prev(&self.tree, Some(&window.arrangement), dragged_view);
        if stabilize_weights(&window.arrangement, &mut candidate) {
            self.apply_action(
                Action::ApplyArrangement {
                    arrangement: candidate,
                },
                None,
            );
        }
        if needs_rebuild {
            self.rebuild_tree(None);
        }
    }

    pub fn render_ui(&mut self, ui: &mut egui::Ui) {
        let ctx = ui.ctx().clone();
        if !self.theme_applied {
            self.theme.apply_to_egui(&ctx);
            self.theme_applied = true;
        }

        if !self.initial_connect_sent {
            self.initial_connect_sent = true;
            if let Some((server, token)) = self.state.initial_connect_credentials()
                && self.worker.is_some()
            {
                self.apply_action(Action::SubmitConnect { server, token }, Some(&ctx));
            }
        }

        self.drain_gateway_events();
        self.poll_engine_start();
        let now = Instant::now();
        self.sync_and_snapshot_feeds(now);
        self.clx.poll(&self.state, self.worker.as_ref());
        self.clx.guard_close(&ctx);

        let now_secs = ctx.input(|i| i.time);
        if let Some(quotes) = self.state.active_quotes().cloned()
            && self.state.quote_flashes.update(&quotes, now_secs)
        {
            ctx.request_repaint_after(Duration::from_millis(33));
        }

        self.state.poll_autosave(now);
        if let WorkspaceStatus::Dirty { since } = self.state.workspace_status {
            let remaining = self
                .state
                .save_debounce
                .saturating_sub(now.duration_since(since));
            ctx.request_repaint_after(remaining);
        }

        let mut actions = Vec::new();
        let clx_slot = ui::top_bar::show(ui, &self.state, &self.theme, &mut actions);
        ui::top_bar::show_restart_notice(ui, &self.state, &self.theme, &mut actions);
        ui::status_bar::show(ui, &self.state, &self.theme, &mut actions);
        let tile_outcome = ui::modules::show(
            ui,
            &mut self.tree,
            &self.state,
            &self.theme,
            now_secs,
            &mut self.charts,
            &mut self.view_cache,
            &mut actions,
        );
        self.charts.retain(&self.state.workspace.layout.views);
        self.state.set_pane_sizes(pane_sizes_from_tree(&self.tree));
        ui::search::show(
            ui,
            &mut self.state,
            &self.theme,
            &mut self.view_cache,
            &mut actions,
        );
        ui::connect::show(ui, &mut self.state, &self.theme, &mut actions);
        // Last, so that it stays on top of everything that covers the window.
        if let Some(slot) = clx_slot {
            ui::clx::show(
                ui,
                &mut self.clx,
                &self.state,
                self.worker.as_ref(),
                &self.theme,
                slot,
                &mut actions,
            );
        }

        if tile_outcome.tile_resized {
            self.pending_resize_commit = true;
        }

        let pointer_down = ctx.input(|i| i.pointer.any_down());
        if tile_outcome.tile_dropped || (self.pending_resize_commit && !pointer_down) {
            self.pending_resize_commit = false;
            self.sync_tree_to_workspace(tile_outcome.dropped_view.as_deref());
        }

        for action in actions {
            self.apply_action(action, Some(&ctx));
        }
    }
}

fn build_tree_from_state(state: &AppState) -> Tree<String> {
    state
        .workspace
        .layout
        .windows
        .first()
        .map(|w| arrangement_to_tree(&w.arrangement))
        .unwrap_or_else(|| Tree::empty(egui::Id::unique(crate::layout::TREE_ID)))
}

impl eframe::App for TickBrewApp {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        self.render_ui(ui);
    }

    fn on_exit(&mut self, _gl: Option<&eframe::glow::Context>) {
        self.state.save_on_exit();
        self.clx.wait_before_exit();
    }
}
