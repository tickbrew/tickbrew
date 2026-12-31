use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use egui_tiles::Tree;

use crate::{
    clx::{Clx, ClxChange, Target},
    config::CliConfig,
    control::{Channel, ControlMark, ControlOptions, Host},
    gateway::GatewayWorker,
    layout::{
        activate_view_tab, active_tabs_from_tree, apply_active_tabs, arrangement_to_tree,
        pane_sizes_from_tree, stabilize_weights, tree_has_container_in_tabs,
        tree_to_arrangement_with_prev,
    },
    rules::{ViewBuildCounts, ViewCache, interval_ns, required_quote_instruments},
    state::{
        Action, AppState, Author, ChartRangeAction, ConnectRequest, ConnectionState, LiveData,
        WorkspaceStatus,
    },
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
    theme_applied: bool,
    initial_connect_sent: bool,
    pending_resize_commit: bool,
    user_dragging_or_resizing: bool,
    logic_frames_without_draw: u8,
    /// The frame before the present one ran its logic and was not drawn.
    undrawn: bool,
    /// The control channel, or why there is none; `None` without `--control`.
    control: Option<Result<Channel, String>>,
}

/// The window as the control channel sees it.
struct Window<'a> {
    app: &'a mut TickBrewApp,
    ctx: &'a egui::Context,
}

impl Host for Window<'_> {
    fn state(&self) -> &AppState {
        &self.app.state
    }

    fn charts(&self) -> &Charts {
        &self.app.charts
    }

    fn clx(&self) -> &Clx {
        &self.app.clx
    }

    fn user_dragging_or_resizing(&self) -> bool {
        self.app.user_dragging_or_resizing
    }

    fn context(&self) -> Option<&egui::Context> {
        Some(self.ctx)
    }

    fn window_reported_hidden(&self) -> bool {
        self.ctx.input(|i| {
            i.viewport().minimized == Some(true) || i.viewport().visible() == Some(false)
        })
    }

    fn window_undrawn(&self) -> bool {
        self.app.undrawn
    }

    fn person_acts(&self) -> bool {
        self.ctx.input(|i| {
            i.events.iter().any(|event| {
                matches!(
                    event,
                    egui::Event::PointerButton { .. }
                        | egui::Event::Key { pressed: true, .. }
                        | egui::Event::AccessKitActionRequest(_)
                )
            })
        })
    }

    fn apply(&mut self, action: Action, author: &Author) -> bool {
        let before = self.app.views_key();
        let applied = self.app.apply_action(action, author, Some(self.ctx));
        // The next request of this frame sees what this one changed.
        if self.app.views_key() != before {
            self.app.bring_views_up_to_date();
        }
        applied
    }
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
        let mut tree = build_tree_from_state(&state);
        apply_active_tabs(&mut tree, &state.active_tabs);
        Self {
            state,
            theme,
            tree,
            charts: Charts::default(),
            clx: Clx::default(),
            view_cache: ViewCache::default(),
            worker: None,
            theme_applied: false,
            initial_connect_sent: false,
            pending_resize_commit: false,
            user_dragging_or_resizing: false,
            logic_frames_without_draw: 0,
            undrawn: false,
            control: None,
        }
    }

    /// Opens the control channel (`--control`). `wake` asks for another frame, from any thread. The client goes on
    /// without the channel when it cannot be made: the window says why, and so does the error.
    pub fn start_control(
        &mut self,
        options: ControlOptions,
        wake: Arc<dyn Fn() + Send + Sync>,
    ) -> Result<(), String> {
        self.control = None;
        let started = Channel::start(options, wake);
        let outcome = started.as_ref().map(|_| ()).map_err(Clone::clone);
        self.control = Some(started);
        outcome
    }

    fn channel(&self) -> Option<&Channel> {
        self.control.as_ref().and_then(|c| c.as_ref().ok())
    }

    /// What the top bar shows of the channel.
    pub fn control_mark(&self) -> Option<ControlMark> {
        self.control.as_ref().map(|control| match control {
            Ok(channel) => channel.mark(),
            Err(cause) => ControlMark::Unavailable {
                cause: cause.clone(),
            },
        })
    }

    /// The socket, while the channel is open.
    pub fn control_socket(&self) -> Option<&std::path::Path> {
        self.channel().map(Channel::socket_path)
    }

    /// Whether this run lets an agent confirm the panic close (`--control-clx`).
    pub fn control_clx(&self) -> bool {
        self.channel().is_some_and(Channel::clx_allowed)
    }

    /// Waits, at most `limit`, until every line of the record that was queued is written.
    pub fn flush_control_record(&self, limit: Duration) -> bool {
        self.channel().is_none_or(|channel| channel.flush(limit))
    }

    /// Requests of agents that wait for the next frame.
    pub fn control_queued(&self) -> usize {
        self.channel().map_or(0, Channel::queued)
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
        let _ = self.apply_action(action, &Author::User, None);
    }

    fn apply_action(
        &mut self,
        action: Action,
        author: &Author,
        ctx: Option<&egui::Context>,
    ) -> bool {
        if let Action::Clx(change) = action {
            return self.apply_clx(change, author);
        }
        let now = Instant::now();
        let outcome = self.state.dispatch_as(action, author, now);
        if outcome.feeds_reset {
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
            self.charts.retain(&self.state.workspace.layout.views);
        } else if let Some(view_id) = outcome.focus_view.as_deref() {
            activate_view_tab(&mut self.tree, view_id);
        }
        let mut applied = true;
        if let Some(chart_range) = outcome.chart_range {
            self.charts.sync_from_state(&self.state, &self.theme);
            applied = match chart_range {
                ChartRangeAction::SetRange {
                    view_id,
                    from_ns,
                    to_ns,
                } => self.charts.set_range(&self.state, &view_id, from_ns, to_ns),
                ChartRangeAction::FollowLatest { view_id } => {
                    self.charts.follow_latest(&self.state, &view_id)
                }
            };
        }
        if let Some(req) = outcome.connect_request {
            self.start_connect(req, ctx);
        }
        applied
    }

    fn apply_clx(&mut self, change: ClxChange, author: &Author) -> bool {
        // Asked before the change: a person's `Start` takes the attempt of an agent.
        let answers_own = matches!(change, ClxChange::Confirm | ClxChange::Cancel)
            && *author == Author::User
            && *self.clx.author() == Author::User;
        let made = self
            .clx
            .change(change, author, &self.state, self.worker.as_ref());
        if made && answers_own {
            self.state.agent_selection_seen();
        }
        made
    }

    /// What, when it changes, changes what the views show.
    fn views_key(&self) -> (u64, u64, Option<String>, String) {
        (
            self.state.workspace_generation,
            self.state.workspace.revision,
            self.state.selected_account.clone(),
            self.state.interval.clone(),
        )
    }

    /// The feeds and the charts, up to date with the state.
    fn bring_views_up_to_date(&mut self) {
        if self.worker.is_some() {
            self.sync_and_snapshot_feeds(Instant::now());
        }
        self.charts.sync_from_state(&self.state, &self.theme);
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
        let mut next = build_tree_from_state(&self.state);
        apply_active_tabs(&mut next, &self.state.active_tabs);
        if let Some(view_id) = focus_view {
            activate_view_tab(&mut next, view_id);
        }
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
            self.state.engine_view = None;
            return;
        }

        let Some(worker) = self.worker.as_mut() else {
            self.state.note_stream_health();
            self.state.apply_pending_rebind_if_ready(now);
            return;
        };

        worker.sync_engine_feed();
        self.state.engine_view = worker.snapshot_engine();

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
                &Author::User,
                None,
            );
        }
        if needs_rebuild {
            self.rebuild_tree(None);
        }
    }

    /// One whole frame: [`Self::run_logic`] and then the drawing, as `eframe` calls them one after the other.
    pub fn render_ui(&mut self, ui: &mut egui::Ui) {
        let ctx = ui.ctx().clone();
        self.run_logic(&ctx);
        self.draw_ui(ui);
    }

    /// The work of a frame that draws nothing: what arrived from the Gateway and from agents, the feeds, the answers
    /// of the panic close and the automatic save. `eframe` calls it before the drawing, and alone while the window is
    /// hidden.
    pub fn run_logic(&mut self, ctx: &egui::Context) {
        if !self.initial_connect_sent {
            self.initial_connect_sent = true;
            if let Some((server, token)) = self.state.initial_connect_credentials()
                && self.worker.is_some()
            {
                self.apply_action(
                    Action::SubmitConnect { server, token },
                    &Author::User,
                    Some(ctx),
                );
            }
        }

        // Expire an active drag/resize guard when the window is minimized or a logic pass ran
        // without a following draw pass; never expire for lack of focus alone, because a visible
        // unfocused window can still be in a drag. A resize that no drawn frame is going to commit
        // is committed now, before the queue can rebuild the tree and lose it.
        let minimized = ctx.input(|i| i.viewport().minimized == Some(true));
        if minimized || self.logic_frames_without_draw >= 1 {
            self.user_dragging_or_resizing = false;
            if std::mem::take(&mut self.pending_resize_commit) {
                self.sync_tree_to_workspace(None);
            }
        }
        self.undrawn = self.logic_frames_without_draw >= 1;
        self.logic_frames_without_draw = self.logic_frames_without_draw.saturating_add(1);

        self.drain_gateway_events();
        self.sync_and_snapshot_feeds(Instant::now());
        self.charts.sync_from_state(&self.state, &self.theme);
        self.clx.poll(&self.state, self.worker.as_ref());
        // The queue after them, on a window that is up to date; the save and the watches after it.
        if self.serve_control(ctx) {
            self.bring_views_up_to_date();
            ctx.request_repaint();
        }

        let now = Instant::now();
        self.state.poll_autosave(now);
        if let WorkspaceStatus::Dirty { since } = self.state.workspace_status {
            let remaining = self
                .state
                .save_debounce
                .saturating_sub(now.duration_since(since));
            ctx.request_repaint_after(remaining);
        }

        if let Some(Ok(channel)) = self.control.as_mut() {
            channel.publish(&self.state, &self.charts, &self.clx);
        }
    }

    /// Serves the queue of the channel; says whether another frame is needed.
    fn serve_control(&mut self, ctx: &egui::Context) -> bool {
        // Taken out, so that the channel can act on the window it belongs to.
        let Some(mut control) = self.control.take() else {
            return false;
        };
        let more = match &mut control {
            Ok(channel) => channel.serve(&mut Window { app: self, ctx }),
            Err(_) => false,
        };
        self.control = Some(control);
        more
    }

    fn draw_ui(&mut self, ui: &mut egui::Ui) {
        let ctx = ui.ctx().clone();
        self.logic_frames_without_draw = 0;
        if !self.theme_applied {
            self.theme.apply_to_egui(&ctx);
            self.theme_applied = true;
        }
        self.clx.guard_close(&ctx);

        let now_secs = ctx.input(|i| i.time);
        if let Some(quotes) = self.state.active_quotes().cloned()
            && self.state.quote_flashes.update(&quotes, now_secs)
        {
            ctx.request_repaint_after(Duration::from_millis(33));
        }

        let mut actions = Vec::new();
        let mark = self.control_mark();
        let clx_slot = ui::top_bar::show(ui, &self.state, &self.theme, mark.as_ref(), &mut actions);
        ui::top_bar::show_restart_notice(ui, &self.state, &self.theme, &mut actions);
        ui::status_bar::show(ui, &self.state, &self.theme, &mut actions);
        let prev_tree_tabs = active_tabs_from_tree(&self.tree);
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
        // As drawn: an action of this frame may close the form that its picture still has.
        let connect_form = self.state.show_connect_form;
        ui::connect::show(ui, &mut self.state, &self.theme, &mut actions);
        // Last, so that it stays on top of everything that covers the window.
        if let Some(slot) = clx_slot {
            let target = Target::current(&self.state, self.worker.as_ref());
            ui::clx::show(
                ui,
                &mut self.clx,
                &self.state,
                target,
                &self.theme,
                slot,
                &mut actions,
            );
        }

        if tile_outcome.tile_resized {
            self.pending_resize_commit = true;
        }

        let pointer_down = ctx.input(|i| i.pointer.any_down());
        let commit = tile_outcome.tile_dropped || (self.pending_resize_commit && !pointer_down);
        if commit {
            self.pending_resize_commit = false;
            self.sync_tree_to_workspace(tile_outcome.dropped_view.as_deref());
        }

        // Any tab activation inside egui_tiles (click, Ctrl+Tab, drag-hover) goes through Action
        // so state.active_tabs and self.tree never disagree.
        let after_tree_tabs = active_tabs_from_tree(&self.tree);
        let tile_dragging = self.tree.dragged_id(&ctx).is_some() && !tile_outcome.tile_dropped;
        if tile_outcome.tab_selected || after_tree_tabs != prev_tree_tabs {
            for view_id in &after_tree_tabs {
                if !self.state.active_tabs.contains(view_id)
                    && !actions
                        .iter()
                        .any(|a| matches!(a, Action::FocusView { view_id: id } if id == view_id))
                {
                    if tile_dragging {
                        actions.push(Action::ActivateTab {
                            view_id: view_id.clone(),
                        });
                    } else {
                        actions.push(Action::FocusView {
                            view_id: view_id.clone(),
                        });
                    }
                }
            }
            apply_active_tabs(&mut self.tree, &self.state.active_tabs);
        }

        self.user_dragging_or_resizing = tile_dragging || self.pending_resize_commit;

        if let Some(Ok(channel)) = self.control.as_mut() {
            channel.drawn(&ctx, connect_form);
        }

        // What a person changes here is after `run_logic`: another frame tells the watches.
        if (!actions.is_empty() || commit) && self.channel().is_some_and(Channel::has_watches) {
            ctx.request_repaint();
        }
        for action in actions {
            self.apply_action(action, &Author::User, Some(&ctx));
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
    fn logic(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.run_logic(ctx);
    }

    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        self.draw_ui(ui);
    }

    fn on_exit(&mut self, _gl: Option<&eframe::glow::Context>) {
        // Closes the channel and removes its socket.
        self.control = None;
        self.state.save_on_exit();
        self.clx.wait_before_exit();
    }
}
