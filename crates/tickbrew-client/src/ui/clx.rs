//! The panic close button, its confirmation, its result panel and the question before closing the window.

use std::time::Duration;

use egui::{
    Align, Align2, Area, Button, Event, FontId, Frame, Id, Key, Layout, Margin, Modal, Modifiers,
    Order, PointerButton, Rect, Response, RichText, Role, ScrollArea, Sense, Stroke, StrokeKind,
    Ui, UiBuilder, WidgetInfo, pos2, text::LayoutJob, vec2,
};
use tickbrew_client_core::{
    Authority, CloseResult, ClxSettings, PanicCloseOutcome, PanicCloseReport, StreamStatus,
};

use crate::{
    clx::{Clx, ClxChange, Finished, Phase, Target, Verdict, explanation, unknown_command_id},
    rules::{account_parts_from_path, open_positions_count, working_orders_count},
    state::{Action, AppState, Author, ConnectionState},
    theme::Theme,
    ui::paint_close_icon,
};

/// Draws the panic close. What a person asks of it here goes to `actions`, and is applied by the window through the
/// function an agent's request goes through.
pub fn show(
    ui: &mut Ui,
    clx: &mut Clx,
    state: &AppState,
    target: Option<Target>,
    theme: &Theme,
    slot: Rect,
    actions: &mut Vec<Action>,
) {
    let ctx = ui.ctx().clone();
    if let Some(finished) = clx.finished()
        && result_panel(&ctx, finished, state, theme)
    {
        actions.push(Action::Clx(ClxChange::Dismiss));
    }
    if button(&ctx, clx, target, theme, slot) {
        // Nothing stays open over the account while it is being closed.
        actions.push(Action::CloseSymbolSearch);
        actions.push(Action::CloseConnectForm);
        actions.push(Action::Clx(ClxChange::Start));
        ctx.request_repaint();
    }
    if let Phase::Confirming { target, settings } = clx.phase() {
        match confirmation(&ctx, clx, target, *settings, state, theme) {
            Some(true) => actions.push(Action::Clx(ClxChange::Confirm)),
            Some(false) => actions.push(Action::Clx(ClxChange::Cancel)),
            None => {}
        }
    }
    if clx.asking_close()
        && let Phase::Running { target, .. } = clx.phase()
    {
        match close_question(&ctx, target, theme) {
            Some(true) => clx.close_anyway(&ctx),
            Some(false) => clx.keep_open(),
            None => {}
        }
    }
}

/// The button, over the place the top bar keeps for it and above whatever covers the window.
fn button(
    ctx: &egui::Context,
    clx: &Clx,
    current: Option<Target>,
    theme: &Theme,
    slot: Rect,
) -> bool {
    // A person always wins: over an agent's attempt that is not sent, the button is the idle one.
    let replaceable = clx.replaceable();
    // Above the dialog of an agent's confirmation, which covers the rest of the window.
    let order = if replaceable && matches!(clx.phase(), Phase::Confirming { .. }) {
        Order::Tooltip
    } else {
        Order::Foreground
    };
    let phase = if replaceable {
        &Phase::Idle
    } else {
        clx.phase()
    };
    let (title, text, hint) = match phase {
        Phase::Idle => match &current {
            Some(target) => (
                Some(target.title.clone()),
                "CLX".to_owned(),
                format!(
                    "Panic close {}: cancel working orders, then close open positions",
                    target.title
                ),
            ),
            None => (
                None,
                "CLX".to_owned(),
                "Panic close needs a connected account: connect to a Gateway and select one"
                    .to_owned(),
            ),
        },
        Phase::Reading(target) => (
            Some(target.title.clone()),
            "Reading...".to_owned(),
            format!("Reading the settings of {}", target.title),
        ),
        Phase::Confirming { target, .. } => (
            Some(target.title.clone()),
            "CLX".to_owned(),
            format!("Confirm or cancel the panic close of {}", target.title),
        ),
        Phase::Running { target, started } => {
            ctx.request_repaint_after(Duration::from_millis(200));
            (
                Some(target.title.clone()),
                format!("Closing... {}s", started.elapsed().as_secs()),
                format!("The panic close of {} is running", target.title),
            )
        }
    };
    let enabled = matches!(phase, Phase::Idle) && current.is_some();
    let busy = !matches!(phase, Phase::Idle);
    let name = match title {
        Some(title) => format!("Panic close {title}"),
        None => "Panic close".to_owned(),
    };
    Area::new(Id::unique("tickbrew_clx_button"))
        .order(order)
        .fixed_pos(slot.min)
        .constrain(false)
        .fade_in(false)
        .show(ctx, |ui| {
            if !enabled {
                ui.disable();
                // The colors below say it; egui's fading would make the button hard to find.
                ui.set_opacity(1.0);
            }
            let (rect, response) = ui.allocate_exact_size(slot.size(), Sense::click());
            response.widget_info(|| WidgetInfo::labeled(Role::Button, enabled, &name));
            ui.ctx().accesskit_node_builder(response.id, |node| {
                node.set_value(text.as_str());
            });

            // Filled whenever there is an account to act on; an outline, still in the danger color, without one.
            let color = if enabled || busy {
                ui.painter()
                    .rect_filled(rect, theme.corner_radius_md(), theme.colors.down);
                theme.colors.on_accent
            } else {
                ui.painter().rect_stroke(
                    rect,
                    theme.corner_radius_md(),
                    Stroke::new(theme.sizes.border_width, theme.colors.down),
                    StrokeKind::Inside,
                );
                theme.colors.down
            };
            if enabled && (response.hovered() || response.has_focus()) {
                ui.painter().rect_stroke(
                    rect,
                    theme.corner_radius_md(),
                    Stroke::new(theme.sizes.border_width * 2.0, theme.colors.text),
                    StrokeKind::Inside,
                );
            }
            let font = if matches!(phase, Phase::Idle | Phase::Confirming { .. }) {
                theme.heading_font()
            } else {
                theme.small_font()
            };
            ui.painter()
                .text(rect.center(), Align2::CENTER_CENTER, &text, font, color);

            let response = response.on_hover_text(&hint).on_disabled_hover_text(&hint);
            // The later clicks of a double or triple click are not more panic closes, and a held key cannot repeat one
            // either even if the request finished before the button was drawn disabled and kept focus.
            let again = response.double_clicked() || response.triple_clicked();
            fresh_click(&response) && !again && enabled
        })
        .inner
}

/// A click of the pointer, an AccessKit click, or a first press (`repeat: false`) of Enter or Space.
///
/// `Response::clicked` also fires on key repeats of Enter or Space while a widget has focus; ignoring repeats keeps a
/// held key from sending a second panic close or confirming or canceling a dialog by repeat.
fn fresh_click(response: &Response) -> bool {
    if !response.clicked() {
        return false;
    }
    if response.clicked_by(PointerButton::Primary) {
        return true;
    }
    response.ctx.input(|i| {
        i.has_accesskit_action_request(response.id, egui::accesskit::Action::Click)
            || i.events.iter().any(|event| {
                matches!(
                    event,
                    Event::Key {
                        key: Key::Enter | Key::Space,
                        pressed: true,
                        repeat: false,
                        ..
                    }
                )
            })
    })
}

fn dialog(id: &'static str, theme: &Theme) -> Modal {
    Modal::new(Id::unique(id))
        .backdrop_color(theme.colors.scrim)
        .frame(dialog_frame(theme))
}

fn dialog_frame(theme: &Theme) -> Frame {
    Frame::NONE
        .fill(theme.colors.panel)
        .stroke(theme.border_stroke())
        .corner_radius(theme.corner_radius_lg())
        .inner_margin(Margin::same(theme.spacing.xl as i8))
}

/// A dialog that appears on its own. It looks and takes the clicks as [`dialog`] does, but it is not modal for egui:
/// a modal takes the keyboard focus from what is behind it, here from where the person is typing.
fn unasked_dialog<T>(
    ctx: &egui::Context,
    id: &'static str,
    theme: &Theme,
    content: impl FnOnce(&mut Ui) -> T,
) -> T {
    Modal::default_area(Id::unique(id))
        .show(ctx, |ui| {
            let behind = ui.ctx().content_rect();
            let sense = Sense::CLICK | Sense::DRAG;
            let mut backdrop = ui.new_child(UiBuilder::new().sense(sense).max_rect(behind));
            backdrop.set_min_size(behind.size());
            ui.painter().rect_filled(behind, 0.0, theme.colors.scrim);
            backdrop.response();
            ui.scope_builder(UiBuilder::new().sense(sense), |ui| {
                dialog_frame(theme).show(ui, content).inner
            })
            .inner
        })
        .inner
}

/// How long the button that sends is inert on a confirmation that an agent opened. It appears without a gesture of the
/// person, perhaps under a click that was on its way to something else.
const AGENT_CONFIRM_DELAY: Duration = Duration::from_millis(500);

/// When a question that nobody here asked for was first drawn, and whether the pointer was pressed before it took
/// clicks and is not released yet.
#[derive(Clone, Copy)]
struct Appeared {
    at: f64,
    early_press: bool,
}

/// For the button that sends such a `question`: whether it is enabled, and whether it takes what is done to it now.
fn appeared(ui: &Ui, question: u64) -> (bool, bool) {
    let id = ui.scope_id().with(("appeared", question));
    let (now, down, pressed) =
        ui.input(|i| (i.time, i.pointer.any_down(), i.pointer.any_pressed()));
    let mut seen = ui.data(|d| d.get_temp(id)).unwrap_or(Appeared {
        at: now,
        early_press: false,
    });
    let wait = AGENT_CONFIRM_DELAY.as_secs_f64() - (now - seen.at);
    let enabled = wait <= 0.0;
    if !enabled {
        seen.early_press |= down || pressed;
        ui.ctx()
            .request_repaint_after(Duration::from_secs_f64(wait));
    }
    let takes = enabled && !seen.early_press;
    seen.early_press &= down;
    ui.data_mut(|d| d.insert_temp(id, seen));
    (enabled, takes)
}

/// A dialog's two buttons. `Some(true)` for the one that acts, `Some(false)` for the safe one or Esc. `question` tells
/// one question from the next, so that the focus of one is never left on the next.
///
/// A question that the person asked for has the focus on the safe button. One that appears on its own (`unasked`)
/// takes the focus from nowhere, and its button that acts waits [`AGENT_CONFIRM_DELAY`].
fn choice(
    ui: &mut Ui,
    theme: &Theme,
    safe: &str,
    danger: &str,
    question: u64,
    unasked: bool,
) -> Option<bool> {
    let mut answer = None;
    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
        let size = vec2(0.0, theme.sizes.input_height);
        let (enabled, takes) = if unasked {
            appeared(ui, question)
        } else {
            (true, true)
        };
        let acts = ui.add_enabled(
            enabled,
            Button::new(
                RichText::new(danger)
                    .font(theme.text_font())
                    .color(theme.colors.on_accent),
            )
            .fill(theme.colors.down)
            .stroke(Stroke::NONE)
            .corner_radius(theme.corner_radius_md())
            .min_size(size),
        );
        let keeps = ui.add(
            Button::new(RichText::new(safe).font(theme.text_font()))
                .fill(theme.colors.raised)
                .corner_radius(theme.corner_radius_md())
                .min_size(vec2(theme.sizes.panic_slot_width, size.y)),
        );
        // Focus once, when the dialog appears; Tab moves it from there.
        let focused = ui.scope_id().with(("focused", question));
        if !unasked
            && !ui
                .data(|d| d.get_temp::<u64>(focused))
                .is_some_and(|frame| frame + 1 >= ui.ctx().cumulative_frame_nr())
        {
            keeps.request_focus();
        }
        let frame = ui.ctx().cumulative_frame_nr();
        ui.data_mut(|d| d.insert_temp(focused, frame));
        for response in [&keeps, &acts] {
            if response.has_focus() {
                focus_ring(ui, response, theme);
            }
        }
        if fresh_click(&acts) && takes {
            answer = Some(true);
        }
        if fresh_click(&keeps) {
            answer = Some(false);
        }
    });
    if ui.input_mut(|i| i.consume_key(Modifiers::NONE, Key::Escape)) {
        answer = Some(false);
    }
    answer
}

fn focus_ring(ui: &Ui, response: &Response, theme: &Theme) {
    ui.painter().rect_stroke(
        response.rect.expand(theme.sizes.border_width * 2.0),
        theme.corner_radius_lg(),
        Stroke::new(theme.sizes.border_width * 2.0, theme.colors.accent),
        StrokeKind::Outside,
    );
}

fn heading(ui: &mut Ui, theme: &Theme, text: String) {
    ui.label(
        RichText::new(text)
            .font(theme.heading_font())
            .color(theme.colors.text),
    );
}

fn line(ui: &mut Ui, theme: &Theme, text: impl Into<String>) {
    ui.label(
        RichText::new(text)
            .font(theme.text_font())
            .color(theme.colors.text),
    );
}

fn note(ui: &mut Ui, theme: &Theme, text: impl Into<String>) {
    ui.label(
        RichText::new(text)
            .font(theme.text_font())
            .color(theme.colors.dim_text),
    );
}

fn confirmation(
    ctx: &egui::Context,
    clx: &Clx,
    target: &Target,
    settings: ClxSettings,
    state: &AppState,
    theme: &Theme,
) -> Option<bool> {
    // The meaning of `tickbrew clx`'s confirmation.
    let scope = match settings.authority {
        Authority::Full => "Cancel every working order, then close every position of this account.",
        Authority::Own => {
            "Cancel only working orders TickBrew opened, then close only positions TickBrew opened, of this account."
        }
        Authority::Unspecified => {
            "With authority = own, cancel and close only what TickBrew opened; with authority = full, cancel every working order, then close every position."
        }
    };
    let close = if settings.authority == Authority::Own {
        "Close TickBrew's"
    } else {
        "Close everything"
    };
    let unasked = *clx.author() != Author::User;
    let content = |ui: &mut Ui| {
        ui.set_width(theme.sizes.clx_dialog_width);
        ui.spacing_mut().item_spacing.y = theme.spacing.md;
        heading(ui, theme, format!("Panic close {}?", target.title));
        if let Author::Agent(name) = clx.author() {
            line(ui, theme, format!("Opened by the agent {name}."));
        }
        let (broker, environment, number) = account_parts_from_path(&target.account);
        egui::Grid::new("tickbrew_clx_account")
            .num_columns(2)
            .spacing(vec2(theme.spacing.xl, theme.spacing.xs))
            .show(ui, |ui| {
                for (name, value) in [
                    ("Account", Some(target.title.clone())),
                    ("Broker", broker),
                    ("Environment", environment),
                    ("Number", number),
                ] {
                    note(ui, theme, name);
                    line(ui, theme, value.unwrap_or_else(|| target.account.clone()));
                    ui.end_row();
                }
            });
        line(ui, theme, scope);
        note(ui, theme, known(state));
        ui.add_space(theme.spacing.sm);
        choice(ui, theme, "Cancel", close, clx.attempt(), unasked)
    };
    const ID: &str = "tickbrew_clx_confirm";
    if unasked {
        unasked_dialog(ctx, ID, theme, content)
    } else {
        dialog(ID, theme).show(ctx, content).inner
    }
}

/// How much the client knows of what there is to close.
fn known(state: &AppState) -> String {
    let current = |status: &StreamStatus| status.is_current();
    let view = state.active_account_view();
    let orders = view
        .filter(|v| current(&v.orders.status) && current(&v.external_orders.status))
        .map(|v| working_orders_count(&v.orders.items, &v.external_orders.items));
    let positions = view
        .filter(|v| current(&v.positions.status))
        .map(|v| open_positions_count(&v.positions.items));
    let counted = |n: usize, what: &str| format!("{n} {what}{}", if n == 1 { "" } else { "s" });
    match (orders, positions) {
        (Some(orders), Some(positions)) => format!(
            "This client knows of {} and {} now.",
            counted(orders, "working order"),
            counted(positions, "open position")
        ),
        (Some(orders), None) => format!(
            "This client knows of {} now. It does not know how many open positions there are.",
            counted(orders, "working order")
        ),
        (None, Some(positions)) => format!(
            "This client knows of {} now. It does not know how many working orders there are.",
            counted(positions, "open position")
        ),
        (None, None) => {
            "This client does not know how many working orders and open positions there are."
                .to_owned()
        }
    }
}

fn close_question(ctx: &egui::Context, target: &Target, theme: &Theme) -> Option<bool> {
    dialog("tickbrew_clx_close", theme)
        .show(ctx, |ui| {
            ui.set_width(theme.sizes.clx_dialog_width);
            ui.spacing_mut().item_spacing.y = theme.spacing.md;
            heading(
                ui,
                theme,
                format!("The panic close of {} is still running", target.title),
            );
            line(
                ui,
                theme,
                "The request was handed over and is not withdrawn. If this window closes, its result will not be shown here: check the positions and orders of this account.",
            );
            ui.add_space(theme.spacing.sm);
            choice(ui, theme, "Keep open", "Close anyway", 0, false)
        })
        .inner
}

#[derive(Clone, Copy)]
enum Mark {
    Check,
    Alert,
    Question,
    Cross,
}

/// The verdict in words, color and mark, and the line that explains it.
fn verdict(
    outcome: &PanicCloseOutcome,
    theme: &Theme,
) -> (&'static str, egui::Color32, Mark, String) {
    let verdict = Verdict::of(outcome);
    let (color, mark) = match verdict {
        Verdict::NothingSent | Verdict::Refused => (theme.colors.down, Mark::Cross),
        Verdict::Unknown => (theme.colors.warning, Mark::Question),
        Verdict::NotEverythingClosed => (theme.colors.down, Mark::Alert),
        Verdict::Done { .. } => (theme.colors.up, Mark::Check),
    };
    (verdict.words(), color, mark, explanation(outcome))
}

fn mark(ui: &mut Ui, theme: &Theme, color: egui::Color32, mark: Mark) {
    let r = theme.sizes.clx_icon_radius;
    let (rect, _) = ui.allocate_exact_size(vec2(r * 2.0, r * 2.0), Sense::hover());
    let c = rect.center();
    let painter = ui.painter();
    painter.circle_filled(c, r, color);
    let stroke = Stroke::new(theme.sizes.border_width * 2.0, theme.colors.on_accent);
    let glyph = |text: &str| {
        painter.text(
            c,
            Align2::CENTER_CENTER,
            text,
            FontId::proportional(r * 1.5),
            theme.colors.on_accent,
        );
    };
    match mark {
        Mark::Check => {
            let points = [
                pos2(c.x - r * 0.5, c.y),
                pos2(c.x - r * 0.1, c.y + r * 0.4),
                pos2(c.x + r * 0.5, c.y - r * 0.35),
            ];
            painter.line_segment([points[0], points[1]], stroke);
            painter.line_segment([points[1], points[2]], stroke);
        }
        Mark::Alert => glyph("!"),
        Mark::Question => glyph("?"),
        Mark::Cross => {
            paint_close_icon(painter, rect, theme.colors.on_accent, r * 0.8, stroke.width)
        }
    }
}

/// The answer to a panic close, under the top bar. Returns whether the user dismissed it.
fn result_panel(ctx: &egui::Context, finished: &Finished, state: &AppState, theme: &Theme) -> bool {
    let Finished {
        target, outcome, ..
    } = finished;
    // The server and user are named when the answer is not of the connection in sight.
    let here = matches!(
        &state.connection,
        ConnectionState::Connected { server, user }
            if *server == target.server && *user == target.user
    );
    let session = (!here).then(|| format!("as {} on {}", target.user, target.server));
    let (words, color, icon, explanation) = verdict(outcome, theme);
    let top = theme.sizes.top_bar_height + theme.spacing.md;
    let rows_height = (ctx.content_rect().height() - top - 280.0).max(80.0);
    let report = match outcome {
        PanicCloseOutcome::Answered(report) => Some(report),
        _ => None,
    };
    let command_id = unknown_command_id(outcome);
    let mut dismissed = false;
    Area::new(Id::unique("tickbrew_clx_result"))
        .order(Order::Foreground)
        .anchor(Align2::RIGHT_TOP, vec2(-theme.spacing.md, top))
        .fade_in(false)
        .show(ctx, |ui| {
            Frame::NONE
                .fill(theme.colors.panel)
                .stroke(Stroke::new(theme.sizes.border_width * 2.0, color))
                .corner_radius(theme.corner_radius_lg())
                .inner_margin(Margin::same(theme.spacing.lg as i8))
                .show(ui, |ui| {
                    ui.set_width(theme.sizes.clx_panel_width);
                    ui.spacing_mut().item_spacing.y = theme.spacing.sm;
                    ui.horizontal(|ui| {
                        mark(ui, theme, color, icon);
                        let of = session
                            .as_ref()
                            .map(|session| format!(" {session}"))
                            .unwrap_or_default();
                        let name = format!("Panic close of {}{of}: {words}", target.title);
                        ui.label(
                            RichText::new(words)
                                .font(theme.heading_font())
                                .color(color)
                                .strong(),
                        )
                        .widget_info(|| WidgetInfo::labeled(Role::Label, true, &name));
                        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                            let button = ui.add(
                                Button::new(RichText::new("Dismiss").font(theme.text_font()))
                                    .fill(theme.colors.raised)
                                    .corner_radius(theme.corner_radius_md()),
                            );
                            button.widget_info(|| {
                                WidgetInfo::labeled(Role::Button, true, "Dismiss result")
                            });
                            dismissed = button.clicked();
                        });
                    });
                    let (broker, environment, _) = account_parts_from_path(&target.account);
                    let mut of = format!(
                        "Panic close of {} · {} · {}",
                        target.title,
                        broker.unwrap_or_default(),
                        environment.unwrap_or_default()
                    );
                    if let Some(session) = &session {
                        of = format!("{of} · {session}");
                    }
                    note(ui, theme, of);
                    line(ui, theme, explanation);
                    if let Some(reason) = report.and_then(|r| r.reason.as_deref()) {
                        note(ui, theme, reason);
                    }
                    if let Some(id) = command_id {
                        ui.horizontal(|ui| {
                            note(ui, theme, "Command id");
                            ui.label(RichText::new(id).font(theme.small_tabular_font()));
                            let copy = ui.add(
                                Button::new(RichText::new("Copy").font(theme.small_font()))
                                    .fill(theme.colors.raised)
                                    .corner_radius(theme.corner_radius_md()),
                            );
                            copy.widget_info(|| {
                                WidgetInfo::labeled(Role::Button, true, "Copy command id")
                            });
                            if copy.clicked() {
                                ui.ctx().copy_text(id.to_owned());
                            }
                        });
                    }
                    if let Some(report) = report {
                        rows(ui, report, theme, rows_height);
                    }
                });
        });
    dismissed
}

/// Accounts that could not be checked first, then one row per result.
fn rows(ui: &mut Ui, report: &PanicCloseReport, theme: &Theme, max_height: f32) {
    for account in &report.incomplete_accounts {
        ui.label(
            RichText::new(format!(
                "Could not be checked: {} ({})",
                account.account, account.reason
            ))
            .font(theme.text_font())
            .color(theme.colors.warning),
        );
    }
    if report.results.is_empty() {
        return;
    }
    ui.separator();
    ScrollArea::vertical()
        .max_height(max_height)
        .auto_shrink([false, true])
        .show(ui, |ui| {
            for result in &report.results {
                row(ui, result, theme);
            }
        });
}

fn row(ui: &mut Ui, result: &CloseResult, theme: &Theme) {
    let color = match result.outcome.as_str() {
        "canceled" | "closed" | "filled" => theme.colors.up,
        "left_external" => theme.colors.dim_text,
        "rejected" | "not_closed" | "left_unknown_owner" => theme.colors.down,
        _ => theme.colors.warning,
    };
    let what = format!("{} {} {}", result.target, result.symbol, result.target_id);
    let mut name = format!("{what}: {}", result.outcome);
    if let Some(reason) = &result.reason {
        name = format!("{name}, {reason}");
    }
    let width = ui.available_width();
    let painter = ui.painter();
    let outcome = painter.layout_no_wrap(result.outcome.clone(), theme.small_tabular_font(), color);
    let mut job = LayoutJob::simple(
        what,
        theme.text_font(),
        theme.colors.text,
        width - outcome.size().x - theme.spacing.lg,
    );
    job.wrap.break_anywhere = false;
    let what = painter.layout_job(job);
    let reason = result.reason.as_ref().map(|reason| {
        painter.layout(
            reason.clone(),
            theme.small_font(),
            theme.colors.dim_text,
            width,
        )
    });
    let first = what.size().y.max(outcome.size().y);
    let height = first + reason.as_ref().map_or(0.0, |r| r.size().y);
    let (rect, response) = ui.allocate_exact_size(vec2(width, height), Sense::hover());
    response.widget_info(|| WidgetInfo::labeled(Role::Label, true, &name));
    let painter = ui.painter();
    let right = pos2(rect.right() - outcome.size().x, rect.top());
    painter.galley(rect.min, what, theme.colors.text);
    painter.galley(right, outcome, color);
    if let Some(reason) = reason {
        painter.galley(
            pos2(rect.left(), rect.top() + first),
            reason,
            theme.colors.dim_text,
        );
    }
}
