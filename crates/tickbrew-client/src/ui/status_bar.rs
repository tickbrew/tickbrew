use egui::{Align, Button, Frame, Layout, Margin, RichText, Sense, Stroke, Ui, pos2, vec2};

use crate::{
    rules::ENGINE_LINK_LOST_TOOLTIP,
    state::{Action, AppState, ConnectionState, ReconnectAttempt, WorkspaceStatus},
    theme::Theme,
    ui::paint_dot,
};

pub fn show(ui: &mut Ui, state: &AppState, theme: &Theme, actions: &mut Vec<Action>) {
    let frame = Frame::NONE
        .fill(theme.colors.panel)
        .inner_margin(Margin::symmetric(theme.spacing.md as i8, 0));

    egui::Panel::bottom("tickbrew_status_bar")
        .exact_size(theme.sizes.status_bar_height)
        .frame(frame)
        .show_separator_line(false)
        .show(ui, |ui| {
            let full_rect = ui.max_rect();
            ui.painter().line_segment(
                [
                    pos2(full_rect.left() - theme.spacing.md, full_rect.top()),
                    pos2(full_rect.right() + theme.spacing.md, full_rect.top()),
                ],
                theme.border_stroke(),
            );

            ui.horizontal_centered(|ui| {
                ui.spacing_mut().item_spacing.x = theme.spacing.sm;

                // Gateway / engine connection status on the left (proportional font).
                let (dot_color, text, text_color, status_tooltip, action_btn) = match (
                    &state.connection,
                    &state.reconnect_attempt,
                ) {
                    (ConnectionState::Connected { server, user }, _)
                        if state.is_gateway_link_lost() =>
                    {
                        (
                            theme.colors.warning,
                            format!("Gateway link lost · reconnecting to {server} ({user})"),
                            theme.colors.warning,
                            None,
                            None,
                        )
                    }
                    (ConnectionState::Connected { server, user }, _) if state.is_engine_down() => (
                        theme.colors.warning,
                        format!("Engine link lost · {user} @ {server}"),
                        theme.colors.warning,
                        Some(ENGINE_LINK_LOST_TOOLTIP),
                        None,
                    ),
                    (
                        ConnectionState::Connected { .. },
                        ReconnectAttempt::Connecting { server },
                    ) => (
                        theme.colors.warning,
                        format!("Connecting to {server}..."),
                        theme.colors.dim_text,
                        None,
                        None,
                    ),
                    (
                        ConnectionState::Connected { .. },
                        ReconnectAttempt::Failed { server, cause },
                    ) => (
                        theme.colors.down,
                        format!("Gateway error ({server}): {cause}"),
                        theme.colors.down,
                        None,
                        Some(("Retry", Action::RetryConnect)),
                    ),
                    (ConnectionState::Connected { server, user }, ReconnectAttempt::Idle) => (
                        theme.colors.up,
                        format!("Gateway connected · {user} @ {server}"),
                        theme.colors.dim_text,
                        None,
                        None,
                    ),
                    (ConnectionState::Connecting { server }, _) => (
                        theme.colors.warning,
                        format!("Connecting to {server}..."),
                        theme.colors.dim_text,
                        None,
                        None,
                    ),
                    (ConnectionState::Failed { server, cause }, _) => (
                        theme.colors.down,
                        format!("Gateway error ({server}): {cause}"),
                        theme.colors.down,
                        None,
                        Some(("Retry", Action::RetryConnect)),
                    ),
                    (ConnectionState::Disconnected, _) => (
                        theme.colors.dim_text,
                        format!("Gateway disconnected ({})", state.connect_server_input),
                        theme.colors.dim_text,
                        None,
                        Some(("Connect", Action::OpenConnectForm)),
                    ),
                };

                let (dot_rect, _) = ui.allocate_exact_size(
                    vec2(
                        theme.sizes.status_dot_radius * 2.0,
                        theme.sizes.status_bar_height,
                    ),
                    Sense::hover(),
                );
                paint_dot(
                    ui.painter(),
                    dot_rect.center(),
                    theme.sizes.status_dot_radius,
                    dot_color,
                );

                let status_label = ui.label(
                    RichText::new(text)
                        .font(theme.small_font())
                        .color(text_color),
                );
                if let Some(tip) = status_tooltip {
                    status_label.on_hover_text(tip);
                }

                if let Some((btn_label, action)) = action_btn
                    && ui
                        .add(
                            Button::new(
                                RichText::new(btn_label)
                                    .font(theme.small_font())
                                    .color(theme.colors.accent),
                            )
                            .stroke(Stroke::NONE)
                            .corner_radius(theme.corner_radius_md()),
                        )
                        .clicked()
                {
                    actions.push(action);
                }

                // Workspace status on the right (labels proportional, revision digits tabular).
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    ui.spacing_mut().item_spacing.x = theme.spacing.xs;
                    let rev = state.workspace.revision;
                    match &state.workspace_status {
                        WorkspaceStatus::InMemory => {
                            ui.label(
                                RichText::new(format!("{rev}"))
                                    .font(theme.small_tabular_font())
                                    .color(theme.colors.dim_text),
                            );
                            ui.label(
                                RichText::new("Workspace in memory · rev")
                                    .font(theme.small_font())
                                    .color(theme.colors.dim_text),
                            );
                        }
                        WorkspaceStatus::Clean | WorkspaceStatus::Saved => {
                            ui.label(
                                RichText::new(format!("{rev}"))
                                    .font(theme.small_tabular_font())
                                    .color(theme.colors.dim_text),
                            );
                            ui.label(
                                RichText::new("Workspace saved · rev")
                                    .font(theme.small_font())
                                    .color(theme.colors.dim_text),
                            );
                        }
                        WorkspaceStatus::Dirty { .. } => {
                            ui.label(
                                RichText::new(format!("{rev}"))
                                    .font(theme.small_tabular_font())
                                    .color(theme.colors.dim_text),
                            );
                            ui.label(
                                RichText::new("Unsaved changes · rev")
                                    .font(theme.small_font())
                                    .color(theme.colors.dim_text),
                            );
                        }
                        WorkspaceStatus::Conflict(msg) => {
                            ui.label(
                                RichText::new(msg)
                                    .font(theme.small_font())
                                    .color(theme.colors.warning),
                            );
                        }
                        WorkspaceStatus::ReadOnlyNewerSchema { schema, supported } => {
                            ui.label(
                                RichText::new(format!(
                                    "Read-only: workspace schema {schema} is newer than supported {supported}; not overwriting"
                                ))
                                .font(theme.small_font())
                                .color(theme.colors.warning),
                            );
                        }
                        WorkspaceStatus::MovedAside { moved_to, reason } => {
                            ui.label(
                                RichText::new(format!(
                                    "Workspace file moved aside to {} ({reason})",
                                    moved_to.display()
                                ))
                                .font(theme.small_font())
                                .color(theme.colors.warning),
                            );
                        }
                        WorkspaceStatus::SaveError(msg) => {
                            ui.label(
                                RichText::new(format!("Workspace save error: {msg}"))
                                    .font(theme.small_font())
                                    .color(theme.colors.down),
                            );
                        }
                    }
                    if !matches!(state.workspace_status, WorkspaceStatus::MovedAside { .. })
                        && let Some((moved_to, reason)) = &state.moved_aside
                    {
                        ui.add_space(theme.spacing.sm);
                        ui.label(
                            RichText::new(format!(
                                "Workspace file moved aside to {} ({reason})",
                                moved_to.display()
                            ))
                            .font(theme.small_font())
                            .color(theme.colors.warning),
                        );
                    }
                    if let Some(notice) = &state.previous_workspace_notice {
                        ui.add_space(theme.spacing.sm);
                        ui.label(
                            RichText::new(notice)
                                .font(theme.small_font())
                                .color(theme.colors.warning),
                        );
                    }
                });
            });
        });
}
