use egui::{Align, Button, Frame, Layout, Margin, RichText, Sense, Stroke, Ui, pos2, vec2};

use crate::{
    state::{Action, AppState, ConnectionState, WorkspaceStatus},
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

                // Gateway connection status on the left.
                let (dot_color, text, action_btn) = match &state.connection {
                    ConnectionState::Connected { server, user } => (
                        theme.colors.up,
                        format!("Gateway connected · {user} @ {server}"),
                        None,
                    ),
                    ConnectionState::Connecting { server } => (
                        theme.colors.warning,
                        format!("Connecting to {server}..."),
                        None,
                    ),
                    ConnectionState::Failed { server, cause } => (
                        theme.colors.down,
                        format!("Gateway error ({server}): {cause}"),
                        Some(("Retry", Action::RetryConnect)),
                    ),
                    ConnectionState::Disconnected => (
                        theme.colors.dim_text,
                        format!("Gateway disconnected ({})", state.connect_server_input),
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

                ui.label(
                    RichText::new(text)
                        .font(theme.small_tabular_font())
                        .color(match state.connection {
                            ConnectionState::Failed { .. } => theme.colors.down,
                            _ => theme.colors.dim_text,
                        }),
                );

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

                // Workspace status on the right.
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    let rev = state.workspace.revision;
                    let (ws_text, ws_color) = match &state.workspace_status {
                        WorkspaceStatus::InMemory => (
                            format!("Workspace in memory · rev {rev}"),
                            theme.colors.dim_text,
                        ),
                        WorkspaceStatus::Clean | WorkspaceStatus::Saved => (
                            format!("Workspace saved · rev {rev}"),
                            theme.colors.dim_text,
                        ),
                        WorkspaceStatus::Dirty { .. } => (
                            format!("Unsaved changes · rev {rev}"),
                            theme.colors.dim_text,
                        ),
                        WorkspaceStatus::Conflict(msg) => (msg.clone(), theme.colors.warning),
                        WorkspaceStatus::ReadOnlyNewerSchema { schema, supported } => (
                            format!(
                                "Read-only: workspace schema {schema} is newer than supported {supported}; not overwriting"
                            ),
                            theme.colors.warning,
                        ),
                        WorkspaceStatus::MovedAside { moved_to, reason } => (
                            format!(
                                "Workspace file moved aside to {} ({reason}); not overwriting",
                                moved_to.display()
                            ),
                            theme.colors.warning,
                        ),
                        WorkspaceStatus::SaveError(msg) => {
                            (format!("Workspace save error: {msg}"), theme.colors.down)
                        }
                    };
                    ui.label(
                        RichText::new(ws_text)
                            .font(theme.small_tabular_font())
                            .color(ws_color),
                    );
                });
            });
        });
}
