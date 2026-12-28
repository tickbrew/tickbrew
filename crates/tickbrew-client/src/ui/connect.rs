use egui::{
    Align2, Area, Button, Frame, Id, Key, Margin, Order, RichText, Sense, Stroke, StrokeKind,
    TextEdit, Ui, vec2,
};

use crate::{
    branding::paint_symbol,
    state::{Action, AppState, ConnectionState, ReconnectAttempt},
    theme::Theme,
};

pub fn show(ui: &mut Ui, state: &mut AppState, theme: &Theme, actions: &mut Vec<Action>) {
    if !state.show_connect_form {
        return;
    }

    let screen = ui.ctx().content_rect();

    // Backdrop scrim.
    Area::new(Id::unique("tickbrew_connect_scrim"))
        .order(Order::Middle)
        .fixed_pos(screen.min)
        .show(ui.ctx(), |ui| {
            let (rect, _) = ui.allocate_exact_size(screen.size(), Sense::click());
            ui.painter().rect_filled(rect, 0.0, theme.colors.scrim);
        });

    let card_frame = Frame::NONE
        .fill(theme.colors.panel)
        .stroke(theme.border_stroke())
        .corner_radius(theme.corner_radius_lg())
        .inner_margin(Margin::same(theme.spacing.xl as i8));

    Area::new(Id::unique("tickbrew_connect_modal"))
        .order(Order::Foreground)
        .anchor(Align2::CENTER_CENTER, vec2(0.0, 0.0))
        .show(ui.ctx(), |ui| {
            card_frame.show(ui, |ui| {
                ui.set_width(theme.sizes.connect_card_width);
                ui.vertical(|ui| {
                    ui.spacing_mut().item_spacing.y = theme.spacing.md;

                    // Header row with TickBrew symbol.
                    ui.horizontal(|ui| {
                        let h = theme.sizes.brand_symbol_height;
                        let w = h * 2.25;
                        let (rect, _) = ui.allocate_exact_size(vec2(w, h), Sense::hover());
                        paint_symbol(ui.painter(), rect, theme.mode);
                        ui.add_space(theme.spacing.sm);
                        ui.label(
                            RichText::new("Connect to Gateway")
                                .font(theme.heading_font())
                                .color(theme.colors.text),
                        );
                    });

                    ui.label(
                        RichText::new("Enter your Gateway URL and bearer token. The token stays in memory only and is never written to disk.")
                            .font(theme.small_font())
                            .color(theme.colors.dim_text),
                    );

                    // Server input.
                    let server_label = ui.label(
                        RichText::new("Server")
                            .font(theme.small_font())
                            .color(theme.colors.dim_text),
                    );
                    let server_edit = ui
                        .add_sized(
                            vec2(ui.available_width(), theme.sizes.input_height),
                            TextEdit::singleline(&mut state.connect_server_input)
                                .font(theme.tabular_font())
                                .hint_text("http://127.0.0.1:7600")
                                .background_color(theme.colors.input_bg),
                        )
                        .labelled_by(server_label.id);
                    ui.painter().rect_stroke(
                        server_edit.rect,
                        theme.corner_radius_md(),
                        theme.border_stroke(),
                        StrokeKind::Inside,
                    );

                    // Token password input (masked in UI and AccessKit).
                    let token_label = ui.label(
                        RichText::new("Token")
                            .font(theme.small_font())
                            .color(theme.colors.dim_text),
                    );
                    let token_edit = ui
                        .add_sized(
                            vec2(ui.available_width(), theme.sizes.input_height),
                            TextEdit::singleline(&mut state.connect_token_input)
                                .password(true)
                                .font(theme.tabular_font())
                                .hint_text("Bearer token")
                                .background_color(theme.colors.input_bg),
                        )
                        .labelled_by(token_label.id);
                    ui.painter().rect_stroke(
                        token_edit.rect,
                        theme.corner_radius_md(),
                        theme.border_stroke(),
                        StrokeKind::Inside,
                    );

                    let enter_pressed = (server_edit.lost_focus() || token_edit.lost_focus())
                        && ui.input(|i| i.key_pressed(Key::Enter));

                    // Show form validation error first, else connection or reconnect failure cause.
                    let form_error = state
                        .connect_form_error
                        .as_deref()
                        .or(match &state.reconnect_attempt {
                            ReconnectAttempt::Failed { cause, .. } => Some(cause.as_str()),
                            _ => None,
                        })
                        .or(match &state.connection {
                            ConnectionState::Failed { cause, .. } => Some(cause.as_str()),
                            _ => None,
                        });
                    if let Some(cause) = form_error {
                        ui.label(
                            RichText::new(cause)
                                .font(theme.small_font())
                                .color(theme.colors.down),
                        );
                    }

                    let connecting = matches!(state.connection, ConnectionState::Connecting { .. })
                        || matches!(state.reconnect_attempt, ReconnectAttempt::Connecting { .. });
                    let failed = matches!(state.connection, ConnectionState::Failed { .. })
                        || matches!(state.reconnect_attempt, ReconnectAttempt::Failed { .. });
                    let primary_label = if connecting {
                        "Connecting..."
                    } else if failed {
                        "Retry"
                    } else {
                        "Connect"
                    };

                    ui.horizontal(|ui| {
                        let connect_resp = ui.add_enabled(
                            !connecting,
                            Button::new(
                                RichText::new(primary_label)
                                    .font(theme.text_font())
                                    .color(theme.colors.on_accent),
                            )
                            .fill(theme.colors.accent)
                            .stroke(Stroke::NONE)
                            .corner_radius(theme.corner_radius_md())
                            .min_size(vec2(theme.sizes.panic_slot_width, theme.sizes.input_height)),
                        );
                        if connect_resp.clicked() || (enter_pressed && !connecting) {
                            if failed
                                && state.connect_token_input.trim().is_empty()
                                && state.can_retry_same_server(&state.connect_server_input)
                            {
                                actions.push(Action::RetryConnect);
                            } else {
                                actions.push(Action::SubmitConnect {
                                    server: state.connect_server_input.clone(),
                                    token: state.connect_token_input.clone(),
                                });
                            }
                        }

                        let offline_resp = ui.add(
                            Button::new(
                                RichText::new("Work offline")
                                    .font(theme.text_font())
                                    .color(theme.colors.dim_text),
                            )
                            .stroke(Stroke::NONE)
                            .corner_radius(theme.corner_radius_md())
                            .min_size(vec2(0.0, theme.sizes.input_height)),
                        );
                        if offline_resp.clicked() {
                            actions.push(Action::CloseConnectForm);
                        }
                    });
                });
            });
        });
}
