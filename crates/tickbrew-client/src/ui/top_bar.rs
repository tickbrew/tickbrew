use egui::{
    Align, Button, ComboBox, Frame, Layout, Margin, Popup, RichText, Role, Sense, Stroke, Ui,
    WidgetInfo, pos2, vec2,
};

use crate::{
    branding::paint_symbol,
    rules::{BadgeTone, account_link_badge},
    state::{
        Action, AppState, ConnectionState, INTERVALS, KNOWN_MODULE_KINDS, ReconnectAttempt,
        SymbolSearchTarget, module_title,
    },
    theme::Theme,
    ui::{flat_icon_button, paint_dot, paint_plus_icon, paint_theme_icon, vertical_divider},
};

/// Draws the top bar; returns the place it keeps for the panic close button, which [`crate::ui::clx`] draws.
pub fn show(
    ui: &mut Ui,
    state: &AppState,
    theme: &Theme,
    actions: &mut Vec<Action>,
) -> Option<egui::Rect> {
    let mut clx_slot = None;
    let frame = Frame::NONE
        .fill(theme.colors.panel)
        .inner_margin(Margin::symmetric(
            theme.spacing.md as i8,
            theme.spacing.xs as i8,
        ));

    egui::Panel::top("tickbrew_top_bar")
        .exact_size(theme.sizes.top_bar_height)
        .frame(frame)
        .show_separator_line(false)
        .show(ui, |ui| {
            let full_rect = ui.max_rect();
            ui.horizontal_centered(|ui| {
                ui.spacing_mut().item_spacing.x = theme.spacing.xs;

                // Brand symbol from assets/branding/tickbrew-symbol-colour-*.svg.
                let symbol_h = theme.sizes.brand_symbol_height;
                let symbol_w = symbol_h * 2.25;
                let (brand_rect, brand_resp) = ui.allocate_exact_size(
                    vec2(
                        symbol_w + theme.spacing.xs,
                        theme.sizes.top_bar_button_height,
                    ),
                    Sense::hover(),
                );
                brand_resp
                    .widget_info(|| WidgetInfo::labeled(Role::Image, ui.is_enabled(), "TickBrew"));
                let draw_rect =
                    egui::Rect::from_center_size(brand_rect.center(), vec2(symbol_w, symbol_h));
                paint_symbol(ui.painter(), draw_rect, theme.mode);

                vertical_divider(ui, theme);

                // Active link group symbol button -> opens symbol search.
                show_active_symbol_button(ui, state, theme, actions);

                vertical_divider(ui, theme);

                // Interval bar (tabular digits).
                for &iv in INTERVALS {
                    let selected = state.interval == iv;
                    let text_color = if selected {
                        theme.colors.accent
                    } else {
                        theme.colors.text
                    };
                    let fill = if selected {
                        theme.colors.raised
                    } else {
                        egui::Color32::TRANSPARENT
                    };
                    let btn = Button::new(
                        RichText::new(iv)
                            .font(theme.tabular_font())
                            .color(text_color),
                    )
                    .fill(fill)
                    .stroke(Stroke::NONE)
                    .corner_radius(theme.corner_radius_md())
                    .min_size(vec2(0.0, theme.sizes.top_bar_button_height));
                    let resp = ui.add(btn);
                    if resp.clicked() {
                        actions.push(Action::SetInterval {
                            interval: iv.to_owned(),
                        });
                    }
                }

                // Right-aligned controls.
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    ui.spacing_mut().item_spacing.x = theme.spacing.sm;

                    // Theme switch.
                    let theme_btn = flat_icon_button(
                        ui,
                        theme,
                        vec2(
                            theme.sizes.top_bar_button_height,
                            theme.sizes.top_bar_button_height,
                        ),
                        "Switch theme",
                        |painter, rect, _color| {
                            paint_theme_icon(painter, rect, theme, theme.colors.text);
                        },
                    )
                    .on_hover_text(format!("Switch to {} theme", theme.mode.toggle().label()));
                    if theme_btn.clicked() {
                        actions.push(Action::ToggleTheme);
                    }

                    // Add module menu.
                    show_add_module_menu(ui, theme, actions);

                    vertical_divider(ui, theme);

                    // Gateway connection button.
                    show_gateway_button(ui, state, theme, actions);

                    // The panic close keeps a fixed place from the right edge.
                    let (slot, _) = ui.allocate_exact_size(
                        vec2(
                            theme.sizes.panic_slot_width,
                            theme.sizes.top_bar_button_height,
                        ),
                        Sense::hover(),
                    );
                    clx_slot = Some(slot);

                    // Account link state badge beside the account selector (hidden when none reported).
                    show_account_link_badge(ui, state, theme);

                    // Account selector (fixed place to the left of the panic slot).
                    show_account_selector(ui, state, theme, actions);
                });
            });

            // Crisp 1px bottom border across the full width of the top bar.
            let y = full_rect.bottom() + theme.spacing.xs;
            ui.painter().line_segment(
                [
                    pos2(full_rect.left() - theme.spacing.md, y),
                    pos2(full_rect.right() + theme.spacing.md, y),
                ],
                theme.border_stroke(),
            );
        });
    clx_slot
}

fn show_active_symbol_button(
    ui: &mut Ui,
    state: &AppState,
    theme: &Theme,
    actions: &mut Vec<Action>,
) {
    let active_group = state
        .active_link_group
        .as_deref()
        .filter(|id| {
            state
                .workspace
                .layout
                .link_groups
                .iter()
                .any(|g| g.id == *id)
        })
        .or_else(|| {
            state
                .workspace
                .layout
                .link_groups
                .first()
                .map(|g| g.id.as_str())
        });

    let (symbol_text, text_color) = match active_group {
        None => ("No link group", theme.colors.dim_text),
        Some(_) => match state.active_link_group_symbol() {
            Some(sym) => (sym, theme.colors.text),
            None => ("No symbol", theme.colors.dim_text),
        },
    };
    let dot_color = active_group
        .and_then(|id| state.link_group_color(id))
        .map(|hex| theme.parse_hex_color(hex))
        .unwrap_or(theme.colors.dim_text);

    let galley = ui
        .painter()
        .layout_no_wrap(symbol_text.to_owned(), theme.text_font(), text_color);
    let width = theme.spacing.md
        + theme.sizes.dot_radius * 2.0
        + theme.spacing.sm
        + galley.size().x
        + theme.spacing.md;
    let sense = if active_group.is_some() {
        Sense::click()
    } else {
        Sense::hover()
    };
    let (rect, response) =
        ui.allocate_exact_size(vec2(width, theme.sizes.top_bar_button_height), sense);
    let accessible = format!("Active symbol: {symbol_text}");
    let enabled = ui.is_enabled() && active_group.is_some();
    response.widget_info(|| WidgetInfo::labeled(Role::Button, enabled, &accessible));

    if ui.is_rect_visible(rect) {
        if active_group.is_some() && (response.hovered() || response.is_pointer_button_down_on()) {
            ui.painter()
                .rect_filled(rect, theme.corner_radius_md(), theme.colors.raised);
        }
        let dot_center = pos2(
            rect.left() + theme.spacing.md + theme.sizes.dot_radius,
            rect.center().y,
        );
        paint_dot(ui.painter(), dot_center, theme.sizes.dot_radius, dot_color);
        let text_pos = pos2(
            dot_center.x + theme.sizes.dot_radius + theme.spacing.sm,
            rect.center().y - galley.size().y * 0.5,
        );
        ui.painter().galley(text_pos, galley, text_color);
    }

    if let Some(group_id) = active_group {
        let hover_tip = format!("Search symbol for Link group {group_id}");
        let response = response.on_hover_text(hover_tip);
        if response.clicked() {
            actions.push(Action::OpenSymbolSearch(
                SymbolSearchTarget::BindLinkGroup {
                    group_id: group_id.to_owned(),
                },
            ));
        }
    } else {
        response.on_hover_text("No link group in workspace");
    }
}

fn show_add_module_menu(ui: &mut Ui, theme: &Theme, actions: &mut Vec<Action>) {
    let label = "Add module";
    let galley =
        ui.painter()
            .layout_no_wrap(label.to_owned(), theme.text_font(), theme.colors.text);
    let width = theme.spacing.md
        + theme.sizes.tab_close_icon_size
        + theme.spacing.sm
        + galley.size().x
        + theme.spacing.md;
    let (rect, response) = ui.allocate_exact_size(
        vec2(width, theme.sizes.top_bar_button_height),
        Sense::click(),
    );
    response.widget_info(|| WidgetInfo::labeled(Role::Button, ui.is_enabled(), label));

    if ui.is_rect_visible(rect) {
        if response.hovered() || response.is_pointer_button_down_on() {
            ui.painter()
                .rect_filled(rect, theme.corner_radius_md(), theme.colors.raised);
        }
        let icon_rect = egui::Rect::from_center_size(
            pos2(
                rect.left() + theme.spacing.md + theme.sizes.tab_close_icon_size * 0.5,
                rect.center().y,
            ),
            vec2(
                theme.sizes.tab_close_icon_size,
                theme.sizes.tab_close_icon_size,
            ),
        );
        paint_plus_icon(
            ui.painter(),
            icon_rect,
            theme.colors.text,
            theme.sizes.tab_close_icon_size,
            theme.sizes.border_width * 1.25,
        );
        let text_pos = pos2(
            icon_rect.right() + theme.spacing.sm,
            rect.center().y - galley.size().y * 0.5,
        );
        ui.painter().galley(text_pos, galley, theme.colors.text);
    }

    Popup::menu(&response).show(|ui| {
        ui.set_min_width(theme.sizes.account_combo_width);
        for &kind in KNOWN_MODULE_KINDS {
            let title = module_title(kind);
            let item_resp = ui.add(
                Button::new(
                    RichText::new(&title)
                        .font(theme.text_font())
                        .color(theme.colors.text),
                )
                .corner_radius(theme.corner_radius_md())
                .min_size(vec2(
                    theme.sizes.account_combo_width,
                    theme.sizes.table_row_height,
                )),
            );
            item_resp.widget_info(|| {
                WidgetInfo::labeled(Role::Button, ui.is_enabled(), format!("Add {title}"))
            });
            if item_resp.clicked() {
                actions.push(Action::AddModule {
                    kind: kind.to_owned(),
                });
                ui.close();
            }
        }
    });
}

fn show_gateway_button(ui: &mut Ui, state: &AppState, theme: &Theme, actions: &mut Vec<Action>) {
    let (label, dot_color) = match (&state.connection, &state.reconnect_attempt) {
        (ConnectionState::Connected { .. }, _) if state.is_gateway_link_lost() => {
            ("Link lost", theme.colors.warning)
        }
        (ConnectionState::Connected { .. }, _) if state.is_engine_link_lost() => {
            ("Engine link lost", theme.colors.warning)
        }
        (ConnectionState::Connected { .. }, ReconnectAttempt::Connecting { .. }) => {
            ("Connecting", theme.colors.warning)
        }
        (ConnectionState::Connected { .. }, ReconnectAttempt::Failed { .. }) => {
            ("Failed", theme.colors.down)
        }
        (ConnectionState::Connected { .. }, ReconnectAttempt::Idle) => {
            ("Connected", theme.colors.up)
        }
        (ConnectionState::Connecting { .. }, _) => ("Connecting", theme.colors.warning),
        (ConnectionState::Failed { .. }, _) => ("Failed", theme.colors.down),
        (ConnectionState::Disconnected, _) => ("Offline", theme.colors.dim_text),
    };

    let galley =
        ui.painter()
            .layout_no_wrap(label.to_owned(), theme.small_font(), theme.colors.text);
    let width = theme.spacing.md
        + theme.sizes.status_dot_radius * 2.0
        + theme.spacing.xs
        + galley.size().x
        + theme.spacing.md;
    let (rect, response) = ui.allocate_exact_size(
        vec2(width, theme.sizes.top_bar_button_height),
        Sense::click(),
    );
    response.widget_info(|| {
        WidgetInfo::labeled(Role::Button, ui.is_enabled(), format!("Gateway {label}"))
    });

    if ui.is_rect_visible(rect) {
        if response.hovered() || response.is_pointer_button_down_on() {
            ui.painter()
                .rect_filled(rect, theme.corner_radius_md(), theme.colors.raised);
        }
        let dot_center = pos2(
            rect.left() + theme.spacing.md + theme.sizes.status_dot_radius,
            rect.center().y,
        );
        paint_dot(
            ui.painter(),
            dot_center,
            theme.sizes.status_dot_radius,
            dot_color,
        );
        let text_pos = pos2(
            dot_center.x + theme.sizes.status_dot_radius + theme.spacing.xs,
            rect.center().y - galley.size().y * 0.5,
        );
        ui.painter().galley(text_pos, galley, theme.colors.text);
    }

    if response.clicked() {
        actions.push(Action::OpenConnectForm);
    }
}

fn show_account_link_badge(ui: &mut Ui, state: &AppState, theme: &Theme) {
    let Some(badge) = account_link_badge(state.active_account_view()) else {
        return;
    };
    let (text_color, dot_color, fill) = match badge.tone {
        BadgeTone::Quiet => (
            theme.colors.dim_text,
            theme.colors.dim_text,
            egui::Color32::TRANSPARENT,
        ),
        BadgeTone::Warning => (
            theme.colors.warning,
            theme.colors.warning,
            theme.colors.warning.gamma_multiply(0.14),
        ),
    };

    let galley = ui
        .painter()
        .layout_no_wrap(badge.text.clone(), theme.small_font(), text_color);
    let width = theme.spacing.sm
        + theme.sizes.status_dot_radius * 2.0
        + theme.spacing.xs
        + galley.size().x
        + theme.spacing.sm;
    let (rect, response) =
        ui.allocate_exact_size(vec2(width, theme.sizes.strip_height), Sense::hover());
    response
        .widget_info(|| WidgetInfo::labeled(Role::Label, ui.is_enabled(), &badge.accessible_name));

    if ui.is_rect_visible(rect) {
        if fill != egui::Color32::TRANSPARENT {
            ui.painter()
                .rect_filled(rect, theme.corner_radius_md(), fill);
        }
        let dot_center = pos2(
            rect.left() + theme.spacing.sm + theme.sizes.status_dot_radius,
            rect.center().y,
        );
        paint_dot(
            ui.painter(),
            dot_center,
            theme.sizes.status_dot_radius * 0.85,
            dot_color,
        );
        let text_pos = pos2(
            dot_center.x + theme.sizes.status_dot_radius + theme.spacing.xs,
            rect.center().y - galley.size().y * 0.5,
        );
        ui.painter().galley(text_pos, galley, text_color);
    }

    response.on_hover_text(badge.tooltip);
}

fn show_account_selector(ui: &mut Ui, state: &AppState, theme: &Theme, actions: &mut Vec<Action>) {
    let selected_label = state
        .selected_account
        .as_deref()
        .and_then(|sel| state.accounts.iter().find(|a| a.path == sel))
        .map(|a| a.title.as_str())
        .unwrap_or("No account");

    let combo = ui.scope(|ui| {
        let widgets = &mut ui.style_mut().visuals.widgets;
        widgets.inactive.bg_fill = theme.colors.input_bg;
        widgets.inactive.weak_bg_fill = theme.colors.input_bg;
        widgets.inactive.bg_stroke = theme.border_stroke();
        widgets.hovered.bg_stroke = theme.border_stroke();

        ComboBox::from_id_salt("top_bar_account_selector")
            .width(theme.sizes.account_combo_width)
            .selected_text(RichText::new(selected_label).font(theme.text_font()).color(
                if state.selected_account.is_some() {
                    theme.colors.text
                } else {
                    theme.colors.dim_text
                },
            ))
            .show_ui(ui, |ui| {
                if state.accounts.is_empty() {
                    ui.label(
                        RichText::new("No readable accounts")
                            .font(theme.small_font())
                            .color(theme.colors.dim_text),
                    );
                } else {
                    for account in &state.accounts {
                        let is_selected =
                            state.selected_account.as_deref() == Some(account.path.as_str());
                        let display = match (&account.broker, &account.environment) {
                            (Some(broker), Some(env)) => {
                                format!("{} ({broker} · {env})", account.title)
                            }
                            (Some(broker), None) => format!("{} ({broker})", account.title),
                            _ => account.title.clone(),
                        };
                        if ui
                            .selectable_label(
                                is_selected,
                                RichText::new(display).font(theme.text_font()),
                            )
                            .clicked()
                        {
                            actions.push(Action::SelectAccount(account.path.clone()));
                            ui.close();
                        }
                    }
                }
            })
    });
    combo
        .inner
        .response
        .widget_info(|| WidgetInfo::labeled(Role::ComboBox, ui.is_enabled(), "Account selector"));
}
