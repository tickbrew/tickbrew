use egui::{
    Align, Button, ComboBox, Frame, Layout, Margin, Popup, RichText, Role, ScrollArea, Sense,
    Stroke, Ui, WidgetInfo, pos2, vec2,
};

use crate::{
    branding::paint_symbol,
    control::ControlMark,
    rules::{
        BadgeTone, ENGINE_LINK_LOST_TOOLTIP, account_link_badge_with_engine,
        engine_restart_loss_text,
    },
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
    control: Option<&ControlMark>,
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

                    // What is left goes to the mark of the control channel.
                    if let Some(mark) = control {
                        show_control_mark(ui, theme, mark);
                    }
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

/// The mark of the control channel: whoever looks at the window knows that agents can reach it.
fn show_control_mark(ui: &mut Ui, theme: &Theme, mark: &ControlMark) {
    let (text, color, description) = match mark {
        ControlMark::Open { agents } => (
            format!("Control · {agents}"),
            theme.colors.accent,
            format!(
                "Agent control open, {agents} connected agent{}",
                if *agents == 1 { "" } else { "s" }
            ),
        ),
        ControlMark::Refusing { cause } => (
            format!("Control refused: {cause}"),
            theme.colors.warning,
            format!("Agent control refuses every request: {cause}"),
        ),
        ControlMark::Unavailable { cause } => (
            format!("No control: {cause}"),
            theme.colors.warning,
            format!("Agent control unavailable: {cause}"),
        ),
    };
    let response = ui.add(
        egui::Label::new(RichText::new(text).font(theme.small_font()).color(color)).truncate(),
    );
    response
        .widget_info(|| WidgetInfo::labeled(Role::Label, ui.is_enabled(), description.as_str()));
    response.on_hover_text(description);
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

    let Some(group_id) = active_group else {
        let symbol_text = "No link group";
        let text_color = theme.colors.dim_text;
        let galley =
            ui.painter()
                .layout_no_wrap(symbol_text.to_owned(), theme.text_font(), text_color);
        let width = theme.spacing.md
            + theme.sizes.dot_radius * 2.0
            + theme.spacing.sm
            + galley.size().x
            + theme.spacing.md;
        let (rect, response) = ui.allocate_exact_size(
            vec2(width, theme.sizes.top_bar_button_height),
            Sense::hover(),
        );
        let accessible = format!("Active symbol: {symbol_text}");
        response.widget_info(|| WidgetInfo::labeled(Role::Button, false, &accessible));
        if ui.is_rect_visible(rect) {
            let dot_center = pos2(
                rect.left() + theme.spacing.md + theme.sizes.dot_radius,
                rect.center().y,
            );
            paint_dot(
                ui.painter(),
                dot_center,
                theme.sizes.dot_radius,
                theme.colors.dim_text,
            );
            let text_pos = pos2(
                dot_center.x + theme.sizes.dot_radius + theme.spacing.sm,
                rect.center().y - galley.size().y * 0.5,
            );
            ui.painter().galley(text_pos, galley, text_color);
        }
        response.on_hover_text("No link group in workspace");
        return;
    };

    let dot_color = state
        .link_group_color(group_id)
        .map(|hex| theme.parse_hex_color(hex))
        .unwrap_or(theme.colors.dim_text);

    // Separate group-selector control on the color dot.
    let dot_w = theme.sizes.icon_button_size;
    let (dot_rect, dot_resp) = ui.allocate_exact_size(
        vec2(dot_w, theme.sizes.top_bar_button_height),
        Sense::click(),
    );
    let dot_accessible = format!("Active link group: {group_id}");
    dot_resp.widget_info(|| WidgetInfo::labeled(Role::Button, ui.is_enabled(), &dot_accessible));
    if ui.is_rect_visible(dot_rect) {
        if dot_resp.hovered() || dot_resp.is_pointer_button_down_on() {
            ui.painter()
                .rect_filled(dot_rect, theme.corner_radius_md(), theme.colors.raised);
        }
        paint_dot(
            ui.painter(),
            dot_rect.center(),
            theme.sizes.dot_radius,
            dot_color,
        );
    }
    let dot_resp = dot_resp.on_hover_text(format!("Switch active link group (Group {group_id})"));

    Popup::menu(&dot_resp).show(|ui| {
        let mut max_name_w: f32 = 0.0;
        let mut max_sym_w: f32 = 0.0;
        for group in &state.workspace.layout.link_groups {
            let name_w = ui
                .painter()
                .layout_no_wrap(
                    format!("Group {}", group.id),
                    theme.text_font(),
                    theme.colors.text,
                )
                .size()
                .x;
            let sym = state.link_group_symbol(&group.id).unwrap_or("No symbol");
            let sym_w = ui
                .painter()
                .layout_no_wrap(sym.to_owned(), theme.small_font(), theme.colors.dim_text)
                .size()
                .x;
            max_name_w = max_name_w.max(name_w);
            max_sym_w = max_sym_w.max(sym_w);
        }
        let min_w = theme.sizes.account_combo_width.max(
            theme.spacing.md
                + theme.sizes.dot_radius * 2.0
                + theme.spacing.sm
                + max_name_w
                + theme.spacing.lg
                + max_sym_w
                + theme.spacing.md,
        );
        ui.set_min_width(min_w);

        ui.label(
            RichText::new("Link groups")
                .font(theme.small_font())
                .color(theme.colors.dim_text),
        );

        ScrollArea::vertical()
            .id_salt("top_bar_link_groups")
            .max_height(theme.sizes.search_list_height)
            .show(ui, |ui| {
                for group in &state.workspace.layout.link_groups {
                    let is_active = group.id == group_id;
                    let group_color = theme.parse_hex_color(&group.color);
                    let sym = state.link_group_symbol(&group.id);
                    let sym_text = sym.unwrap_or("No symbol");
                    let row_label = format!("Group {} · {sym_text}", group.id);
                    let row_h = theme.sizes.table_row_height;
                    let (row_rect, row_resp) = ui.allocate_exact_size(
                        vec2(ui.available_width().max(min_w), row_h),
                        Sense::click(),
                    );
                    row_resp.widget_info(|| {
                        WidgetInfo::selected(Role::Button, ui.is_enabled(), is_active, &row_label)
                    });

                    if ui.is_rect_visible(row_rect) {
                        if is_active {
                            ui.painter().rect_filled(
                                row_rect,
                                theme.corner_radius_md(),
                                theme.colors.accent.gamma_multiply(0.16),
                            );
                            let bar = egui::Rect::from_min_max(
                                row_rect.min,
                                pos2(
                                    row_rect.left() + theme.sizes.selection_bar_width,
                                    row_rect.bottom(),
                                ),
                            );
                            ui.painter().rect_filled(bar, 0.0, theme.colors.accent);
                        } else if row_resp.hovered() || row_resp.is_pointer_button_down_on() {
                            ui.painter().rect_filled(
                                row_rect,
                                theme.corner_radius_md(),
                                theme.colors.raised,
                            );
                        }

                        let center = pos2(
                            row_rect.left() + theme.spacing.md + theme.sizes.dot_radius,
                            row_rect.center().y,
                        );
                        paint_dot(ui.painter(), center, theme.sizes.dot_radius, group_color);

                        let name_galley = ui.painter().layout_no_wrap(
                            format!("Group {}", group.id),
                            theme.text_font(),
                            theme.colors.text,
                        );
                        let name_x = center.x + theme.sizes.dot_radius + theme.spacing.sm;
                        ui.painter().galley(
                            pos2(name_x, row_rect.center().y - name_galley.size().y * 0.5),
                            name_galley,
                            theme.colors.text,
                        );

                        let sym_color = if sym.is_some() {
                            theme.colors.text
                        } else {
                            theme.colors.dim_text
                        };
                        let sym_galley = ui.painter().layout_no_wrap(
                            sym_text.to_owned(),
                            theme.small_font(),
                            sym_color,
                        );
                        let sym_x = row_rect.right() - theme.spacing.md - sym_galley.size().x;
                        ui.painter().galley(
                            pos2(sym_x, row_rect.center().y - sym_galley.size().y * 0.5),
                            sym_galley,
                            sym_color,
                        );
                    }

                    if row_resp.clicked() {
                        actions.push(Action::SelectLinkGroup(group.id.clone()));
                        ui.close();
                    }
                }
            });
    });

    // Rest of the button: opens symbol search for the active group.
    let (symbol_text, text_color) = match state.link_group_symbol(group_id) {
        Some(sym) => (sym, theme.colors.text),
        None => ("No symbol", theme.colors.dim_text),
    };
    let read_only = state.is_read_only();
    let response = ui
        .add_enabled_ui(!read_only, |ui| {
            let galley =
                ui.painter()
                    .layout_no_wrap(symbol_text.to_owned(), theme.text_font(), text_color);
            let width = theme.spacing.sm + galley.size().x + theme.spacing.md;
            let (rect, response) = ui.allocate_exact_size(
                vec2(width, theme.sizes.top_bar_button_height),
                Sense::click(),
            );
            let accessible = format!("Active symbol: {symbol_text}");
            response
                .widget_info(|| WidgetInfo::labeled(Role::Button, ui.is_enabled(), &accessible));

            if ui.is_rect_visible(rect) {
                if ui.is_enabled() && (response.hovered() || response.is_pointer_button_down_on()) {
                    ui.painter()
                        .rect_filled(rect, theme.corner_radius_md(), theme.colors.raised);
                }
                let text_pos = pos2(
                    rect.left() + theme.spacing.sm,
                    rect.center().y - galley.size().y * 0.5,
                );
                ui.painter().galley(text_pos, galley, text_color);
            }
            response.on_hover_text(format!("Search symbol for Link group {group_id}"))
        })
        .inner;
    if response.clicked() {
        actions.push(Action::OpenSymbolSearch(
            SymbolSearchTarget::BindLinkGroup {
                group_id: group_id.to_owned(),
            },
        ));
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

/// Dismissible single-line notice shown once per simulated engine restart that removed records.
pub fn show_restart_notice(
    ui: &mut Ui,
    state: &AppState,
    theme: &Theme,
    actions: &mut Vec<Action>,
) {
    let Some(loss) = state.visible_restart_loss() else {
        return;
    };
    let Some(text) = engine_restart_loss_text(loss.positions, loss.orders) else {
        return;
    };
    let fill = theme.colors.warning.gamma_multiply(0.14);
    let border = Stroke::new(
        theme.sizes.border_width,
        theme.colors.warning.gamma_multiply(0.45),
    );
    let frame = Frame::NONE
        .fill(fill)
        .inner_margin(Margin::symmetric(theme.spacing.md as i8, 0));

    egui::Panel::top("tickbrew_engine_restart_notice")
        .exact_size(theme.sizes.strip_height)
        .frame(frame)
        .show_separator_line(false)
        .show(ui, |ui| {
            let full_rect = ui.max_rect();
            ui.horizontal_centered(|ui| {
                ui.spacing_mut().item_spacing.x = theme.spacing.sm;
                let (dot_rect, _) = ui.allocate_exact_size(
                    vec2(
                        theme.sizes.status_dot_radius * 2.0,
                        theme.sizes.strip_height,
                    ),
                    Sense::hover(),
                );
                paint_dot(
                    ui.painter(),
                    dot_rect.center(),
                    theme.sizes.status_dot_radius * 0.85,
                    theme.colors.warning,
                );
                ui.label(
                    RichText::new(&text)
                        .font(theme.small_font())
                        .color(theme.colors.warning),
                );

                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    let dismiss = ui.add(
                        Button::new(
                            RichText::new("Dismiss")
                                .font(theme.small_font())
                                .color(theme.colors.text),
                        )
                        .fill(theme.colors.raised)
                        .stroke(Stroke::NONE)
                        .corner_radius(theme.corner_radius_md()),
                    );
                    if dismiss.clicked() {
                        actions.push(Action::DismissRestartNotice);
                    }
                });
            });
            ui.painter().line_segment(
                [
                    pos2(full_rect.left() - theme.spacing.md, full_rect.bottom()),
                    pos2(full_rect.right() + theme.spacing.md, full_rect.bottom()),
                ],
                border,
            );
        });
}

fn show_gateway_button(ui: &mut Ui, state: &AppState, theme: &Theme, actions: &mut Vec<Action>) {
    let (label, dot_color, tooltip) = match (&state.connection, &state.reconnect_attempt) {
        (ConnectionState::Connected { .. }, _) if state.is_gateway_link_lost() => {
            ("Link lost", theme.colors.warning, None)
        }
        (ConnectionState::Connected { .. }, _) if state.is_engine_down() => (
            "Engine link lost",
            theme.colors.warning,
            Some(ENGINE_LINK_LOST_TOOLTIP),
        ),
        (ConnectionState::Connected { .. }, ReconnectAttempt::Connecting { .. }) => {
            ("Connecting", theme.colors.warning, None)
        }
        (ConnectionState::Connected { .. }, ReconnectAttempt::Failed { .. }) => {
            ("Failed", theme.colors.down, None)
        }
        (ConnectionState::Connected { .. }, ReconnectAttempt::Idle) => {
            ("Connected", theme.colors.up, None)
        }
        (ConnectionState::Connecting { .. }, _) => ("Connecting", theme.colors.warning, None),
        (ConnectionState::Failed { .. }, _) => ("Failed", theme.colors.down, None),
        (ConnectionState::Disconnected, _) => ("Offline", theme.colors.dim_text, None),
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

    let response = if let Some(tip) = tooltip {
        response.on_hover_text(tip)
    } else {
        response
    };

    if response.clicked() {
        actions.push(Action::OpenConnectForm);
    }
}

fn show_account_link_badge(ui: &mut Ui, state: &AppState, theme: &Theme) {
    let Some(badge) =
        account_link_badge_with_engine(state.active_account_view(), state.engine_view.as_ref())
    else {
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
