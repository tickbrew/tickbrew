use egui::{
    Align, Button, ComboBox, Frame, Layout, Margin, Popup, RichText, Role, Sense, Stroke, Ui,
    WidgetInfo, pos2, vec2,
};

use crate::{
    branding::paint_symbol,
    state::{Action, AppState, ConnectionState, INTERVALS, KNOWN_MODULE_KINDS, module_title},
    theme::Theme,
    ui::{flat_icon_button, paint_dot, paint_plus_icon, paint_theme_icon, vertical_divider},
};

pub fn show(ui: &mut Ui, state: &AppState, theme: &Theme, actions: &mut Vec<Action>) {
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

                // Active link group symbol button.
                show_active_symbol_button(ui, state, theme);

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

                    // Link state indicator.
                    show_link_state_button(ui, state, theme, actions);

                    // Fixed reserved room for K6's panic close button (no button in K4).
                    let _ = ui.allocate_exact_size(
                        vec2(
                            theme.sizes.panic_slot_width,
                            theme.sizes.top_bar_button_height,
                        ),
                        Sense::hover(),
                    );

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
}

fn show_active_symbol_button(ui: &mut Ui, state: &AppState, theme: &Theme) {
    let symbol_text = state.active_link_group_symbol().unwrap_or("No symbol");
    let text_color = if state.active_link_group_symbol().is_some() {
        theme.colors.text
    } else {
        theme.colors.dim_text
    };
    let dot_color = state
        .active_link_group_color()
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
    let (rect, response) = ui.allocate_exact_size(
        vec2(width, theme.sizes.top_bar_button_height),
        Sense::click(),
    );
    response.widget_info(|| WidgetInfo::labeled(Role::Button, ui.is_enabled(), "Active symbol"));

    if ui.is_rect_visible(rect) {
        if response.hovered() || response.is_pointer_button_down_on() {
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

    Popup::menu(&response).show(|ui| {
        ui.set_min_width(theme.sizes.account_combo_width);
        let group_label = state.active_link_group.as_deref().unwrap_or("None");
        ui.label(
            RichText::new(format!("Link group {group_label}"))
                .font(theme.small_font())
                .color(theme.colors.dim_text),
        );
        let binding = state
            .active_link_group
            .as_deref()
            .and_then(|g| state.workspace.live.bindings.get(g))
            .map(String::as_str)
            .unwrap_or("No instrument bound");
        ui.label(
            RichText::new(binding)
                .font(theme.small_tabular_font())
                .color(theme.colors.text),
        );
    });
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
            }
        }
    });
}

fn show_link_state_button(ui: &mut Ui, state: &AppState, theme: &Theme, actions: &mut Vec<Action>) {
    let (label, dot_color) = match &state.connection {
        ConnectionState::Connected { .. } => ("Connected", theme.colors.up),
        ConnectionState::Connecting { .. } => ("Connecting", theme.colors.warning),
        ConnectionState::Failed { .. } => ("Failed", theme.colors.down),
        ConnectionState::Disconnected => ("Offline", theme.colors.dim_text),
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
            .selected_text(
                RichText::new(selected_label)
                    .font(theme.tabular_font())
                    .color(if state.selected_account.is_some() {
                        theme.colors.text
                    } else {
                        theme.colors.dim_text
                    }),
            )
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
