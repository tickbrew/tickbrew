use std::collections::HashSet;

use egui::{
    Button, Color32, CornerRadius, Frame, Id, Margin, Painter, Popup, Rect, Response, RichText,
    Role, ScrollArea, Sense, Stroke, StrokeKind, Ui, WidgetInfo, WidgetText, pos2, vec2,
};
use egui_tiles::{
    Behavior, EditAction, ResizeState, SimplificationOptions, TabState, Tabs, Tile, TileId, Tiles,
    Tree, UiResponse,
};

use crate::{
    rules::{OrderFilter, ViewCache, can_follow_link_group},
    state::{Action, AppState, SymbolSearchTarget, module_placeholder_copy, module_title},
    theme::Theme,
    ui::{
        chart::{self, Charts},
        flat_icon_button, paint_close_icon, paint_dot, paint_menu_dots, paint_plus_icon,
        paint_search_icon, tables,
    },
};

pub struct TileUiOutcome {
    pub tile_dropped: bool,
    pub dropped_view: Option<String>,
    pub tile_resized: bool,
    pub tab_selected: bool,
}

#[allow(clippy::too_many_arguments)]
pub fn show(
    ui: &mut Ui,
    tree: &mut Tree<String>,
    state: &AppState,
    theme: &Theme,
    now_secs: f64,
    charts: &mut Charts,
    view_cache: &mut ViewCache,
    actions: &mut Vec<Action>,
) -> TileUiOutcome {
    let mut outcome = TileUiOutcome {
        tile_dropped: false,
        dropped_view: None,
        tile_resized: false,
        tab_selected: false,
    };

    let frame = Frame::NONE
        .fill(theme.colors.module_gap)
        .inner_margin(Margin::same(theme.spacing.module_gap as i8));

    egui::CentralPanel::default().frame(frame).show(ui, |ui| {
        if tree.is_empty() {
            show_empty_workspace(ui, theme, actions);
            return;
        }
        let dragged_view = tree
            .dragged_id(ui.ctx())
            .and_then(|id| match tree.tiles.get(id) {
                Some(Tile::Pane(view_id)) => Some(view_id.clone()),
                _ => None,
            });
        let mut behavior = ModuleBehavior {
            state,
            theme,
            now_secs,
            charts,
            view_cache,
            actions,
            tab_container_ids: HashSet::new(),
            dragged_view,
            dropped_view: None,
            tile_dropped: false,
            tile_resized: false,
            tab_selected: false,
        };
        tree.ui(&mut behavior, ui);
        outcome.tile_dropped = behavior.tile_dropped;
        outcome.dropped_view = behavior.dropped_view;
        outcome.tile_resized = behavior.tile_resized;
        outcome.tab_selected = behavior.tab_selected;
    });

    outcome
}

fn show_empty_workspace(ui: &mut Ui, theme: &Theme, actions: &mut Vec<Action>) {
    let rect = ui.max_rect();
    ui.painter()
        .rect_filled(rect, theme.corner_radius_md(), theme.colors.panel);
    ui.painter().rect_stroke(
        rect,
        theme.corner_radius_md(),
        theme.border_stroke(),
        StrokeKind::Inside,
    );

    ui.centered_and_justified(|ui| {
        ui.vertical_centered(|ui| {
            ui.label(
                RichText::new("No modules open")
                    .font(theme.heading_font())
                    .color(theme.colors.text),
            );
            ui.add_space(theme.spacing.xs);
            ui.label(
                RichText::new("Use Add module in the top bar to open a Chart, Watchlist, Positions, Orders or Account view.")
                    .font(theme.small_font())
                    .color(theme.colors.dim_text),
            );
            ui.add_space(theme.spacing.md);
            if ui
                .add(
                    Button::new(
                        RichText::new("Add Chart")
                            .font(theme.text_font())
                            .color(theme.colors.on_accent),
                    )
                    .fill(theme.colors.accent)
                    .stroke(Stroke::NONE)
                    .corner_radius(theme.corner_radius_md()),
                )
                .clicked()
            {
                actions.push(Action::AddModule {
                    kind: "chart".to_owned(),
                });
            }
        });
    });
}

struct ModuleBehavior<'a> {
    state: &'a AppState,
    theme: &'a Theme,
    now_secs: f64,
    charts: &'a mut Charts,
    view_cache: &'a mut ViewCache,
    actions: &'a mut Vec<Action>,
    tab_container_ids: HashSet<TileId>,
    dragged_view: Option<String>,
    dropped_view: Option<String>,
    tile_dropped: bool,
    tile_resized: bool,
    tab_selected: bool,
}

impl ModuleBehavior<'_> {
    fn view_title(&self, view_id: &str) -> String {
        self.state
            .workspace
            .layout
            .views
            .iter()
            .find(|v| v.id == view_id)
            .map(|v| module_title(&v.kind))
            .unwrap_or_else(|| view_id.to_owned())
    }

    fn view_kind(&self, view_id: &str) -> &str {
        self.state
            .workspace
            .layout
            .views
            .iter()
            .find(|v| v.id == view_id)
            .map(|v| v.kind.as_str())
            .unwrap_or("unknown")
    }

    fn view_link_group(&self, view_id: &str) -> Option<&str> {
        self.state
            .workspace
            .layout
            .views
            .iter()
            .find(|v| v.id == view_id)
            .and_then(|v| v.link_group.as_deref())
    }

    fn view_link_color(&self, view_id: &str) -> Option<Color32> {
        let group = self.view_link_group(view_id)?;
        let hex = self.state.link_group_color(group)?;
        Some(self.theme.parse_hex_color(hex))
    }
}

impl Behavior<String> for ModuleBehavior<'_> {
    fn pane_ui(&mut self, ui: &mut Ui, _tile_id: TileId, pane: &mut String) -> UiResponse {
        let rect = ui.max_rect();
        if let Some(pos) = ui.input(|i| i.pointer.press_origin())
            && ui.input(|i| i.pointer.any_pressed())
            && rect.contains(pos)
            && ui.ctx().layer_id_at(pos) == Some(ui.layer_id())
            && self.state.active_view_id.as_deref() != Some(pane.as_str())
        {
            self.actions.push(Action::FocusView {
                view_id: pane.clone(),
            });
        }
        let r = self.theme.radius.md as u8;
        ui.painter().rect_filled(
            rect,
            CornerRadius {
                nw: 0,
                ne: 0,
                sw: r,
                se: r,
            },
            self.theme.colors.panel,
        );

        let kind = self.view_kind(pane).to_owned();
        if kind == "chart" {
            chart::show(
                ui,
                self.theme,
                self.state,
                pane,
                rect,
                self.charts,
                self.actions,
            );
            return UiResponse::None;
        }

        let theme = self.theme;
        let state = self.state;
        let now_secs = self.now_secs;
        let view_cache = &mut *self.view_cache;
        let actions = &mut *self.actions;
        ui.scope_builder(egui::UiBuilder::new().max_rect(rect), |ui| {
            match kind.as_str() {
                "watchlist" => tables::show_watchlist_module(
                    ui, theme, state, pane, now_secs, view_cache, actions,
                ),
                "positions" => tables::show_positions_module(ui, theme, state, view_cache),
                "orders" => tables::show_orders_module(ui, theme, state, view_cache),
                "account" => tables::show_account_module(ui, theme, state),
                other => paint_unknown_placeholder(ui, theme, other),
            }
        });

        UiResponse::None
    }

    fn tab_title_for_pane(&mut self, pane: &String) -> WidgetText {
        self.view_title(pane).into()
    }

    fn tab_bar_height(&self, _style: &egui::Style) -> f32 {
        self.theme.sizes.module_header_height
    }

    fn gap_width(&self, _style: &egui::Style) -> f32 {
        self.theme.spacing.module_gap
    }

    fn min_size(&self) -> f32 {
        self.theme.sizes.min_tile_size
    }

    fn tab_title_spacing(&self, _visuals: &egui::Visuals) -> f32 {
        self.theme.spacing.tab_title_padding
    }

    fn tab_bar_color(&self, _visuals: &egui::Visuals) -> Color32 {
        Color32::TRANSPARENT
    }

    fn dragged_overlay_color(&self, _visuals: &egui::Visuals) -> Color32 {
        self.theme.colors.drag_overlay
    }

    fn drag_preview_stroke(&self, _visuals: &egui::Visuals) -> Stroke {
        Stroke::new(
            self.theme.sizes.border_width * 1.5,
            self.theme.colors.accent,
        )
    }

    fn drag_preview_color(&self, _visuals: &egui::Visuals) -> Color32 {
        self.theme.colors.drag_preview_fill
    }

    fn resize_stroke(&self, _style: &egui::Style, resize_state: ResizeState) -> Stroke {
        match resize_state {
            ResizeState::Idle => Stroke::NONE,
            ResizeState::Hovering => Stroke::new(
                self.theme.sizes.border_width * 2.0,
                self.theme.colors.accent.gamma_multiply(0.65),
            ),
            ResizeState::Dragging => Stroke::new(
                self.theme.sizes.border_width * 2.0,
                self.theme.colors.accent,
            ),
        }
    }

    fn simplification_options(&self) -> SimplificationOptions {
        SimplificationOptions {
            prune_empty_tabs: true,
            prune_empty_containers: true,
            prune_single_child_tabs: false,
            prune_single_child_containers: true,
            all_panes_must_have_tabs: true,
            join_nested_linear_containers: true,
            flatten_tabs_in_tabs: true,
        }
    }

    fn tab_ui(
        &mut self,
        tiles: &mut Tiles<String>,
        ui: &mut Ui,
        id: Id,
        tile_id: TileId,
        state: &TabState,
    ) -> Response {
        let pane_id = match tiles.get(tile_id) {
            Some(Tile::Pane(view_id)) => Some(view_id.clone()),
            _ => None,
        };
        let title = pane_id
            .as_deref()
            .map(|id| self.view_title(id))
            .unwrap_or_else(|| "Module".to_owned());
        let link_color = pane_id.as_deref().and_then(|id| self.view_link_color(id));

        let text_color = if state.active {
            self.theme.colors.text
        } else {
            self.theme.colors.dim_text
        };
        let galley = ui
            .painter()
            .layout_no_wrap(title.clone(), self.theme.text_font(), text_color);

        let pad_x = self.theme.spacing.tab_title_padding;
        let dot_space = if link_color.is_some() {
            self.theme.sizes.dot_radius * 2.0 + self.theme.spacing.sm
        } else {
            0.0
        };
        let width = pad_x + dot_space + galley.size().x + pad_x;
        let (_, tab_rect) = ui.allocate_space(vec2(width, ui.available_height()));

        let response = ui
            .interact(tab_rect, id, Sense::click_and_drag())
            .on_hover_cursor(egui::CursorIcon::Grab);
        response.widget_info(|| {
            WidgetInfo::selected(Role::Button, ui.is_enabled(), state.active, &title)
        });

        if response.clicked()
            && let Some(view_id) = pane_id
        {
            self.actions.push(Action::FocusView { view_id });
        }

        if ui.is_rect_visible(tab_rect) && !state.is_being_dragged {
            if response.hovered() && !state.active {
                ui.painter()
                    .rect_filled(tab_rect, 0.0, self.theme.colors.raised);
            }

            let mut cursor_x = tab_rect.left() + pad_x;
            if let Some(dot_color) = link_color {
                let dot_center = pos2(cursor_x + self.theme.sizes.dot_radius, tab_rect.center().y);
                paint_dot(
                    ui.painter(),
                    dot_center,
                    self.theme.sizes.dot_radius,
                    dot_color,
                );
                cursor_x += dot_space;
            }

            let text_pos = pos2(cursor_x, tab_rect.center().y - galley.size().y * 0.5);
            ui.painter().galley(text_pos, galley, text_color);

            if state.active {
                let bar_h = self.theme.sizes.active_tab_indicator_height;
                let indicator = Rect::from_min_max(
                    pos2(
                        tab_rect.left() + self.theme.spacing.xs,
                        tab_rect.bottom() - bar_h,
                    ),
                    pos2(tab_rect.right() - self.theme.spacing.xs, tab_rect.bottom()),
                );
                ui.painter()
                    .rect_filled(indicator, 0.0, self.theme.colors.accent);
            }
        }

        response
    }

    fn top_bar_right_ui(
        &mut self,
        tiles: &Tiles<String>,
        ui: &mut Ui,
        tile_id: TileId,
        tabs: &Tabs,
        _scroll_offset: &mut f32,
    ) {
        self.tab_container_ids.insert(tile_id);
        let r = self.theme.radius.md as u8;
        ui.painter().rect_filled(
            ui.max_rect(),
            CornerRadius {
                nw: r,
                ne: r,
                sw: 0,
                se: 0,
            },
            self.theme.colors.panel,
        );
        let active_view_id = tabs.active.and_then(|aid| match tiles.get(aid) {
            Some(Tile::Pane(view_id)) => Some(view_id.clone()),
            _ => None,
        });

        let Some(view_id) = active_view_id else {
            return;
        };

        let title = self.view_title(&view_id);
        let kind = self.view_kind(&view_id).to_owned();
        let btn_size = vec2(
            self.theme.sizes.icon_button_size,
            self.theme.sizes.icon_button_size,
        );

        ui.add_space(self.theme.spacing.xs);

        // Close button (rightmost in right-to-left layout).
        let close_label = format!("Close {title}");
        let close_resp = flat_icon_button(ui, self.theme, btn_size, &close_label, |p, r, c| {
            paint_close_icon(
                p,
                r,
                c,
                self.theme.sizes.tab_close_icon_size,
                self.theme.sizes.border_width * 1.25,
            );
        })
        .on_hover_text(&close_label);
        if close_resp.clicked() {
            self.actions.push(Action::CloseModule {
                view_id: view_id.clone(),
            });
        }

        ui.add_space(self.theme.spacing.xs * 0.5);

        // Module menu button (link group selector).
        let menu_label = format!("Module menu for {title}");
        let menu_resp = flat_icon_button(ui, self.theme, btn_size, &menu_label, |p, r, c| {
            paint_menu_dots(p, r, c, self.theme.sizes.border_width * 1.3);
        })
        .on_hover_text(&menu_label);

        let read_only = self.state.is_read_only();
        let current_group = self.view_link_group(&view_id).map(str::to_owned);
        let groups = self.state.workspace.layout.link_groups.clone();
        Popup::menu(&menu_resp).show(|ui| {
            ui.set_min_width(self.theme.sizes.account_combo_width);
            ui.label(
                RichText::new("Link group")
                    .font(self.theme.small_font())
                    .color(self.theme.colors.dim_text),
            );
            ui.add_enabled_ui(!read_only, |ui| {
                let unlinked_active = current_group.is_none();
                if ui
                    .selectable_label(
                        unlinked_active,
                        RichText::new("Unlinked").font(self.theme.text_font()),
                    )
                    .clicked()
                {
                    self.actions.push(Action::SetModuleLinkGroup {
                        view_id: view_id.clone(),
                        link_group: None,
                    });
                    ui.close();
                }
                ScrollArea::vertical()
                    .id_salt(("module_link_groups", &view_id))
                    .max_height(self.theme.sizes.search_list_height)
                    .show(ui, |ui| {
                        for group in &groups {
                            let is_active = current_group.as_deref() == Some(group.id.as_str());
                            let group_color = self.theme.parse_hex_color(&group.color);
                            let label = format!("Group {}", group.id);
                            let row = ui.horizontal(|ui| {
                                let (dot_rect, _) = ui.allocate_exact_size(
                                    vec2(
                                        self.theme.sizes.dot_radius * 2.0 + self.theme.spacing.xs,
                                        self.theme.sizes.table_row_height * 0.7,
                                    ),
                                    Sense::hover(),
                                );
                                paint_dot(
                                    ui.painter(),
                                    dot_rect.center(),
                                    self.theme.sizes.dot_radius,
                                    group_color,
                                );
                                ui.selectable_label(
                                    is_active,
                                    RichText::new(&label).font(self.theme.text_font()),
                                )
                            });
                            if row.inner.clicked() {
                                self.actions.push(Action::SetModuleLinkGroup {
                                    view_id: view_id.clone(),
                                    link_group: Some(group.id.clone()),
                                });
                                ui.close();
                            }
                        }
                    });
            });

            if can_follow_link_group(&kind) {
                ui.separator();
                ui.label(
                    RichText::new("New group")
                        .font(self.theme.small_font())
                        .color(self.theme.colors.dim_text),
                );
                ui.add_enabled_ui(!read_only, |ui| {
                    ui.horizontal(|ui| {
                        ui.spacing_mut().item_spacing.x = self.theme.spacing.xs;
                        let swatch =
                            vec2(self.theme.sizes.swatch_size, self.theme.sizes.swatch_size);
                        for token in self.theme.colors.link_group_palette {
                            let (rect, resp) = ui.allocate_exact_size(swatch, Sense::click());
                            let label = format!("New group, {}", token.name);
                            resp.widget_info(|| {
                                WidgetInfo::labeled(Role::Button, ui.is_enabled(), &label)
                            });
                            if ui.is_rect_visible(rect) {
                                if ui.is_enabled()
                                    && (resp.hovered() || resp.is_pointer_button_down_on())
                                {
                                    ui.painter().rect_filled(
                                        rect,
                                        self.theme.corner_radius_md(),
                                        self.theme.colors.raised,
                                    );
                                }
                                paint_dot(
                                    ui.painter(),
                                    rect.center(),
                                    self.theme.sizes.swatch_dot_radius,
                                    token.color,
                                );
                            }
                            let resp = resp.on_hover_text(&label);
                            if resp.clicked() {
                                self.actions.push(Action::CreateLinkGroup {
                                    view_id: view_id.clone(),
                                    color: Some(token.hex.to_owned()),
                                });
                                ui.close();
                            }
                        }
                    });
                });
            }
        });

        // Module-specific header controls (laid out to the left of the menu button in RTL).
        match kind.as_str() {
            "chart" if current_group.is_none() => {
                ui.add_space(self.theme.spacing.xs * 0.5);
                let choose_label = format!("Choose symbol for {title}");
                let choose_resp = ui
                    .add_enabled_ui(!read_only, |ui| {
                        flat_icon_button(ui, self.theme, btn_size, &choose_label, |p, r, c| {
                            paint_search_icon(
                                p,
                                r,
                                c,
                                self.theme.sizes.tab_close_icon_size,
                                self.theme.sizes.border_width * 1.25,
                            );
                        })
                        .on_hover_text(&choose_label)
                    })
                    .inner;
                if choose_resp.clicked() {
                    self.actions
                        .push(Action::OpenSymbolSearch(SymbolSearchTarget::BindView {
                            view_id: view_id.clone(),
                        }));
                }
            }
            "watchlist" => {
                ui.add_space(self.theme.spacing.xs * 0.5);
                let add_resp = ui
                    .add_enabled_ui(!read_only, |ui| {
                        flat_icon_button(
                            ui,
                            self.theme,
                            btn_size,
                            "Add symbol to watchlist",
                            |p, r, c| {
                                paint_plus_icon(
                                    p,
                                    r,
                                    c,
                                    self.theme.sizes.tab_close_icon_size,
                                    self.theme.sizes.border_width * 1.25,
                                );
                            },
                        )
                        .on_hover_text("Add symbol")
                    })
                    .inner;
                if add_resp.clicked() {
                    self.actions.push(Action::OpenSymbolSearch(
                        SymbolSearchTarget::AddToWatchlist {
                            view_id: view_id.clone(),
                        },
                    ));
                }
            }
            "positions" => {
                ui.add_space(self.theme.spacing.sm);
                let active = self.state.show_closed_positions;
                let resp = show_header_toggle_pill(ui, self.theme, "Closed", active)
                    .on_hover_text("Include closed positions");
                if resp.clicked() {
                    self.actions.push(Action::ToggleShowClosedPositions);
                }
            }
            "orders" => {
                ui.add_space(self.theme.spacing.sm);
                // RTL: draw All first so Working sits to its left.
                let all_resp = show_header_toggle_pill(
                    ui,
                    self.theme,
                    "All",
                    self.state.order_filter == OrderFilter::All,
                );
                if all_resp.clicked() {
                    self.actions.push(Action::SetOrderFilter(OrderFilter::All));
                }
                ui.add_space(self.theme.spacing.xs);
                let working_resp = show_header_toggle_pill(
                    ui,
                    self.theme,
                    "Working",
                    self.state.order_filter == OrderFilter::Working,
                );
                if working_resp.clicked() {
                    self.actions
                        .push(Action::SetOrderFilter(OrderFilter::Working));
                }
            }
            _ => {}
        }
    }

    fn paint_on_top_of_tile(
        &self,
        painter: &Painter,
        _style: &egui::Style,
        tile_id: TileId,
        rect: Rect,
    ) {
        if !self.tab_container_ids.contains(&tile_id) {
            return;
        }
        let header_y = rect.top() + self.theme.sizes.module_header_height;
        if header_y < rect.bottom() {
            painter.line_segment(
                [pos2(rect.left(), header_y), pos2(rect.right(), header_y)],
                self.theme.border_stroke(),
            );
        }
        painter.rect_stroke(
            rect,
            self.theme.corner_radius_md(),
            self.theme.border_stroke(),
            StrokeKind::Inside,
        );
    }

    fn on_edit(&mut self, edit_action: EditAction) {
        match edit_action {
            EditAction::TileDropped => {
                self.tile_dropped = true;
                self.dropped_view = self.dragged_view.clone();
            }
            EditAction::TileResized => self.tile_resized = true,
            EditAction::TabSelected => self.tab_selected = true,
            EditAction::TileDragged => {}
        }
    }
}

fn show_header_toggle_pill(ui: &mut Ui, theme: &Theme, label: &str, active: bool) -> Response {
    let text_color = if active {
        theme.colors.accent
    } else {
        theme.colors.dim_text
    };
    let fill = if active {
        theme.colors.accent.gamma_multiply(0.14)
    } else {
        Color32::TRANSPARENT
    };
    let galley = ui
        .painter()
        .layout_no_wrap(label.to_owned(), theme.small_font(), text_color);
    let width = galley.size().x + theme.spacing.md * 2.0;
    let (rect, resp) =
        ui.allocate_exact_size(vec2(width, theme.sizes.icon_button_size), Sense::click());
    resp.widget_info(|| WidgetInfo::selected(Role::Button, ui.is_enabled(), active, label));
    if ui.is_rect_visible(rect) {
        let bg = if active {
            fill
        } else if resp.hovered() {
            theme.colors.raised
        } else {
            Color32::TRANSPARENT
        };
        if bg != Color32::TRANSPARENT {
            ui.painter().rect_filled(rect, theme.corner_radius_md(), bg);
        }
        ui.painter().galley(
            pos2(
                rect.center().x - galley.size().x * 0.5,
                rect.center().y - galley.size().y * 0.5,
            ),
            galley,
            text_color,
        );
    }
    resp
}

fn paint_unknown_placeholder(ui: &mut Ui, theme: &Theme, kind: &str) {
    ui.centered_and_justified(|ui| {
        ui.vertical_centered(|ui| {
            ui.label(
                RichText::new(format!("Unknown module: {kind}"))
                    .font(theme.heading_font())
                    .color(theme.colors.warning),
            );
            ui.add_space(theme.spacing.xs);
            ui.label(
                RichText::new(module_placeholder_copy(kind))
                    .font(theme.small_font())
                    .color(theme.colors.dim_text),
            );
        });
    });
}
