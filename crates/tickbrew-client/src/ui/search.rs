use egui::{
    Align2, Area, Frame, Id, Key, Margin, Modifiers, Order, Rect, RichText, Role, ScrollArea,
    Sense, StrokeKind, TextEdit, Ui, WidgetInfo, pos2, vec2,
};

use crate::{
    rules::{
        SYMBOL_SEARCH_LIMIT, ViewCache, account_of_instrument, canonical_instrument_path,
        instrument_key, kind_symbol_of_instrument, stream_banner,
    },
    state::{Action, AppState, SymbolSearchTarget, module_title},
    theme::Theme,
};

pub fn show(
    ui: &mut Ui,
    state: &mut AppState,
    theme: &Theme,
    cache: &mut ViewCache,
    actions: &mut Vec<Action>,
) {
    if state.symbol_search.is_none() {
        return;
    }

    let instruments = state
        .active_account_view()
        .map(|v| std::sync::Arc::clone(&v.instruments.items))
        .unwrap_or_default();
    let inst_status = state
        .active_account_view()
        .map(|v| v.instruments.status.clone());

    let read_only = state.is_read_only();
    let target_invalid_msg = if read_only {
        Some("Workspace is read-only")
    } else {
        match state.symbol_search.as_ref().map(|s| &s.target) {
            Some(SymbolSearchTarget::BindLinkGroup { group_id }) => {
                if state
                    .workspace
                    .layout
                    .link_groups
                    .iter()
                    .any(|g| g.id == *group_id)
                {
                    None
                } else {
                    Some("No link group in workspace")
                }
            }
            Some(SymbolSearchTarget::BindView { view_id }) => match state
                .workspace
                .layout
                .views
                .iter()
                .find(|v| v.id == *view_id)
            {
                None => Some("Module is no longer open"),
                Some(v) if v.link_group.is_some() => Some("Module is linked to a group"),
                Some(_) => None,
            },
            Some(SymbolSearchTarget::AddToWatchlist { view_id }) => {
                if state
                    .workspace
                    .layout
                    .views
                    .iter()
                    .any(|v| v.id == *view_id)
                {
                    None
                } else {
                    Some("Module is no longer open")
                }
            }
            None => None,
        }
    };
    let target_invalid = target_invalid_msg.is_some();

    let heading = match state.symbol_search.as_ref().map(|s| &s.target) {
        Some(SymbolSearchTarget::BindLinkGroup { group_id }) => {
            format!("Symbol search · Link group {group_id}")
        }
        Some(SymbolSearchTarget::BindView { view_id }) => {
            let title = state
                .workspace
                .layout
                .views
                .iter()
                .find(|v| v.id == *view_id)
                .map(|v| module_title(&v.kind))
                .unwrap_or_else(|| "Module".to_owned());
            format!("Symbol search · {title}")
        }
        Some(SymbolSearchTarget::AddToWatchlist { .. }) | None => {
            "Add symbol to Watchlist".to_owned()
        }
    };

    let screen = ui.ctx().content_rect();
    let mut should_close = false;
    let mut chosen: Option<(SymbolSearchTarget, String, String)> = None;

    // Backdrop scrim: clicking outside closes the search.
    Area::new(Id::unique("tickbrew_symbol_search_scrim"))
        .order(Order::Middle)
        .fixed_pos(screen.min)
        .show(ui.ctx(), |ui| {
            let (rect, resp) = ui.allocate_exact_size(screen.size(), Sense::click());
            ui.painter().rect_filled(rect, 0.0, theme.colors.scrim);
            if resp.clicked() {
                should_close = true;
            }
        });

    let card_frame = Frame::NONE
        .fill(theme.colors.panel)
        .stroke(theme.border_stroke())
        .corner_radius(theme.corner_radius_lg())
        .inner_margin(Margin::same(theme.spacing.lg as i8));

    Area::new(Id::unique("tickbrew_symbol_search_modal"))
        .order(Order::Foreground)
        .anchor(
            Align2::CENTER_TOP,
            vec2(0.0, theme.sizes.top_bar_height + theme.spacing.xl),
        )
        .show(ui.ctx(), |ui| {
            card_frame.show(ui, |ui| {
                ui.set_width(theme.sizes.search_card_width);

                let Some(search) = state.symbol_search.as_mut() else {
                    return;
                };

                // Consume navigation & dismissal keys before TextEdit so keyboard control works
                // reliably while typing.
                let esc = ui.input_mut(|i| i.consume_key(Modifiers::NONE, Key::Escape));
                let down = ui.input_mut(|i| i.consume_key(Modifiers::NONE, Key::ArrowDown));
                let up = ui.input_mut(|i| i.consume_key(Modifiers::NONE, Key::ArrowUp));
                let enter = ui.input_mut(|i| i.consume_key(Modifiers::NONE, Key::Enter));

                if esc {
                    should_close = true;
                    return;
                }

                ui.vertical(|ui| {
                    ui.spacing_mut().item_spacing.y = theme.spacing.md;

                    ui.label(
                        RichText::new(&heading)
                            .font(theme.heading_font())
                            .color(theme.colors.text),
                    );

                    let prev_query = search.query.clone();
                    let edit = ui.add_sized(
                        vec2(ui.available_width(), theme.sizes.input_height),
                        TextEdit::singleline(&mut search.query)
                            .font(theme.text_font())
                            .hint_text("Type symbol or description...")
                            .background_color(theme.colors.input_bg),
                    );
                    edit.widget_info(|| {
                        WidgetInfo::labeled(Role::TextInput, ui.is_enabled(), "Search symbols")
                    });
                    ui.painter().rect_stroke(
                        edit.rect,
                        theme.corner_radius_md(),
                        theme.border_stroke(),
                        StrokeKind::Inside,
                    );
                    if search.just_opened || down || up {
                        edit.request_focus();
                        search.just_opened = false;
                    }
                    if search.query != prev_query {
                        search.selected_index = 0;
                    }

                    if let Some(msg) = target_invalid_msg {
                        ui.label(
                            RichText::new(msg)
                                .font(theme.small_font())
                                .color(theme.colors.warning),
                        );
                    }

                    let hits = cache.search_hits(&instruments, &search.query, SYMBOL_SEARCH_LIMIT);

                    if !hits.is_empty() {
                        if down {
                            search.selected_index = (search.selected_index + 1).min(hits.len() - 1);
                        }
                        if up {
                            search.selected_index = search.selected_index.saturating_sub(1);
                        }
                        search.selected_index = search.selected_index.min(hits.len() - 1);

                        if enter && !target_invalid {
                            let entry = &hits[search.selected_index];
                            let key = kind_symbol_of_instrument(&entry.path)
                                .map(str::to_owned)
                                .unwrap_or_else(|| instrument_key(&entry.kind, &entry.symbol));
                            chosen = Some((search.target.clone(), entry.path.clone(), key));
                            should_close = true;
                        }
                    } else {
                        search.selected_index = 0;
                    }

                    if let Some(status) = &inst_status
                        && let Some(banner) = stream_banner(status)
                    {
                        crate::ui::tables::show_stream_banner(ui, theme, &banner);
                    }

                    if hits.is_empty() {
                        let empty_msg = match &inst_status {
                            Some(tickbrew_client_core::StreamStatus::Loading) | None => {
                                "Loading..."
                            }
                            Some(s) if s.is_fault() => "Instruments unavailable",
                            _ if search.query.trim().is_empty() => "No instruments available",
                            _ => "No matching instruments",
                        };
                        ui.add_space(theme.spacing.sm);
                        ui.label(
                            RichText::new(empty_msg)
                                .font(theme.small_font())
                                .color(theme.colors.dim_text),
                        );
                    } else {
                        let row_h = theme.sizes.table_row_height;
                        let selected_idx = search.selected_index;
                        let target = search.target.clone();
                        let list_h =
                            (hits.len() as f32 * row_h).min(theme.sizes.search_list_height);

                        ScrollArea::vertical()
                            .id_salt("tickbrew_symbol_search_results")
                            .max_height(list_h)
                            .auto_shrink([false, false])
                            .show_rows(ui, row_h, hits.len(), |ui, range| {
                                ui.spacing_mut().item_spacing.y = 0.0;
                                for idx in range {
                                    let entry = &hits[idx];
                                    let is_selected = idx == selected_idx;
                                    let (rect, resp) = ui.allocate_exact_size(
                                        vec2(ui.available_width(), row_h),
                                        Sense::click(),
                                    );
                                    let desc = entry.description.as_deref().unwrap_or("");
                                    let acc = if desc.is_empty() {
                                        format!("{} ({})", entry.symbol, entry.kind)
                                    } else {
                                        format!("{} ({}) — {}", entry.symbol, entry.kind, desc)
                                    };
                                    resp.widget_info(|| {
                                        WidgetInfo::selected(
                                            Role::Button,
                                            ui.is_enabled(),
                                            is_selected,
                                            &acc,
                                        )
                                    });

                                    if ui.is_rect_visible(rect) {
                                        if is_selected {
                                            ui.painter().rect_filled(
                                                rect,
                                                theme.corner_radius_md(),
                                                theme.colors.accent.gamma_multiply(0.16),
                                            );
                                            let bar = Rect::from_min_max(
                                                rect.min,
                                                pos2(
                                                    rect.left() + theme.sizes.selection_bar_width,
                                                    rect.bottom(),
                                                ),
                                            );
                                            ui.painter().rect_filled(bar, 0.0, theme.colors.accent);
                                        } else if resp.hovered() {
                                            ui.painter().rect_filled(
                                                rect,
                                                theme.corner_radius_md(),
                                                theme.colors.raised,
                                            );
                                        }

                                        let sym_galley = ui.painter().layout_no_wrap(
                                            entry.symbol.clone(),
                                            theme.text_font(),
                                            theme.colors.text,
                                        );
                                        let left_x = rect.left() + theme.spacing.md;
                                        ui.painter().galley(
                                            pos2(
                                                left_x,
                                                rect.center().y - sym_galley.size().y * 0.5,
                                            ),
                                            sym_galley,
                                            theme.colors.text,
                                        );

                                        let kind_galley = ui.painter().layout_no_wrap(
                                            entry.kind.to_ascii_uppercase(),
                                            theme.small_font(),
                                            theme.colors.dim_text,
                                        );
                                        let kind_x =
                                            rect.right() - theme.spacing.md - kind_galley.size().x;
                                        ui.painter().galley(
                                            pos2(
                                                kind_x,
                                                rect.center().y - kind_galley.size().y * 0.5,
                                            ),
                                            kind_galley,
                                            theme.colors.dim_text,
                                        );

                                        if !desc.is_empty() {
                                            let desc_left =
                                                left_x + theme.sizes.search_symbol_col_width;
                                            let desc_right = kind_x - theme.spacing.md;
                                            if desc_right
                                                > desc_left + theme.sizes.search_desc_min_width
                                            {
                                                let clip = Rect::from_min_max(
                                                    pos2(desc_left, rect.top()),
                                                    pos2(desc_right, rect.bottom()),
                                                );
                                                let desc_galley = ui.painter().layout_no_wrap(
                                                    desc.to_owned(),
                                                    theme.small_font(),
                                                    theme.colors.dim_text,
                                                );
                                                ui.painter().with_clip_rect(clip).galley(
                                                    pos2(
                                                        desc_left,
                                                        rect.center().y
                                                            - desc_galley.size().y * 0.5,
                                                    ),
                                                    desc_galley,
                                                    theme.colors.dim_text,
                                                );
                                            }
                                        }
                                    }

                                    if resp.clicked() && !target_invalid {
                                        let key = kind_symbol_of_instrument(&entry.path)
                                            .map(str::to_owned)
                                            .unwrap_or_else(|| {
                                                instrument_key(&entry.kind, &entry.symbol)
                                            });
                                        chosen = Some((target.clone(), entry.path.clone(), key));
                                        should_close = true;
                                    }
                                }
                            });
                    }

                    ui.horizontal(|ui| {
                        ui.label(
                            RichText::new("Arrows to navigate · Enter to select · Esc to close")
                                .font(theme.small_font())
                                .color(theme.colors.dim_text),
                        );
                    });
                });
            });
        });

    if let Some((target, path, key)) = chosen {
        match target {
            SymbolSearchTarget::BindLinkGroup { group_id } => {
                let instrument = match state.selected_account.as_deref() {
                    Some(acc) if account_of_instrument(&path) != Some(acc) => {
                        canonical_instrument_path(acc, &key)
                    }
                    _ => path,
                };
                actions.push(Action::BindLinkGroup {
                    group_id,
                    instrument: Some(instrument),
                });
            }
            SymbolSearchTarget::BindView { view_id } => {
                let instrument = match state.selected_account.as_deref() {
                    Some(acc) if account_of_instrument(&path) != Some(acc) => {
                        canonical_instrument_path(acc, &key)
                    }
                    _ => path,
                };
                actions.push(Action::BindView {
                    view_id,
                    instrument: Some(instrument),
                });
            }
            SymbolSearchTarget::AddToWatchlist { view_id } => {
                actions.push(Action::WatchlistAddSymbol {
                    view_id,
                    symbol_key: key,
                });
            }
        }
    }

    if should_close {
        actions.push(Action::CloseSymbolSearch);
    }
}
