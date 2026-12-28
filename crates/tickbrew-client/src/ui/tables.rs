use std::collections::BTreeMap;

use egui::{
    Align2, Color32, CornerRadius, FontId, Painter, Rect, Role, ScrollArea, Sense, Stroke, Ui,
    WidgetInfo, pos2, vec2,
};
use tickbrew_client_core::StreamStatus;

use crate::{
    rules::{
        BadgeTone, BannerTone, InstrumentIndex, OrderFilter, OrderStateTone, PnlSign,
        PriceDirection, SideTone, StreamBanner, TagChip, TagTone, ViewCache, account_link_banner,
        build_account_summary, build_watchlist_rows_indexed, parse_watchlist_symbols,
        stream_banner, worst_stream_banner,
    },
    state::{Action, AppState},
    theme::Theme,
    ui::{paint_close_icon, paint_dot},
};

/// Thin S6 status strip painted above rows when a stream is not `Current` or the account link
/// needs attention.
pub fn show_stream_banner(ui: &mut Ui, theme: &Theme, banner: &StreamBanner) {
    let (accent, fill, border) = match banner.tone {
        BannerTone::Quiet => (
            theme.colors.dim_text,
            theme.colors.raised,
            theme.border_stroke(),
        ),
        BannerTone::Warning => (
            theme.colors.warning,
            theme.colors.warning.gamma_multiply(0.14),
            Stroke::new(
                theme.sizes.border_width,
                theme.colors.warning.gamma_multiply(0.45),
            ),
        ),
        BannerTone::Error => (
            theme.colors.down,
            theme.colors.down.gamma_multiply(0.14),
            Stroke::new(
                theme.sizes.border_width,
                theme.colors.down.gamma_multiply(0.45),
            ),
        ),
    };

    let (rect, response) = ui.allocate_exact_size(
        vec2(ui.available_width(), theme.sizes.strip_height),
        Sense::hover(),
    );
    response
        .widget_info(|| WidgetInfo::labeled(Role::Label, ui.is_enabled(), banner.text.as_ref()));

    if ui.is_rect_visible(rect) {
        ui.painter().rect_filled(rect, 0.0, fill);
        ui.painter().line_segment(
            [
                pos2(rect.left(), rect.bottom()),
                pos2(rect.right(), rect.bottom()),
            ],
            border,
        );
        let dot_center = pos2(
            rect.left() + theme.spacing.md + theme.sizes.status_dot_radius,
            rect.center().y,
        );
        paint_dot(
            ui.painter(),
            dot_center,
            theme.sizes.status_dot_radius * 0.85,
            accent,
        );
        ui.painter().text(
            pos2(
                dot_center.x + theme.sizes.status_dot_radius + theme.spacing.sm,
                rect.center().y,
            ),
            Align2::LEFT_CENTER,
            banner.text.as_ref(),
            theme.small_font(),
            accent,
        );
    }

    response.on_hover_text(&banner.tooltip);
}

fn dim_color(color: Color32, dimmed: bool) -> Color32 {
    if dimmed {
        color.gamma_multiply(0.55)
    } else {
        color
    }
}

fn side_color(theme: &Theme, tone: SideTone, dimmed: bool) -> Color32 {
    let base = match tone {
        SideTone::Up => theme.colors.up,
        SideTone::Down => theme.colors.down,
        SideTone::Warning => theme.colors.warning,
        SideTone::Neutral => theme.colors.dim_text,
    };
    dim_color(base, dimmed)
}

fn pnl_color(theme: &Theme, sign: Option<PnlSign>, dimmed: bool) -> Color32 {
    let base = match sign {
        Some(PnlSign::Positive) => theme.colors.up,
        Some(PnlSign::Negative) => theme.colors.down,
        Some(PnlSign::Zero) => theme.colors.text,
        None => theme.colors.dim_text,
    };
    dim_color(base, dimmed)
}

fn order_state_color(theme: &Theme, tone: OrderStateTone, dimmed: bool) -> Color32 {
    let base = match tone {
        OrderStateTone::Up => theme.colors.up,
        OrderStateTone::Down => theme.colors.down,
        OrderStateTone::Warning => theme.colors.warning,
        OrderStateTone::Neutral => theme.colors.text,
    };
    dim_color(base, dimmed)
}

fn paint_tag_chip(
    painter: &Painter,
    theme: &Theme,
    left_x: f32,
    center_y: f32,
    max_x: f32,
    tag: &TagChip,
    dimmed: bool,
) -> f32 {
    let (fg, bg) = match tag.tone {
        TagTone::Accent => (
            dim_color(theme.colors.accent_text, dimmed),
            theme
                .colors
                .accent
                .gamma_multiply(if dimmed { 0.12 } else { 0.18 }),
        ),
        TagTone::Warning => (
            dim_color(theme.colors.warning, dimmed),
            theme
                .colors
                .warning
                .gamma_multiply(if dimmed { 0.10 } else { 0.16 }),
        ),
        TagTone::Neutral => (
            dim_color(theme.colors.dim_text, dimmed),
            theme
                .colors
                .raised
                .gamma_multiply(if dimmed { 0.65 } else { 1.0 }),
        ),
    };
    let galley = painter.layout_no_wrap(tag.label.clone(), theme.small_font(), fg);
    let pad_x = theme.spacing.sm;
    let w = galley.size().x + pad_x * 2.0;
    if left_x + w > max_x + theme.sizes.border_width {
        return left_x;
    }
    let h = theme.sizes.tag_height;
    let rect = Rect::from_min_size(pos2(left_x, center_y - h * 0.5), vec2(w, h));
    painter.rect_filled(rect, CornerRadius::same(theme.radius.sm as u8), bg);
    painter.galley(
        pos2(left_x + pad_x, center_y - galley.size().y * 0.5),
        galley,
        fg,
    );
    rect.right() + theme.spacing.xs
}

fn paint_clipped_text(
    painter: &Painter,
    clip: Rect,
    text: &str,
    font: FontId,
    color: Color32,
    right_align: bool,
    pad_x: f32,
) {
    let galley = painter.layout_no_wrap(text.to_owned(), font, color);
    let x = if right_align {
        (clip.right() - pad_x - galley.size().x).max(clip.left() + pad_x)
    } else {
        clip.left() + pad_x
    };
    let y = clip.center().y - galley.size().y * 0.5;
    painter
        .with_clip_rect(clip)
        .galley(pos2(x, y), galley, color);
}

struct ColumnSpec<'a> {
    title: &'a str,
    weight: f32,
    right_align: bool,
}

fn column_rects(row_rect: Rect, specs: &[ColumnSpec<'_>]) -> Vec<Rect> {
    let total_w: f32 = specs.iter().map(|c| c.weight).sum::<f32>().max(1.0);
    let mut x = row_rect.left();
    let mut out = Vec::with_capacity(specs.len());
    for (i, col) in specs.iter().enumerate() {
        let next_x = if i + 1 == specs.len() {
            row_rect.right()
        } else {
            x + row_rect.width() * (col.weight / total_w)
        };
        out.push(Rect::from_min_max(
            pos2(x, row_rect.top()),
            pos2(next_x, row_rect.bottom()),
        ));
        x = next_x;
    }
    out
}

fn show_table_header(ui: &mut Ui, theme: &Theme, specs: &[ColumnSpec<'_>]) {
    let (rect, _) = ui.allocate_exact_size(
        vec2(ui.available_width(), theme.sizes.table_row_height),
        Sense::hover(),
    );
    if ui.is_rect_visible(rect) {
        let rects = column_rects(rect, specs);
        for (col_rect, spec) in rects.iter().zip(specs.iter()) {
            paint_clipped_text(
                ui.painter(),
                *col_rect,
                spec.title,
                theme.small_font(),
                theme.colors.dim_text,
                spec.right_align,
                theme.spacing.md,
            );
        }
        ui.painter().line_segment(
            [
                pos2(rect.left(), rect.bottom()),
                pos2(rect.right(), rect.bottom()),
            ],
            theme.border_stroke(),
        );
    }
}

pub(crate) fn show_centered_message(ui: &mut Ui, theme: &Theme, message: &str) {
    let rect = ui.available_rect_before_wrap();
    let (_, resp) = ui.allocate_exact_size(
        rect.size()
            .max(vec2(theme.sizes.border_width, theme.sizes.table_row_height)),
        Sense::hover(),
    );
    resp.widget_info(|| WidgetInfo::labeled(Role::Label, ui.is_enabled(), message));
    if rect.height() >= theme.sizes.table_row_height {
        ui.painter().text(
            rect.center(),
            Align2::CENTER_CENTER,
            message,
            theme.small_font(),
            theme.colors.dim_text,
        );
    }
}

pub fn show_watchlist_module(
    ui: &mut Ui,
    theme: &Theme,
    state: &AppState,
    view_id: &str,
    now_secs: f64,
    cache: &mut ViewCache,
    actions: &mut Vec<Action>,
) {
    ui.spacing_mut().item_spacing.y = 0.0;

    let view = state
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.id == view_id);
    let view_settings = view.and_then(|v| v.settings.as_ref());
    let view_link_group = view.and_then(|v| v.link_group.clone());
    let bound_instrument = state.instrument_of_active_account(view_id);

    let Some(account) = state.selected_account.as_deref() else {
        show_centered_message(ui, theme, "No account selected");
        return;
    };

    let account_view = state.active_account_view();
    let empty_quotes = BTreeMap::new();
    let quotes = state.active_quotes().unwrap_or(&empty_quotes);

    let empty_index = InstrumentIndex::default();
    let index = match account_view {
        Some(av) => cache.instrument_index(&av.instruments.items),
        None => &empty_index,
    };
    let instruments_current = account_view.is_some_and(|v| v.instruments.status.is_current());
    let rows = build_watchlist_rows_indexed(
        view_settings,
        bound_instrument,
        account,
        index,
        instruments_current,
        quotes,
    );

    // Watchlist-wide strip covers only the instruments' status and a lost link; per-symbol
    // absence or quote faults are marked on that row only.
    let mut statuses: Vec<&StreamStatus> = Vec::new();
    if let Some(av) = account_view {
        statuses.push(&av.instruments.status);
    }
    for row in &rows {
        if let Some(qv) = quotes.get(&row.instrument_path)
            && matches!(qv.status, StreamStatus::LinkLost { .. })
        {
            statuses.push(&qv.status);
        }
    }
    let banner = worst_stream_banner(statuses);
    let dimmed = banner.is_some();

    if let Some(b) = &banner {
        show_stream_banner(ui, theme, b);
    }

    const COLS: &[ColumnSpec<'_>] = &[
        ColumnSpec {
            title: "Symbol",
            weight: 0.34,
            right_align: false,
        },
        ColumnSpec {
            title: "Bid",
            weight: 0.24,
            right_align: true,
        },
        ColumnSpec {
            title: "Ask",
            weight: 0.24,
            right_align: true,
        },
        ColumnSpec {
            title: "Spread",
            weight: 0.18,
            right_align: true,
        },
    ];
    show_table_header(ui, theme, COLS);

    if rows.is_empty() {
        if let Some(b) = &banner {
            // Never look like "empty watchlist" when stream truth is unknown.
            show_centered_message(ui, theme, b.text.as_ref());
        } else if account_view.is_none()
            || (account_view.is_some_and(|v| v.instruments.status == StreamStatus::Loading)
                && parse_watchlist_symbols(view_settings).is_none())
        {
            show_centered_message(ui, theme, "Loading...");
        } else {
            show_centered_message(ui, theme, "No symbols in watchlist");
        }
        return;
    }

    let row_h = theme.sizes.table_row_height;
    let close_slot = theme.sizes.icon_button_size;
    let row_sep = Stroke::new(
        theme.sizes.border_width,
        theme.colors.border.gamma_multiply(0.45),
    );

    ScrollArea::vertical()
        .id_salt(("watchlist_rows", view_id))
        .auto_shrink([false, false])
        .show_rows(ui, row_h, rows.len(), |ui, range| {
            ui.spacing_mut().item_spacing.y = 0.0;
            for idx in range {
                let row = &rows[idx];
                let (rect, _) =
                    ui.allocate_exact_size(vec2(ui.available_width(), row_h), Sense::hover());

                let remove_rect = Rect::from_min_max(
                    pos2(
                        rect.right() - close_slot - theme.spacing.xs,
                        rect.top() + theme.sizes.row_inset,
                    ),
                    pos2(
                        rect.right() - theme.spacing.xs,
                        rect.bottom() - theme.sizes.row_inset,
                    ),
                );

                // Interact with the main row (excluding remove button when hovered) and the remove button.
                let row_hovered = ui.rect_contains_pointer(rect);
                let remove_id = ui.make_persistent_id(("wl_rm", view_id, &row.symbol_key));
                let remove_resp = ui.interact(remove_rect, remove_id, Sense::click());
                remove_resp.widget_info(|| {
                    WidgetInfo::labeled(
                        Role::Button,
                        ui.is_enabled(),
                        format!("Remove {} from watchlist", row.symbol),
                    )
                });

                let row_click_rect = if row_hovered {
                    Rect::from_min_max(rect.min, pos2(remove_rect.left(), rect.bottom()))
                } else {
                    rect
                };
                let row_id = ui.make_persistent_id(("wl_row", view_id, &row.symbol_key));
                let row_resp = ui.interact(row_click_rect, row_id, Sense::click());
                row_resp.widget_info(|| {
                    WidgetInfo::selected(
                        Role::Button,
                        ui.is_enabled(),
                        row.is_bound,
                        &row.accessible_name,
                    )
                });

                if ui.is_rect_visible(rect) {
                    if row.is_bound {
                        ui.painter().rect_filled(
                            rect,
                            0.0,
                            theme.colors.accent.gamma_multiply(0.14),
                        );
                        ui.painter().rect_filled(
                            Rect::from_min_max(
                                rect.min,
                                pos2(rect.left() + theme.sizes.selection_bar_width, rect.bottom()),
                            ),
                            0.0,
                            theme.colors.accent,
                        );
                    } else if row_hovered {
                        ui.painter().rect_filled(rect, 0.0, theme.colors.raised);
                    }

                    let row_dimmed = dimmed || row.is_stale;
                    let cols = column_rects(rect, COLS);

                    // Bid & Ask flash tints.
                    let bid_flash = state
                        .quote_flashes
                        .bid_flash(&row.instrument_path, now_secs);
                    let ask_flash = state
                        .quote_flashes
                        .ask_flash(&row.instrument_path, now_secs);

                    let paint_flash_bg = |col_rect: Rect, flash: Option<(PriceDirection, f32)>| {
                        if let Some((dir, intensity)) = flash {
                            let c = match dir {
                                PriceDirection::Up => theme.colors.up,
                                PriceDirection::Down => theme.colors.down,
                            };
                            ui.painter().rect_filled(
                                col_rect.shrink(theme.sizes.border_width),
                                CornerRadius::same(theme.radius.sm as u8),
                                c.gamma_multiply(0.24 * intensity),
                            );
                        }
                    };
                    paint_flash_bg(cols[1], bid_flash);
                    paint_flash_bg(cols[2], ask_flash);

                    let sym_color = dim_color(theme.colors.text, row_dimmed);
                    let bid_color = match bid_flash {
                        Some((PriceDirection::Up, _)) => dim_color(theme.colors.up, row_dimmed),
                        Some((PriceDirection::Down, _)) => dim_color(theme.colors.down, row_dimmed),
                        None => dim_color(theme.colors.text, row_dimmed),
                    };
                    let ask_color = match ask_flash {
                        Some((PriceDirection::Up, _)) => dim_color(theme.colors.up, row_dimmed),
                        Some((PriceDirection::Down, _)) => dim_color(theme.colors.down, row_dimmed),
                        None => dim_color(theme.colors.text, row_dimmed),
                    };
                    let spread_color = dim_color(theme.colors.dim_text, row_dimmed);

                    if let Some(note) = &row.status_note {
                        let sym_galley = ui.painter().layout_no_wrap(
                            row.symbol.clone(),
                            theme.text_font(),
                            sym_color,
                        );
                        let left_x = cols[0].left() + theme.spacing.md;
                        ui.painter().with_clip_rect(cols[0]).galley(
                            pos2(left_x, cols[0].center().y - sym_galley.size().y * 0.5),
                            sym_galley.clone(),
                            sym_color,
                        );
                        let chip = TagChip {
                            label: note.text.to_string(),
                            tone: TagTone::Warning,
                        };
                        let _ = paint_tag_chip(
                            ui.painter(),
                            theme,
                            left_x + sym_galley.size().x + theme.spacing.sm,
                            cols[0].center().y,
                            cols[0].right() - theme.spacing.xs,
                            &chip,
                            false,
                        );
                    } else {
                        paint_clipped_text(
                            ui.painter(),
                            cols[0],
                            &row.symbol,
                            theme.text_font(),
                            sym_color,
                            false,
                            theme.spacing.md,
                        );
                    }
                    paint_clipped_text(
                        ui.painter(),
                        cols[1],
                        &row.bid,
                        theme.tabular_font(),
                        bid_color,
                        true,
                        theme.spacing.md,
                    );
                    paint_clipped_text(
                        ui.painter(),
                        cols[2],
                        &row.ask,
                        theme.tabular_font(),
                        ask_color,
                        true,
                        theme.spacing.md,
                    );

                    // Spread cell leaves room for the hover cross only while hovered.
                    let spread_clip = if row_hovered {
                        Rect::from_min_max(cols[3].min, pos2(remove_rect.left(), cols[3].bottom()))
                    } else {
                        cols[3]
                    };
                    paint_clipped_text(
                        ui.painter(),
                        spread_clip,
                        &row.spread,
                        theme.small_tabular_font(),
                        spread_color,
                        true,
                        theme.spacing.md,
                    );

                    if row_hovered {
                        if remove_resp.hovered() {
                            ui.painter().rect_filled(
                                remove_rect,
                                theme.corner_radius_md(),
                                theme.colors.border,
                            );
                        }
                        let icon_color = if remove_resp.hovered() {
                            theme.colors.text
                        } else {
                            theme.colors.dim_text
                        };
                        paint_close_icon(
                            ui.painter(),
                            remove_rect,
                            icon_color,
                            theme.sizes.tab_close_icon_size,
                            theme.sizes.border_width * 1.25,
                        );
                    }

                    ui.painter().line_segment(
                        [
                            pos2(rect.left(), rect.bottom()),
                            pos2(rect.right(), rect.bottom()),
                        ],
                        row_sep,
                    );
                }

                let row_resp = if let Some(note) = &row.status_note {
                    row_resp.on_hover_text(&note.tooltip)
                } else {
                    row_resp
                };
                if remove_resp.clicked() {
                    actions.push(Action::WatchlistRemoveSymbol {
                        view_id: view_id.to_owned(),
                        symbol_key: row.symbol_key.clone(),
                    });
                } else if row_resp.clicked() {
                    if let Some(group_id) = &view_link_group {
                        actions.push(Action::BindLinkGroup {
                            group_id: group_id.clone(),
                            instrument: Some(row.instrument_path.clone()),
                        });
                    } else {
                        actions.push(Action::BindView {
                            view_id: view_id.to_owned(),
                            instrument: Some(row.instrument_path.clone()),
                        });
                    }
                }
            }
        });
}

pub fn show_positions_module(ui: &mut Ui, theme: &Theme, state: &AppState, cache: &mut ViewCache) {
    ui.spacing_mut().item_spacing.y = 0.0;

    let Some(account_view) = state.active_account_view() else {
        if state.selected_account.is_some() {
            show_centered_message(ui, theme, "Loading...");
        } else {
            show_centered_message(ui, theme, "No account selected");
        }
        return;
    };

    let status = &account_view.positions.status;
    let stream_b = stream_banner(status);
    let link_b = if stream_b.is_none() {
        account_link_banner(account_view)
    } else {
        None
    };
    let active_banner = stream_b.as_ref().or(link_b.as_ref());
    let dimmed = stream_b.is_some() || link_b.as_ref().is_some_and(|b| b.tone != BannerTone::Quiet);

    if let Some(b) = active_banner {
        show_stream_banner(ui, theme, b);
    }

    const COLS: &[ColumnSpec<'_>] = &[
        ColumnSpec {
            title: "Symbol",
            weight: 0.22,
            right_align: false,
        },
        ColumnSpec {
            title: "Side",
            weight: 0.09,
            right_align: false,
        },
        ColumnSpec {
            title: "Qty",
            weight: 0.10,
            right_align: true,
        },
        ColumnSpec {
            title: "Avg Entry",
            weight: 0.12,
            right_align: true,
        },
        ColumnSpec {
            title: "Unrealized PnL",
            weight: 0.13,
            right_align: true,
        },
        ColumnSpec {
            title: "Realized PnL",
            weight: 0.12,
            right_align: true,
        },
        ColumnSpec {
            title: "Owner",
            weight: 0.10,
            right_align: false,
        },
        ColumnSpec {
            title: "Opened",
            weight: 0.12,
            right_align: true,
        },
    ];
    show_table_header(ui, theme, COLS);

    let (tz, today) = state.display_clock();
    let rows = cache.position_rows(
        &account_view.positions.items,
        state.show_closed_positions,
        &tz,
        today,
    );

    if rows.is_empty() {
        if let Some(b) = &stream_b {
            show_centered_message(ui, theme, b.text.as_ref());
        } else if *status == StreamStatus::Loading {
            show_centered_message(ui, theme, "Loading...");
        } else if state.show_closed_positions {
            show_centered_message(ui, theme, "No positions");
        } else {
            show_centered_message(ui, theme, "No open positions");
        }
        return;
    }

    let row_h = theme.sizes.table_row_height;
    let row_sep = Stroke::new(
        theme.sizes.border_width,
        theme.colors.border.gamma_multiply(0.45),
    );

    ScrollArea::vertical()
        .id_salt("positions_rows")
        .auto_shrink([false, false])
        .show_rows(ui, row_h, rows.len(), |ui, range| {
            ui.spacing_mut().item_spacing.y = 0.0;
            for idx in range {
                let row = &rows[idx];
                let (rect, resp) =
                    ui.allocate_exact_size(vec2(ui.available_width(), row_h), Sense::hover());
                resp.widget_info(|| {
                    WidgetInfo::labeled(Role::Label, ui.is_enabled(), &row.accessible_name)
                });

                if ui.is_rect_visible(rect) {
                    if resp.hovered() {
                        ui.painter().rect_filled(rect, 0.0, theme.colors.raised);
                    }
                    let cols = column_rects(rect, COLS);
                    let text_color = dim_color(theme.colors.text, dimmed);
                    let dim_txt = dim_color(theme.colors.dim_text, dimmed);

                    // Col 0: Symbol + kind tags (Virtual / Mixed / Unknown / Closed).
                    let sym_galley = ui.painter().layout_no_wrap(
                        row.symbol.clone(),
                        theme.text_font(),
                        text_color,
                    );
                    let mut cur_x = cols[0].left() + theme.spacing.md;
                    ui.painter().with_clip_rect(cols[0]).galley(
                        pos2(cur_x, cols[0].center().y - sym_galley.size().y * 0.5),
                        sym_galley.clone(),
                        text_color,
                    );
                    cur_x += sym_galley.size().x + theme.spacing.sm;
                    for tag in &row.kind_tags {
                        cur_x = paint_tag_chip(
                            ui.painter(),
                            theme,
                            cur_x,
                            cols[0].center().y,
                            cols[0].right() - theme.spacing.xs,
                            tag,
                            dimmed,
                        );
                    }

                    // Col 1: Side.
                    paint_clipped_text(
                        ui.painter(),
                        cols[1],
                        &row.side_label,
                        theme.text_font(),
                        side_color(theme, row.side_tone, dimmed),
                        false,
                        theme.spacing.md,
                    );
                    // Col 2: Quantity.
                    paint_clipped_text(
                        ui.painter(),
                        cols[2],
                        &row.quantity,
                        theme.tabular_font(),
                        text_color,
                        true,
                        theme.spacing.md,
                    );
                    // Col 3: Avg entry.
                    paint_clipped_text(
                        ui.painter(),
                        cols[3],
                        &row.avg_entry,
                        theme.tabular_font(),
                        text_color,
                        true,
                        theme.spacing.md,
                    );
                    // Col 4: Unrealized PnL.
                    paint_clipped_text(
                        ui.painter(),
                        cols[4],
                        &row.unrealized_pnl,
                        theme.tabular_font(),
                        pnl_color(theme, row.unrealized_sign, dimmed),
                        true,
                        theme.spacing.md,
                    );
                    // Col 5: Realized PnL.
                    paint_clipped_text(
                        ui.painter(),
                        cols[5],
                        &row.realized_pnl,
                        theme.tabular_font(),
                        pnl_color(theme, row.realized_sign, dimmed),
                        true,
                        theme.spacing.md,
                    );
                    // Col 6: Owner tag (only when not tickbrew).
                    if let Some(owner_tag) = &row.owner_tag {
                        let _ = paint_tag_chip(
                            ui.painter(),
                            theme,
                            cols[6].left() + theme.spacing.md,
                            cols[6].center().y,
                            cols[6].right() - theme.spacing.xs,
                            owner_tag,
                            dimmed,
                        );
                    }
                    // Col 7: Opened at.
                    paint_clipped_text(
                        ui.painter(),
                        cols[7],
                        &row.opened_at,
                        theme.small_tabular_font(),
                        dim_txt,
                        true,
                        theme.spacing.md,
                    );

                    ui.painter().line_segment(
                        [
                            pos2(rect.left(), rect.bottom()),
                            pos2(rect.right(), rect.bottom()),
                        ],
                        row_sep,
                    );
                }

                if let Some(tip) = &row.tooltip {
                    resp.on_hover_text(tip);
                }
            }
        });
}

pub fn show_orders_module(ui: &mut Ui, theme: &Theme, state: &AppState, cache: &mut ViewCache) {
    ui.spacing_mut().item_spacing.y = 0.0;

    let Some(account_view) = state.active_account_view() else {
        if state.selected_account.is_some() {
            show_centered_message(ui, theme, "Loading...");
        } else {
            show_centered_message(ui, theme, "No account selected");
        }
        return;
    };

    let stream_b = worst_stream_banner([
        &account_view.orders.status,
        &account_view.external_orders.status,
    ]);
    let link_b = if stream_b.is_none() {
        account_link_banner(account_view)
    } else {
        None
    };
    let active_banner = stream_b.as_ref().or(link_b.as_ref());
    let dimmed = stream_b.is_some() || link_b.as_ref().is_some_and(|b| b.tone != BannerTone::Quiet);

    if let Some(b) = active_banner {
        show_stream_banner(ui, theme, b);
    }

    const COLS: &[ColumnSpec<'_>] = &[
        ColumnSpec {
            title: "Time",
            weight: 0.13,
            right_align: false,
        },
        ColumnSpec {
            title: "Symbol",
            weight: 0.09,
            right_align: false,
        },
        ColumnSpec {
            title: "Side",
            weight: 0.06,
            right_align: false,
        },
        ColumnSpec {
            title: "Type",
            weight: 0.09,
            right_align: false,
        },
        ColumnSpec {
            title: "Qty",
            weight: 0.08,
            right_align: true,
        },
        ColumnSpec {
            title: "Filled",
            weight: 0.08,
            right_align: true,
        },
        ColumnSpec {
            title: "Price",
            weight: 0.10,
            right_align: true,
        },
        ColumnSpec {
            title: "Trigger",
            weight: 0.10,
            right_align: true,
        },
        ColumnSpec {
            title: "State",
            weight: 0.10,
            right_align: false,
        },
        ColumnSpec {
            title: "Tags",
            weight: 0.17,
            right_align: false,
        },
    ];
    show_table_header(ui, theme, COLS);

    let (tz, today) = state.display_clock();
    let rows = cache.order_rows(
        &account_view.orders.items,
        &account_view.external_orders.items,
        state.order_filter,
        &tz,
        today,
    );

    if rows.is_empty() {
        if let Some(b) = &stream_b {
            show_centered_message(ui, theme, b.text.as_ref());
        } else if !account_view.orders.status.is_current()
            || !account_view.external_orders.status.is_current()
        {
            show_centered_message(ui, theme, "Loading...");
        } else {
            let empty_msg = match state.order_filter {
                OrderFilter::Working => "No working orders",
                OrderFilter::All => "No orders",
            };
            show_centered_message(ui, theme, empty_msg);
        }
        return;
    }

    let row_h = theme.sizes.table_row_height;
    let row_sep = Stroke::new(
        theme.sizes.border_width,
        theme.colors.border.gamma_multiply(0.45),
    );

    ScrollArea::vertical()
        .id_salt("orders_rows")
        .auto_shrink([false, false])
        .show_rows(ui, row_h, rows.len(), |ui, range| {
            ui.spacing_mut().item_spacing.y = 0.0;
            for idx in range {
                let row = &rows[idx];
                let (rect, resp) =
                    ui.allocate_exact_size(vec2(ui.available_width(), row_h), Sense::hover());
                resp.widget_info(|| {
                    WidgetInfo::labeled(Role::Label, ui.is_enabled(), &row.accessible_name)
                });

                if ui.is_rect_visible(rect) {
                    if resp.hovered() {
                        ui.painter().rect_filled(rect, 0.0, theme.colors.raised);
                    }
                    let cols = column_rects(rect, COLS);
                    let text_color = dim_color(theme.colors.text, dimmed);
                    let dim_txt = dim_color(theme.colors.dim_text, dimmed);

                    paint_clipped_text(
                        ui.painter(),
                        cols[0],
                        &row.time,
                        theme.small_tabular_font(),
                        dim_txt,
                        false,
                        theme.spacing.md,
                    );
                    paint_clipped_text(
                        ui.painter(),
                        cols[1],
                        &row.symbol,
                        theme.text_font(),
                        text_color,
                        false,
                        theme.spacing.md,
                    );
                    paint_clipped_text(
                        ui.painter(),
                        cols[2],
                        &row.side_label,
                        theme.text_font(),
                        side_color(theme, row.side_tone, dimmed),
                        false,
                        theme.spacing.md,
                    );
                    paint_clipped_text(
                        ui.painter(),
                        cols[3],
                        &row.order_type,
                        theme.text_font(),
                        text_color,
                        false,
                        theme.spacing.md,
                    );
                    paint_clipped_text(
                        ui.painter(),
                        cols[4],
                        &row.quantity,
                        theme.tabular_font(),
                        text_color,
                        true,
                        theme.spacing.md,
                    );
                    paint_clipped_text(
                        ui.painter(),
                        cols[5],
                        &row.filled,
                        theme.tabular_font(),
                        dim_txt,
                        true,
                        theme.spacing.md,
                    );
                    paint_clipped_text(
                        ui.painter(),
                        cols[6],
                        &row.price,
                        theme.tabular_font(),
                        text_color,
                        true,
                        theme.spacing.md,
                    );
                    paint_clipped_text(
                        ui.painter(),
                        cols[7],
                        &row.trigger,
                        theme.tabular_font(),
                        dim_txt,
                        true,
                        theme.spacing.md,
                    );
                    paint_clipped_text(
                        ui.painter(),
                        cols[8],
                        &row.state,
                        theme.small_font(),
                        order_state_color(theme, row.state_tone, dimmed),
                        false,
                        theme.spacing.lg,
                    );

                    // Col 9: Custody / Outcome / External tags.
                    let mut tag_x = cols[9].left() + theme.spacing.md;
                    for tag in &row.tags {
                        tag_x = paint_tag_chip(
                            ui.painter(),
                            theme,
                            tag_x,
                            cols[9].center().y,
                            cols[9].right() - theme.spacing.xs,
                            tag,
                            dimmed,
                        );
                    }

                    ui.painter().line_segment(
                        [
                            pos2(rect.left(), rect.bottom()),
                            pos2(rect.right(), rect.bottom()),
                        ],
                        row_sep,
                    );
                }

                if let Some(tip) = &row.tooltip {
                    resp.on_hover_text(tip);
                }
            }
        });
}

pub fn show_account_module(ui: &mut Ui, theme: &Theme, state: &AppState) {
    ui.spacing_mut().item_spacing.y = 0.0;

    let selected_meta = state
        .selected_account
        .as_deref()
        .and_then(|sel| state.accounts.iter().find(|a| a.path == sel));
    let account_view = state.active_account_view();

    if selected_meta.is_none() && account_view.is_none() {
        show_centered_message(ui, theme, "No account selected");
        return;
    }

    let summary = build_account_summary(selected_meta, account_view);
    let dimmed = summary.banner.is_some();

    if let Some(b) = &summary.banner {
        show_stream_banner(ui, theme, b);
    }

    if summary.is_loading {
        show_centered_message(ui, theme, "Loading...");
        return;
    }

    let text_color = dim_color(theme.colors.text, dimmed);
    let link_state_color = match summary.link_state_tone {
        BadgeTone::Quiet => dim_color(theme.colors.text, dimmed),
        BadgeTone::Warning => dim_color(theme.colors.warning, dimmed),
    };
    let link_conn_color = side_color(theme, summary.link_connection_tone, dimmed);

    let left_items: [(&str, &str, bool, Color32); 5] = [
        ("Account", &summary.name, false, text_color),
        ("Broker", &summary.broker, false, text_color),
        ("Environment", &summary.environment, false, text_color),
        ("Currency", &summary.currency, false, text_color),
        ("Balance", &summary.balance, true, text_color),
    ];
    let right_items: [(&str, &str, bool, Color32); 4] = [
        ("Link state", &summary.link_state, false, link_state_color),
        (
            "Link connection",
            &summary.link_connection,
            false,
            link_conn_color,
        ),
        ("Open positions", &summary.open_positions, true, text_color),
        ("Working orders", &summary.working_orders, true, text_color),
    ];

    ScrollArea::vertical()
        .id_salt("account_overview")
        .auto_shrink([false, false])
        .show(ui, |ui| {
            let area = ui.available_rect_before_wrap();
            let col_gap = theme.spacing.xl * 2.5;
            let row_h = theme.sizes.table_row_height;
            let col_w = ((area.width() - col_gap - theme.spacing.lg * 2.0) * 0.5).clamp(
                theme.sizes.account_col_min_width,
                theme.sizes.account_col_max_width,
            );
            let row_sep = Stroke::new(
                theme.sizes.border_width,
                theme.colors.border.gamma_multiply(0.45),
            );

            ui.add_space(theme.spacing.sm);
            ui.horizontal(|ui| {
                ui.add_space(theme.spacing.lg);

                let paint_column = |ui: &mut Ui, items: &[(&str, &str, bool, Color32)]| {
                    ui.vertical(|ui| {
                        ui.set_width(col_w);
                        ui.spacing_mut().item_spacing.y = 0.0;
                        for &(label, value, is_numeric, val_color) in items {
                            let (rect, resp) =
                                ui.allocate_exact_size(vec2(col_w, row_h), Sense::hover());
                            let acc = format!("{label}: {value}");
                            resp.widget_info(|| {
                                WidgetInfo::labeled(Role::Label, ui.is_enabled(), &acc)
                            });
                            if ui.is_rect_visible(rect) {
                                paint_clipped_text(
                                    ui.painter(),
                                    rect,
                                    label,
                                    theme.small_font(),
                                    theme.colors.dim_text,
                                    false,
                                    theme.spacing.xs,
                                );
                                let val_font = if is_numeric {
                                    theme.tabular_font()
                                } else {
                                    theme.text_font()
                                };
                                paint_clipped_text(
                                    ui.painter(),
                                    rect,
                                    value,
                                    val_font,
                                    val_color,
                                    true,
                                    theme.spacing.xs,
                                );
                                ui.painter().line_segment(
                                    [
                                        pos2(rect.left(), rect.bottom()),
                                        pos2(rect.right(), rect.bottom()),
                                    ],
                                    row_sep,
                                );
                            }
                        }
                    });
                };

                paint_column(ui, &left_items);
                ui.add_space(col_gap);
                paint_column(ui, &right_items);
            });
        });
}
