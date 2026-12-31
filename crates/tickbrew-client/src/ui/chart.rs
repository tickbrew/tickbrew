//! The chart module: the bars of the link group's instrument, its legend, the last bid and the prices of the selected
//! account. It only shows: there is no control here that trades.

use std::collections::HashMap;

use egui::{
    Align2, Color32, FontId, Id, Rect, Role, Sense, Stroke, StrokeKind, Ui, UiBuilder, WidgetInfo,
    pos2, vec2,
};
use jiff::tz::TimeZone;
use rust_decimal::Decimal;
use tickbrew_client_core::{BarsView, StreamStatus, View};

use crate::{
    adapter::{ChartLook, ChartPane, Drawn, MarkStyle, PriceMark, RangeCheck},
    rules::{
        ChartLine, SideTone, account_link_banner_with_engine, account_of_instrument, bar_legend,
        bar_precision, bars_since_text, chart_lines_with_engine, decode_segment, interval_ns,
        stream_banner,
    },
    state::{Action, AppState, display_symbol},
    theme::{Theme, ThemeMode},
    ui::tables::{show_centered_message, show_stream_banner},
};

struct Slot {
    instrument: String,
    interval_ns: u64,
    pane: ChartPane,
}

/// The charts on screen, one per view, so each keeps its own zoom.
#[derive(Default)]
pub struct Charts(HashMap<String, Slot>);

/// Returns `(instrument, bars)` when `view_id` is a chart view that currently has non-empty bars
/// at the active interval for the selected account.
pub fn active_chart_bars<'a>(
    state: &'a AppState,
    view_id: &str,
) -> Option<(&'a str, &'a BarsView)> {
    let view = state
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.id == view_id && v.kind == "chart")?;
    let instrument = state.workspace.instrument_of(&view.id)?;
    let account = state.selected_account.as_deref()?;
    let account_view = state.active_account_view();
    let entry = account_view.and_then(|v| {
        v.instruments
            .items
            .iter()
            .find(|entry| entry.path == instrument)
    });
    let absent = account_of_instrument(instrument) != Some(account)
        || account_view.is_some_and(|v| v.instruments.status.is_current() && entry.is_none());
    if absent {
        return None;
    }
    let expected_interval = interval_ns(&state.interval);
    let bars = state
        .active_bars(instrument)
        .filter(|bars| bars.interval_ns == expected_interval)
        .filter(|bars| !bars.bars.is_empty())?;
    Some((instrument, bars))
}

impl Charts {
    pub fn retain(&mut self, views: &[View]) {
        self.0.retain(|id, _| {
            views
                .iter()
                .any(|view| view.id == *id && view.kind == "chart")
        });
    }

    /// Synchronizes every chart pane with `state` without drawing, so hidden windows and control
    /// channel operations (`read`, `watch`, `set_range`, `follow_latest`) operate on up-to-date bars.
    ///
    /// Panes are kept while their view exists and is a chart so temporary loss of bars or session
    /// never discards zoom/scroll; a pane is replaced only when bars are present for a different
    /// instrument or interval.
    pub fn sync_from_state(&mut self, state: &AppState, theme: &Theme) {
        self.retain(&state.workspace.layout.views);
        let (tz, _) = state.display_clock();
        let utc = tz == TimeZone::UTC;
        let engine_lost = state.is_engine_down();

        for view in &state.workspace.layout.views {
            if view.kind != "chart" {
                continue;
            }
            let Some((instrument, bars)) = active_chart_bars(state, &view.id) else {
                continue;
            };
            let quote_banner = state
                .active_quotes()
                .and_then(|q| q.get(instrument))
                .and_then(|q| stream_banner(&q.status));
            let bars_old = quote_banner.is_some() || engine_lost;
            let interval = bars.interval_ns;
            let slot = self
                .0
                .entry(view.id.clone())
                .and_modify(|slot| {
                    if slot.instrument != instrument || slot.interval_ns != interval {
                        slot.instrument = instrument.to_owned();
                        slot.interval_ns = interval;
                        let mut pane = ChartPane::new(utc);
                        pane.set_interval_ns(interval);
                        slot.pane = pane;
                    }
                })
                .or_insert_with(|| {
                    let mut pane = ChartPane::new(utc);
                    pane.set_interval_ns(interval);
                    Slot {
                        instrument: instrument.to_owned(),
                        interval_ns: interval,
                        pane,
                    }
                });
            slot.pane.sync_bars(&bars.bars, &look(theme, bars_old));
        }
    }

    fn active_slot(&self, state: &AppState, view_id: &str) -> Option<&Slot> {
        let (instrument, bars) = active_chart_bars(state, view_id)?;
        let slot = self.0.get(view_id)?;
        (slot.instrument == instrument && slot.interval_ns == bars.interval_ns).then_some(slot)
    }

    fn active_slot_mut(&mut self, state: &AppState, view_id: &str) -> Option<&mut Slot> {
        let (instrument, bars) = active_chart_bars(state, view_id)?;
        let interval_ns = bars.interval_ns;
        let slot = self.0.get_mut(view_id)?;
        (slot.instrument == instrument && slot.interval_ns == interval_ns).then_some(slot)
    }

    pub fn has_bars(&self, state: &AppState, view_id: &str) -> bool {
        self.active_slot(state, view_id)
            .and_then(|slot| slot.pane.visible_time_range())
            .is_some()
    }

    pub fn visible_range(&self, state: &AppState, view_id: &str) -> Option<(u64, u64)> {
        self.active_slot(state, view_id)?.pane.visible_time_range()
    }

    pub fn at_latest(&self, state: &AppState, view_id: &str) -> Option<bool> {
        Some(self.active_slot(state, view_id)?.pane.at_latest())
    }

    pub fn check_range(
        &self,
        state: &AppState,
        view_id: &str,
        from_ns: u64,
        to_ns: u64,
    ) -> Option<RangeCheck> {
        Some(
            self.active_slot(state, view_id)?
                .pane
                .check_visible_time_range(from_ns, to_ns),
        )
    }

    pub fn set_range(&mut self, state: &AppState, view_id: &str, from_ns: u64, to_ns: u64) -> bool {
        self.active_slot_mut(state, view_id)
            .is_some_and(|slot| slot.pane.set_visible_time_range(from_ns, to_ns))
    }

    pub fn follow_latest(&mut self, state: &AppState, view_id: &str) -> bool {
        let Some(slot) = self.active_slot_mut(state, view_id) else {
            return false;
        };
        slot.pane.follow_latest();
        true
    }

    /// The zoom of one chart, in bar slots in sight.
    pub fn visible_bars(&self, view_id: &str) -> Option<f32> {
        Some(self.0.get(view_id)?.pane.visible_bars())
    }

    /// Where on screen the bar at `index` of one chart was drawn.
    pub fn bar_x(&self, view_id: &str, index: usize) -> Option<f32> {
        Some(self.0.get(view_id)?.pane.bar_x(index))
    }
}

fn look(theme: &Theme, old: bool) -> ChartLook {
    let c = &theme.colors;
    ChartLook {
        dark: theme.mode == ThemeMode::Dark,
        background: c.panel,
        grid: c.chart_grid,
        text: c.dim_text,
        crosshair: c.dim_text,
        label_background: c.crosshair_label_bg,
        label_text: c.crosshair_label_text,
        up: faded(c.up, old),
        down: faded(c.down, old),
        axis_font_size: theme.fonts.small_size,
    }
}

fn faded(color: Color32, old: bool) -> Color32 {
    if old {
        color.gamma_multiply(0.45)
    } else {
        color
    }
}

fn line_mark(theme: &Theme, line: &ChartLine) -> PriceMark {
    let color = match line.tone {
        SideTone::Up => theme.colors.up,
        SideTone::Down => theme.colors.down,
        SideTone::Warning => theme.colors.warning,
        SideTone::Neutral => theme.colors.dim_text,
    };
    PriceMark {
        price: line.price,
        title: Some(line.title.clone()),
        color: faded(color, line.old),
        style: if line.unsettled {
            MarkStyle::Dotted
        } else {
            MarkStyle::Solid
        },
    }
}

/// One row of the legend: painted over the chart, named for accessibility, and taking no clicks.
/// Returns the painted background rect (including horizontal padding).
fn legend_row(
    ui: &mut Ui,
    theme: &Theme,
    id: Id,
    pos: egui::Pos2,
    text: &str,
    font: FontId,
    color: Color32,
) -> Rect {
    let galley = ui.painter().layout_no_wrap(text.to_owned(), font, color);
    let rect = Rect::from_min_size(pos, galley.size());
    let bg = rect.expand2(vec2(theme.spacing.xs, 0.0));
    ui.painter()
        .rect_filled(bg, theme.radius.sm, theme.colors.panel);
    ui.painter().galley(pos, galley, color);
    ui.interact(rect, id, Sense::hover())
        .widget_info(|| WidgetInfo::labeled(Role::Label, true, text));
    bg
}

/// Chooses a readable rect inside `plot` for a price-line label at `line_y` that never overlaps
/// `occupied` (the legend and previously placed line labels): tries left side on the line first,
/// then right side on the line, then below the legend.
fn place_line_label(
    plot: Rect,
    legend: Rect,
    line_y: f32,
    size: egui::Vec2,
    pad_x: f32,
    gap_y: f32,
    occupied: &[Rect],
) -> Rect {
    let min_x = plot.left() + pad_x;
    let max_x = (plot.right() - pad_x - size.x).max(min_x);
    let min_y = plot.top() + 2.0;
    let max_y = (plot.bottom() - size.y - 2.0).max(min_y);

    let above_y = line_y - size.y - 2.0;
    let line_label_y = if above_y >= min_y {
        above_y.min(max_y)
    } else {
        (line_y + 2.0).clamp(min_y, max_y)
    };

    let fits = |candidate: Rect| {
        let padded = candidate.expand(1.5);
        !occupied.iter().any(|occ| occ.intersects(padded))
    };

    // 1. Default: left edge on the line itself.
    let left_cand = Rect::from_min_size(pos2(min_x, line_label_y), size);
    if fits(left_cand) {
        return left_cand;
    }

    // 2. Other side (right edge of the plot) on the same line.
    let right_cand = Rect::from_min_size(pos2(max_x, line_label_y), size);
    if fits(right_cand) {
        return right_cand;
    }

    // 3. Below the legend (stepping past any already-placed labels).
    let mut y = (legend.bottom() + gap_y).clamp(min_y, max_y);
    for _ in 0..=occupied.len() {
        let cand = Rect::from_min_size(pos2(min_x, y), size);
        if let Some(hit) = occupied.iter().find(|occ| occ.intersects(cand.expand(1.5))) {
            y = (hit.bottom() + gap_y).min(max_y);
        } else {
            return cand;
        }
    }
    Rect::from_min_size(pos2(min_x, y), size)
}

pub fn show(
    ui: &mut Ui,
    theme: &Theme,
    state: &AppState,
    view_id: &str,
    rect: Rect,
    charts: &mut Charts,
    actions: &mut Vec<Action>,
) {
    ui.scope_builder(
        UiBuilder::new().max_rect(rect).id_salt(("chart", view_id)),
        |ui| {
            ui.set_clip_rect(rect.intersect(ui.clip_rect()));
            show_in(ui, theme, state, view_id, rect, charts, actions);
        },
    );
}

fn show_in(
    ui: &mut Ui,
    theme: &Theme,
    state: &AppState,
    view_id: &str,
    rect: Rect,
    charts: &mut Charts,
    actions: &mut Vec<Action>,
) {
    ui.spacing_mut().item_spacing.y = 0.0;
    let Some(instrument) = state.workspace.instrument_of(view_id) else {
        if state.is_view_pending_rebind(view_id) {
            if let Some(banner) = state
                .active_account_view()
                .and_then(|v| stream_banner(&v.instruments.status))
            {
                show_stream_banner(ui, theme, &banner);
                let mut body = rect;
                body.min.y += theme.sizes.strip_height;
                ui.scope_builder(UiBuilder::new().max_rect(body), |ui| {
                    show_centered_message(ui, theme, banner.text.as_ref());
                });
            } else {
                show_centered_message(ui, theme, "Loading...");
            }
            return;
        }
        let is_unlinked = state
            .workspace
            .layout
            .views
            .iter()
            .find(|v| v.id == view_id)
            .is_some_and(|v| v.link_group.is_none());
        let empty_msg = if is_unlinked {
            "No instrument - use the search button in the chart header to choose a symbol"
        } else {
            "No instrument - choose a symbol in the top bar"
        };
        show_centered_message(ui, theme, empty_msg);
        return;
    };
    let Some(account) = state.selected_account.as_deref() else {
        show_centered_message(ui, theme, "No account selected");
        return;
    };
    let account_view = state.active_account_view();
    if account_of_instrument(instrument) != Some(account) && state.is_pending_account_rebind() {
        if let Some(banner) = account_view.and_then(|v| stream_banner(&v.instruments.status)) {
            show_stream_banner(ui, theme, &banner);
            let mut body = rect;
            body.min.y += theme.sizes.strip_height;
            ui.scope_builder(UiBuilder::new().max_rect(body), |ui| {
                let r = ui.available_rect_before_wrap();
                let (_, resp) = ui.allocate_exact_size(
                    r.size()
                        .max(vec2(theme.sizes.border_width, theme.sizes.table_row_height)),
                    Sense::hover(),
                );
                resp.widget_info(|| {
                    WidgetInfo::labeled(Role::Label, ui.is_enabled(), banner.text.as_ref())
                });
                if r.height() >= theme.sizes.table_row_height {
                    ui.painter().text(
                        r.center(),
                        Align2::CENTER_CENTER,
                        banner.text.as_ref(),
                        theme.small_font(),
                        theme.colors.dim_text,
                    );
                }
                resp.on_hover_text(&banner.tooltip);
            });
        } else {
            show_centered_message(ui, theme, "Loading...");
        }
        return;
    }
    let entry = account_view.and_then(|view| {
        view.instruments
            .items
            .iter()
            .find(|entry| entry.path == instrument)
    });
    let symbol = entry.map_or_else(
        || decode_segment(display_symbol(instrument)),
        |entry| entry.symbol.clone(),
    );
    // An instrument of another account, or one the current list of this account does not have: nothing of it is
    // read, and no broker is named for it.
    let absent = account_of_instrument(instrument) != Some(account)
        || account_view.is_some_and(|view| view.instruments.status.is_current() && entry.is_none());
    let quote_view = state
        .active_quotes()
        .and_then(|q| q.get(instrument))
        .filter(|_| !absent);
    let engine_lost = state.is_engine_down();
    let quote_banner = quote_view.and_then(|q| stream_banner(&q.status));
    let link_banner =
        account_view.and_then(|v| account_link_banner_with_engine(v, state.engine_view.as_ref()));
    let gateway_lost = state.is_gateway_link_lost()
        || quote_view.is_some_and(|q| matches!(q.status, StreamStatus::LinkLost { .. }));
    let banner = if gateway_lost {
        quote_banner.as_ref().or(link_banner.as_ref())
    } else if engine_lost {
        link_banner.as_ref().or(quote_banner.as_ref())
    } else {
        quote_banner.as_ref().or(link_banner.as_ref())
    };
    let bars_old = quote_banner.is_some() || engine_lost;
    let mut body = rect;
    if let Some(banner) = banner {
        show_stream_banner(ui, theme, banner);
        body.min.y += theme.sizes.strip_height;
    }

    let broker = state
        .accounts
        .iter()
        .find(|a| a.path == account)
        .and_then(|a| a.broker.as_deref())
        .filter(|_| !absent);
    let title = match broker {
        Some(broker) => format!("{symbol} · {} · {broker}", state.interval),
        None => format!("{symbol} · {}", state.interval),
    };
    let legend_at = body.min + vec2(theme.spacing.lg, theme.spacing.md);
    let title_id = ui.scope_id().with("title");

    let bars = state
        .active_bars(instrument)
        .filter(|_| !absent)
        .filter(|bars| bars.interval_ns == interval_ns(&state.interval))
        .filter(|bars| !bars.bars.is_empty());
    let Some(bars) = bars else {
        let message = match (&quote_banner, &link_banner, quote_view) {
            _ if absent => "This account does not have this instrument",
            (_, Some(banner), _) if engine_lost => banner.text.as_ref(),
            (Some(banner), _, _) => banner.text.as_ref(),
            (None, _, Some(_)) => "No quotes yet",
            (None, _, None) => "Loading...",
        };
        ui.scope_builder(UiBuilder::new().max_rect(body), |ui| {
            show_centered_message(ui, theme, message);
        });
        let _ = legend_row(
            ui,
            theme,
            title_id,
            legend_at,
            &title,
            theme.heading_font(),
            theme.colors.text,
        );
        return;
    };

    let (tz, today) = state.display_clock();
    let utc = tz == TimeZone::UTC;
    let interval = bars.interval_ns;
    let slot = charts
        .0
        .entry(view_id.to_owned())
        .and_modify(|slot| {
            if slot.instrument != instrument || slot.interval_ns != interval {
                slot.instrument = instrument.to_owned();
                slot.interval_ns = interval;
                let mut pane = ChartPane::new(utc);
                pane.set_interval_ns(interval);
                slot.pane = pane;
            }
        })
        .or_insert_with(|| {
            let mut pane = ChartPane::new(utc);
            pane.set_interval_ns(interval);
            Slot {
                instrument: instrument.to_owned(),
                interval_ns: interval,
                pane,
            }
        });

    let BarsView {
        bars: list,
        since_ns,
        price_side,
        ..
    } = bars;
    let last = &list[list.len() - 1];
    let precision = entry.map_or_else(|| bar_precision(last), |e| e.price_precision);
    let lines = account_view
        .map(|view| chart_lines_with_engine(view, state.engine_view.as_ref(), &symbol, &tz, today))
        .unwrap_or_default();

    let mut marks = Vec::with_capacity(lines.len() + 1);
    let bid = quote_view
        .and_then(|q| q.quote.as_ref())
        .and_then(|q| Decimal::from_str_exact(&q.bid).ok());
    if let Some(price) = bid {
        let color = if last.close >= last.open {
            theme.colors.up
        } else {
            theme.colors.down
        };
        marks.push(PriceMark {
            price,
            title: None,
            color: faded(color, bars_old),
            style: MarkStyle::Dashed,
        });
    }
    marks.extend(lines.iter().map(|line| line_mark(theme, line)));

    let Drawn {
        plot,
        hovered,
        at_latest,
    } = slot
        .pane
        .show(ui, body, list, &marks, precision, &look(theme, bars_old));

    let bar = &list[hovered.unwrap_or(list.len() - 1)];
    let value_color = faded(
        if bar.close >= bar.open {
            theme.colors.up
        } else {
            theme.colors.down
        },
        bars_old,
    );
    let row_gap = theme.spacing.xs * 0.5;
    let title_rect = legend_row(
        ui,
        theme,
        title_id,
        legend_at,
        &title,
        theme.heading_font(),
        theme.colors.text,
    );
    let values_rect = legend_row(
        ui,
        theme,
        title_id.with("values"),
        pos2(legend_at.x, title_rect.bottom() + row_gap),
        &bar_legend(
            bar,
            entry.map_or_else(|| bar_precision(bar), |e| e.price_precision),
        ),
        theme.tabular_font(),
        value_color,
    );
    let mut legend_rect = title_rect.union(values_rect);
    if let Some(since) = *since_ns {
        let since_rect = legend_row(
            ui,
            theme,
            title_id.with("since"),
            pos2(legend_at.x, values_rect.bottom() + row_gap),
            &bars_since_text(since, price_side, &tz, today),
            theme.small_font(),
            theme.colors.dim_text,
        );
        legend_rect = legend_rect.union(since_rect);
    }

    let mut occupied = vec![legend_rect];
    for (index, line) in lines.iter().enumerate() {
        let raw_y = slot.pane.price_y(line.price);
        let mark_color = line_mark(theme, line).color;
        let area = if raw_y >= plot.top() && raw_y <= plot.bottom() && plot.width() > 0.0 {
            let galley =
                ui.painter()
                    .layout_no_wrap(line.title.clone(), theme.small_font(), mark_color);
            let label_rect = place_line_label(
                plot,
                legend_rect,
                raw_y,
                galley.size(),
                theme.spacing.md,
                theme.spacing.xs,
                &occupied,
            );
            let bg = label_rect.expand2(vec2(theme.spacing.xs, 0.0));
            let clipped = ui.painter().with_clip_rect(plot);
            clipped.rect_filled(bg, theme.radius.sm, theme.colors.panel);
            clipped.galley(label_rect.min, galley, mark_color);
            occupied.push(bg);
            bg
        } else {
            let height = theme.sizes.tag_height;
            let clamped_y = raw_y.clamp(plot.top(), (plot.bottom() - height).max(plot.top()));
            Rect::from_min_size(
                pos2(plot.left(), clamped_y - height * 0.5),
                vec2(plot.width() * 0.25, height),
            )
        };
        ui.interact(area, title_id.with(("line", index)), Sense::hover())
            .widget_info(|| WidgetInfo::labeled(Role::Label, true, &line.accessible_name));
    }

    if !at_latest {
        let size = theme.sizes.top_bar_button_height;
        let area = Rect::from_min_size(
            plot.right_bottom() - vec2(size + theme.spacing.md, size + theme.spacing.md),
            vec2(size, size),
        );
        let response = ui.interact(area, title_id.with("latest"), Sense::click());
        response
            .widget_info(|| WidgetInfo::labeled(Role::Button, true, "Scroll to the latest bar"));
        let fill = if response.hovered() {
            theme.colors.raised
        } else {
            theme.colors.panel
        };
        ui.painter()
            .rect_filled(area, theme.corner_radius_md(), fill);
        ui.painter().rect_stroke(
            area,
            theme.corner_radius_md(),
            Stroke::new(theme.sizes.border_width, theme.colors.border),
            StrokeKind::Inside,
        );
        ui.painter().text(
            area.center(),
            Align2::CENTER_CENTER,
            "»",
            theme.heading_font(),
            theme.colors.text,
        );
        if response.on_hover_text("Scroll to the latest bar").clicked() {
            actions.push(Action::ChartFollowLatest {
                view_id: view_id.to_owned(),
            });
            ui.ctx().request_repaint();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn line(tone: SideTone, unsettled: bool, old: bool) -> ChartLine {
        ChartLine {
            price: Decimal::ONE,
            title: "Long 1".to_owned(),
            tone: if unsettled { SideTone::Warning } else { tone },
            unsettled,
            old,
            accessible_name: String::new(),
        }
    }

    #[test]
    fn an_unsettled_line_is_dotted_and_in_the_warning_color_and_a_settled_one_is_solid() {
        for mode in [ThemeMode::Dark, ThemeMode::Light] {
            let theme = Theme::for_mode(mode);
            let settled = line_mark(&theme, &line(SideTone::Up, false, false));
            assert_eq!(settled.style, MarkStyle::Solid);
            assert_eq!(settled.color, theme.colors.up);

            let unsettled = line_mark(&theme, &line(SideTone::Down, true, false));
            assert_eq!(unsettled.style, MarkStyle::Dotted);
            assert_eq!(unsettled.color, theme.colors.warning);
            assert_eq!(unsettled.title.as_deref(), Some("Long 1"));

            let old = line_mark(&theme, &line(SideTone::Down, true, true));
            assert_eq!(old.style, MarkStyle::Dotted);
            assert_eq!(old.color, theme.colors.warning.gamma_multiply(0.45));
        }
    }
}
