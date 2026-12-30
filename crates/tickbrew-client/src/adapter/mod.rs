//! The only code that imports `egui_charts`: it paints the bars and price lines it is given. Decimals become `f64`
//! here and only here. The library gets no feed, no broker, no storage and no keyboard.

use std::{num::NonZeroU64, sync::Arc};

use egui::{Color32, FontFamily, Rect, Ui, UiBuilder};
use egui_charts::{
    Chart,
    config::NavigationButtons,
    model::{Bar as Candle, BarColors, BarData, LineStyle, PriceLine, Timeframe},
    scales::{PriceFormatter, TimezoneMode},
    theme::Theme as LibraryTheme,
    widget::{SeriesId, VisibleTimeRange},
};
use rust_decimal::{Decimal, prelude::ToPrimitive};
use tickbrew_client_core::Bar;

#[derive(Debug, Clone, PartialEq)]
pub struct ChartLook {
    pub dark: bool,
    pub background: Color32,
    pub grid: Color32,
    pub text: Color32,
    pub crosshair: Color32,
    pub label_background: Color32,
    pub label_text: Color32,
    pub up: Color32,
    pub down: Color32,
    pub axis_font_size: f32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PriceMark {
    pub price: Decimal,
    pub title: Option<String>,
    pub color: Color32,
    pub style: MarkStyle,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarkStyle {
    Solid,
    Dashed,
    Dotted,
}

/// Whether `ChartPane::set_visible_time_range` can apply a requested UTC range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeCheck {
    Ok,
    /// The chart's time scale has no usable width (`<= 1.0`).
    NoWidth,
    /// The range is reversed, empty, maps both ends to the same index, or lies outside the bars.
    Invalid,
}

/// What the last frame showed.
#[derive(Debug, Clone, Copy)]
pub struct Drawn {
    pub plot: Rect,
    /// Index of the bar under the pointer.
    pub hovered: Option<usize>,
    /// The last bar is in sight.
    pub at_latest: bool,
}

/// One chart, with its own zoom and position.
pub struct ChartPane {
    chart: Chart,
    bars: Arc<Vec<Bar>>,
    interval_ns: u64,
    look: Option<ChartLook>,
    marks: Vec<PriceMark>,
    precision: Option<u8>,
}

struct Precision(usize);

impl PriceFormatter for Precision {
    fn format(&self, price: f64) -> String {
        format!("{price:.*}", self.0)
    }

    fn clone_box(&self) -> Box<dyn PriceFormatter> {
        Box::new(Self(self.0))
    }
}

fn float(value: Decimal) -> f64 {
    value.to_f64().unwrap_or(f64::NAN)
}

fn candle(bar: &Bar, look: &ChartLook) -> Candle {
    let time =
        chrono::DateTime::from_timestamp_nanos(i64::try_from(bar.start_ns).unwrap_or(i64::MAX));
    let mut candle = Candle::new(
        time,
        float(bar.open),
        float(bar.high),
        float(bar.low),
        float(bar.close),
        0.0,
    );
    if bar.partial {
        // Hollow: the background inside, the direction on the border and the wick.
        let side = if bar.close >= bar.open {
            look.up
        } else {
            look.down
        };
        let mut colors = BarColors::default();
        colors.color = Some(look.background);
        colors.border = Some(side);
        colors.wick = Some(side);
        candle.colors = Some(Box::new(colors));
    }
    candle
}

fn timeframe_from_interval_ns(interval_ns: u64) -> Timeframe {
    let secs = (interval_ns / 1_000_000_000).max(1);
    match secs {
        1 => Timeframe::Sec1,
        2 => Timeframe::Sec2,
        5 => Timeframe::Sec5,
        10 => Timeframe::Sec10,
        30 => Timeframe::Sec30,
        60 => Timeframe::Min1,
        300 => Timeframe::Min5,
        900 => Timeframe::Min15,
        1_800 => Timeframe::Min30,
        3_600 => Timeframe::Hour1,
        14_400 => Timeframe::Hour4,
        86_400 => Timeframe::Day1,
        other => Timeframe::Custom(NonZeroU64::new(other).expect("secs >= 1")),
    }
}

fn ns_to_datetime(ns: u64) -> Option<chrono::DateTime<chrono::Utc>> {
    let signed = i64::try_from(ns).ok()?;
    Some(chrono::DateTime::from_timestamp_nanos(signed))
}

fn datetime_to_ns(dt: chrono::DateTime<chrono::Utc>) -> Option<u64> {
    let signed = dt.timestamp_nanos_opt()?;
    u64::try_from(signed).ok()
}

impl ChartPane {
    /// `utc` labels the time axis in UTC instead of the system's zone.
    pub fn new(utc: bool) -> Self {
        let mut chart = Chart::new(BarData::from_bars(Vec::new()));
        let mut options = chart.chart_options().clone();
        options.keyboard.enabled = false;
        options.time_scale.timezone = if utc {
            TimezoneMode::Utc
        } else {
            TimezoneMode::Local
        };
        chart.set_chart_options(options);
        Self {
            chart,
            bars: Arc::new(Vec::new()),
            interval_ns: 60 * 1_000_000_000,
            look: None,
            marks: Vec::new(),
            precision: None,
        }
    }

    pub fn set_interval_ns(&mut self, interval_ns: u64) {
        let interval_ns = interval_ns.max(1_000_000_000);
        if self.interval_ns != interval_ns {
            self.interval_ns = interval_ns;
        }
        self.chart
            .set_timeframe(timeframe_from_interval_ns(interval_ns));
    }

    fn apply_look(&mut self, look: &ChartLook) {
        let mut theme = if look.dark {
            LibraryTheme::dark()
        } else {
            LibraryTheme::light()
        };
        theme.chart.bg = look.background;
        theme.chart.bg_axis = look.background;
        theme.chart.grid_line = look.grid;
        theme.chart.axis_text = look.text;
        theme.chart.crosshair_line = look.crosshair;
        theme.chart.crosshair_label_bg = look.label_background;
        theme.chart.crosshair_label_text = look.label_text;
        theme.chart.candle_up = look.up;
        theme.chart.candle_down = look.down;
        self.chart.set_theme_override(Some(theme));

        let config = self.chart.config_mut();
        config.axis_font_size = Some(look.axis_font_size);
        config.axis_font_family = FontFamily::Proportional;
        config.candle_border_width = 1.0;
        config.show_volume = false;
        // The module draws its own legend, price lines and button to the latest bar.
        config.show_ohlc_info = false;
        config.show_symbol_labels = false;
        config.show_symbol_last_val = false;
        config.show_price_line = false;
        config.show_realtime_btn = false;
        config.show_market_status = false;
        config.show_legend_badge = false;
        config.show_countdown = false;
        config.show_currency = false;
        config.show_unit = false;
        // Nothing that trades or opens a menu.
        config.show_quote_boxes = false;
        config.quote_panel = false;
        config.show_plus_button = false;
        config.show_scale_mode_buttons = false;
        config.navigation_buttons = NavigationButtons::Never;
        config.pane_buttons = NavigationButtons::Never;
    }

    /// Hands the library what changed since the last frame; when quotes only moved the last bar or added some,
    /// only those are sent. Returns whether the whole series was sent.
    pub(crate) fn sync_bars(&mut self, bars: &Arc<Vec<Bar>>, look: &ChartLook) -> bool {
        let new_look = self.look.as_ref() != Some(look);
        if new_look {
            self.apply_look(look);
            self.look = Some(look.clone());
        } else if Arc::ptr_eq(&self.bars, bars) {
            return false;
        }
        let kept = self.bars.len();
        // With one bar the last bar is the first: it changes with every quote, so its start is what says it is the
        // same series.
        let grown = !new_look
            && kept > 0
            && bars.len() >= kept
            && if kept == 1 {
                bars[0].start_ns == self.bars[0].start_ns
            } else {
                bars[0] == self.bars[0] && bars[kept - 2] == self.bars[kept - 2]
            };
        if grown {
            for bar in &bars[kept - 1..] {
                self.chart.update(SeriesId::MAIN, candle(bar, look));
            }
        } else {
            let candles = bars.iter().map(|bar| candle(bar, look)).collect();
            self.chart.set_data(SeriesId::MAIN, candles);
        }
        self.bars = Arc::clone(bars);
        !grown
    }

    pub fn show(
        &mut self,
        ui: &mut Ui,
        rect: Rect,
        bars: &Arc<Vec<Bar>>,
        marks: &[PriceMark],
        precision: u8,
        look: &ChartLook,
    ) -> Drawn {
        self.sync_bars(bars, look);
        if self.precision != Some(precision) {
            self.precision = Some(precision);
            self.chart
                .set_price_formatter(Some(Arc::new(Precision(usize::from(precision)))));
        }
        if self.marks != marks {
            self.marks = marks.to_vec();
            let lines = marks
                .iter()
                .map(|mark| {
                    let mut line = PriceLine::new(float(mark.price), mark.color);
                    // Titles are painted by `ui::chart` after the legend so they never hide
                    // behind it; the library draws the horizontal line and right-axis tag only.
                    line.title = None;
                    line.style = match mark.style {
                        MarkStyle::Solid => LineStyle::Solid,
                        MarkStyle::Dashed => LineStyle::Dashed,
                        MarkStyle::Dotted => LineStyle::Dotted,
                    };
                    line
                })
                .collect();
            self.chart.set_price_lines(SeriesId::MAIN, lines);
        }

        ui.scope_builder(UiBuilder::new().max_rect(rect), |ui| {
            ui.set_clip_rect(rect.intersect(ui.clip_rect()));
            self.chart.show(ui);
        });

        let mapping = self.chart.get_chart_mapping();
        let hovered = ui
            .input(|i| i.pointer.hover_pos())
            .filter(|pos| mapping.rect.contains(*pos) && ui.rect_contains_pointer(rect))
            .map(|pos| mapping.x_to_idx_f64(pos.x).round())
            .filter(|index| *index >= 0.0 && *index < bars.len() as f64)
            .map(|index| index as usize);
        let at_latest = self
            .chart
            .visible_logical_range()
            .is_none_or(|range| range.right + 0.5 >= bars.len() as f32 - 1.0);
        Drawn {
            plot: mapping.rect,
            hovered,
            at_latest,
        }
    }

    pub fn follow_latest(&mut self) {
        self.chart.scroll_to_real_time(false);
    }

    /// Whether the latest bar is currently in sight.
    pub fn at_latest(&self) -> bool {
        self.chart
            .visible_logical_range()
            .is_none_or(|range| range.right + 0.5 >= self.bars.len() as f32 - 1.0)
    }

    /// Visible UTC range `(from_ns, to_ns)` across the plot, or `None` without bars.
    pub fn visible_time_range(&self) -> Option<(u64, u64)> {
        if self.bars.is_empty() {
            return None;
        }
        let range = self.chart.visible_time_range()?;
        Some((datetime_to_ns(range.from)?, datetime_to_ns(range.to)?))
    }

    /// Checks whether `set_visible_time_range(from_ns, to_ns)` is accepted by the library's
    /// `fit_time_range` limits without mutating the current view, using `Chart`'s own time-to-index
    /// mapping and anchor index.
    pub fn check_visible_time_range(&self, from_ns: u64, to_ns: u64) -> RangeCheck {
        if self.bars.is_empty() || from_ns >= to_ns {
            return RangeCheck::Invalid;
        }
        let (Some(from_dt), Some(to_dt)) = (ns_to_datetime(from_ns), ns_to_datetime(to_ns)) else {
            return RangeCheck::Invalid;
        };
        let Some((from, to)) = self
            .chart
            .time_to_index(from_dt)
            .zip(self.chart.time_to_index(to_dt))
        else {
            return RangeCheck::Invalid;
        };
        let mapping = self.chart.get_chart_mapping();
        let base_idx = mapping.base_idx as f64;
        if to <= from || to < -0.5 || from >= base_idx + 1.0 {
            return RangeCheck::Invalid;
        }
        let has_width = self.chart.visible_logical_range().is_some_and(|logical| {
            let width = (f64::from(logical.right) - f64::from(logical.left) + 1.0)
                * f64::from(mapping.bar_spacing)
                + 1.0;
            width.is_finite() && width > 1.0
        });
        if !has_width {
            return RangeCheck::NoWidth;
        }
        RangeCheck::Ok
    }

    /// Checks whether `set_visible_time_range(from_ns, to_ns)` is accepted by the chart's limits
    /// without mutating the current view.
    #[cfg(test)]
    pub fn can_set_visible_time_range(&self, from_ns: u64, to_ns: u64) -> bool {
        self.check_visible_time_range(from_ns, to_ns) == RangeCheck::Ok
    }

    /// Fits the chart to `[from_ns, to_ns]` with the library's gesture limits (spacing & edges).
    /// Returns `false` without changing the view if the range is impossible.
    pub fn set_visible_time_range(&mut self, from_ns: u64, to_ns: u64) -> bool {
        if self.bars.is_empty() || from_ns >= to_ns {
            return false;
        }
        let (Some(from), Some(to)) = (ns_to_datetime(from_ns), ns_to_datetime(to_ns)) else {
            return false;
        };
        self.chart
            .set_visible_time_range(VisibleTimeRange::new(from, to))
    }

    /// Height on screen of `price` in the last frame.
    pub fn price_y(&self, price: Decimal) -> f32 {
        self.chart.get_chart_mapping().price_to_y(float(price))
    }

    /// Position on screen of the bar at `index` in the last frame.
    pub fn bar_x(&self, index: usize) -> f32 {
        self.chart.get_chart_mapping().idx_to_x(index)
    }

    /// How many bar slots are in sight: the zoom.
    pub fn visible_bars(&self) -> f32 {
        self.chart
            .visible_logical_range()
            .map_or(0.0, |range| range.right - range.left)
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use egui::{Event, Key, Modifiers, PointerButton, pos2, vec2};
    use egui_kittest::Harness;

    use super::*;

    fn look() -> ChartLook {
        ChartLook {
            dark: true,
            background: Color32::BLACK,
            grid: Color32::DARK_GRAY,
            text: Color32::WHITE,
            crosshair: Color32::GRAY,
            label_background: Color32::GRAY,
            label_text: Color32::WHITE,
            up: Color32::GREEN,
            down: Color32::RED,
            axis_font_size: 11.0,
        }
    }

    #[test]
    fn no_trading_control_of_the_library_is_drawn_or_acts() {
        let bar = |second: u64| Bar {
            start_ns: second * 1_000_000_000,
            open: Decimal::from_str("1.0").unwrap(),
            high: Decimal::from_str("1.2").unwrap(),
            low: Decimal::from_str("0.9").unwrap(),
            close: Decimal::from_str("1.1").unwrap(),
            partial: false,
        };
        let bars = Arc::new((0..50).map(bar).collect::<Vec<_>>());
        let mut harness = Harness::builder()
            .with_size(vec2(800.0, 500.0))
            .build_ui_state(
                move |ui, pane: &mut ChartPane| {
                    let rect = ui.max_rect();
                    pane.show(ui, rect, &bars, &[], 2, &look());
                },
                ChartPane::new(true),
            );
        harness.run();

        let pane = harness.state();
        let config = pane.chart.config();
        assert!(!config.show_quote_boxes);
        assert!(!config.quote_panel);
        assert!(!config.show_plus_button);
        assert!(!pane.chart.chart_options().keyboard.enabled);

        // The pointer over the plot, a click, the library's order keys and a right click.
        let at = pos2(400.0, 250.0);
        harness.hover_at(at);
        harness.run();
        for pressed in [true, false] {
            harness.event(Event::PointerButton {
                pos: at,
                button: PointerButton::Primary,
                pressed,
                modifiers: Modifiers::NONE,
            });
        }
        harness.run();
        for modifiers in [Modifiers::NONE, Modifiers::SHIFT, Modifiers::ALT] {
            for key in [Key::B, Key::S, Key::Enter] {
                harness.key_press_modifiers(modifiers, key);
                harness.run();
            }
        }
        for pressed in [true, false] {
            harness.event(Event::PointerButton {
                pos: at,
                button: PointerButton::Secondary,
                pressed,
                modifiers: Modifiers::NONE,
            });
        }
        harness.run();

        assert!(!egui::Popup::is_any_open(&harness.ctx));
        let pane = harness.state_mut();
        assert_eq!(pane.chart.take_quote_action(), None);
        assert!(pane.chart.take_shortcut_requests().is_empty());
    }

    fn bar_at(second: u64, close: &str) -> Bar {
        let close = Decimal::from_str(close).unwrap();
        Bar {
            start_ns: second * 1_000_000_000,
            open: Decimal::from_str("1.0").unwrap(),
            high: Decimal::from_str("1.2").unwrap().max(close),
            low: Decimal::from_str("0.9").unwrap(),
            close,
            partial: false,
        }
    }

    #[test]
    fn only_a_changed_series_is_sent_again_even_while_it_has_one_bar() {
        let mut pane = ChartPane::new(true);
        let series = |bars: Vec<Bar>| Arc::new(bars);
        assert!(pane.sync_bars(&series(vec![bar_at(0, "1.1")]), &look()));
        // The one bar moves with every quote: the same start is the same series.
        assert!(!pane.sync_bars(&series(vec![bar_at(0, "1.15")]), &look()));
        assert!(!pane.sync_bars(&series(vec![bar_at(0, "1.16")]), &look()));
        // A new bar after it, and then quotes in the new last bar.
        let two = vec![bar_at(0, "1.16"), bar_at(60, "1.2")];
        assert!(!pane.sync_bars(&series(two), &look()));
        let two = vec![bar_at(0, "1.16"), bar_at(60, "1.3")];
        assert!(!pane.sync_bars(&series(two), &look()));
        // Another first bar, a shorter series or a new look send everything again.
        let two = vec![bar_at(30, "1.1"), bar_at(60, "1.3")];
        assert!(pane.sync_bars(&series(two), &look()));
        assert!(pane.sync_bars(&series(vec![bar_at(30, "1.1")]), &look()));
        let mut other = look();
        other.dark = false;
        assert!(pane.sync_bars(&series(vec![bar_at(30, "1.1")]), &other));
        assert!(!pane.sync_bars(&series(vec![bar_at(30, "1.2")]), &other));
    }

    #[test]
    fn visible_time_range_set_range_and_follow_latest_work_without_drawing() {
        let mut pane = ChartPane::new(true);
        pane.set_interval_ns(60 * 1_000_000_000);
        let base_s = 1_765_000_000_u64;
        let bars = Arc::new(
            (0..60_u64)
                .map(|m| bar_at(base_s + m * 60, "1.1"))
                .collect::<Vec<_>>(),
        );
        pane.sync_bars(&bars, &look());
        assert!(pane.visible_time_range().is_some());
        assert!(pane.at_latest());

        let first = bars[0].start_ns;
        let last = bars[bars.len() - 1].start_ns;
        let step = 60 * 1_000_000_000_u64;

        // Reversed, equal, completely before first bar, completely after last bar: impossible.
        for (from, to) in [
            (first + step, first + step),
            (first + 2 * step, first + step),
            (first - 5 * step, first - 2 * step),
            (last + 2 * step, last + 5 * step),
        ] {
            assert!(!pane.can_set_visible_time_range(from, to), "{from}..{to}");
            assert!(!pane.set_visible_time_range(from, to), "{from}..{to}");
        }

        // Valid historical slice: updates range immediately and leaves at_latest false.
        let from = first + 5 * step;
        let to = first + 20 * step;
        assert!(pane.can_set_visible_time_range(from, to));
        assert!(pane.set_visible_time_range(from, to));
        let (got_from, got_to) = pane.visible_time_range().unwrap();
        assert!(got_from < got_to);
        assert!(got_to < last);
        assert!(!pane.at_latest());

        // follow_latest brings the latest bar back into sight.
        pane.follow_latest();
        assert!(pane.at_latest());
    }

    #[test]
    fn check_visible_time_range_matches_library_on_gaps_and_session_gaps() {
        let mut pane = ChartPane::new(true);
        let step_s = 60_u64;
        let step_ns = step_s * 1_000_000_000;
        pane.set_interval_ns(step_ns);
        let base_s = 1_765_000_000_u64;
        let mut bars: Vec<Bar> = (0..58_u64)
            .map(|m| bar_at(base_s + m * step_s, "1.1"))
            .collect();
        let before_gap_s = base_s + 57 * step_s;
        let after_7d_s = before_gap_s + 7 * 86_400;
        let last_s = after_7d_s + 10 * step_s;
        bars.push(bar_at(after_7d_s, "1.1"));
        bars.push(bar_at(last_s, "1.1"));
        let bars = Arc::new(bars);
        pane.sync_bars(&bars, &look());

        let before_gap_ns = before_gap_s * 1_000_000_000;
        let last_ns = last_s * 1_000_000_000;

        // Inside a gap where both endpoints map to the same index.
        assert_eq!(
            pane.check_visible_time_range(before_gap_ns + 1, before_gap_ns + 2),
            RangeCheck::Invalid
        );
        assert!(!pane.set_visible_time_range(before_gap_ns + 1, before_gap_ns + 2));

        // After the last bar and a 10m session gap: 2m after last is >= base_idx + 1 in 1m bars.
        assert_eq!(
            pane.check_visible_time_range(last_ns + 2 * step_ns, last_ns + 5 * step_ns),
            RangeCheck::Invalid
        );
        assert!(!pane.set_visible_time_range(last_ns + 2 * step_ns, last_ns + 5 * step_ns));

        // Valid range is accepted by both check and set.
        let from = bars[5].start_ns;
        let to = bars[20].start_ns;
        assert_eq!(pane.check_visible_time_range(from, to), RangeCheck::Ok);
        assert!(pane.set_visible_time_range(from, to));
    }

    /// Measurement, not a check: `cargo test --release -p tickbrew-client --lib -- --ignored --nocapture`.
    #[test]
    #[ignore = "measurement"]
    fn time_of_one_frame_with_1440_bars_on_screen() {
        let bars = Arc::new(
            (0..1440_u64)
                .map(|minute| {
                    let price = Decimal::new(108_000 + (minute % 97) as i64, 5);
                    Bar {
                        start_ns: minute * 60_000_000_000,
                        open: price,
                        high: price + Decimal::new(20, 5),
                        low: price - Decimal::new(20, 5),
                        close: price + Decimal::new(5, 5),
                        partial: false,
                    }
                })
                .collect::<Vec<_>>(),
        );
        let ctx = egui::Context::default();
        let mut pane = ChartPane::new(true);
        let frame = |pane: &mut ChartPane| {
            let input = egui::RawInput {
                screen_rect: Some(Rect::from_min_size(egui::Pos2::ZERO, vec2(1600.0, 900.0))),
                ..Default::default()
            };
            let output = ctx.run_ui(input, |ui| {
                let rect = ui.max_rect();
                pane.show(ui, rect, &bars, &[], 5, &look());
            });
            ctx.tessellate(output.shapes, output.pixels_per_point)
        };
        frame(&mut pane);
        pane.chart.set_visible_bars(1440);
        for _ in 0..5 {
            frame(&mut pane);
        }
        let range = pane.chart.visible_logical_range().unwrap();
        let seen = range.right.min(1439.0) - range.left.max(0.0);
        assert!(seen >= 1400.0, "{seen}");
        let frames = 200;
        let start = std::time::Instant::now();
        for _ in 0..frames {
            frame(&mut pane);
        }
        println!(
            "frame with {seen} bars in sight: {:?}",
            start.elapsed() / frames
        );
    }
}
