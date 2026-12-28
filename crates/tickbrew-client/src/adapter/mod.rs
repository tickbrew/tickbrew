//! The only code that imports `egui_charts`: it paints the bars and price lines it is given. Decimals become `f64`
//! here and only here. The library gets no feed, no broker, no storage and no keyboard.

use std::sync::Arc;

use egui::{Color32, FontFamily, Rect, Ui, UiBuilder};
use egui_charts::{
    Chart,
    config::NavigationButtons,
    model::{Bar as Candle, BarColors, BarData, LineStyle, PriceLine},
    scales::{PriceFormatter, TimezoneMode},
    theme::Theme as LibraryTheme,
    widget::SeriesId,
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
            look: None,
            marks: Vec::new(),
            precision: None,
        }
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
    fn sync_bars(&mut self, bars: &Arc<Vec<Bar>>, look: &ChartLook) -> bool {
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
