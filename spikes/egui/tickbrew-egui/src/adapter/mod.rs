//! The only module that imports `egui_charts`. The rest of the app uses [`Backend`], [`ChartView`], [`Hit`],
//! [`Event`] and [`apply_theme`], which are this app's own types.

mod account;
mod broker;
mod convert;
mod feed;
mod rt;

use std::sync::{Arc, mpsc};

use egui_charts::{
    ChartBuilder,
    chart::{TradingLineOptions, render_trading_lines},
    data::Datafeed,
    model::Timeframe,
    services::{AccountEvent, Broker, EventsReader},
    theme::{Theme, apply_to_egui},
    widget::Chart,
};
use tickbrew_client::{Client, Transport};

use account::{AccountView, instrument_symbol};
use broker::TickbrewBroker;
use feed::{Cmd, TickbrewFeed, spawn_worker};
pub use feed::{Event, Hit};

use crate::status::{AccountBoard, AccountState, FeedStatus, Repaint, StatusBoard};

/// The web client chrome, #151619.
const CHROME: egui::Color32 = egui::Color32::from_rgb(0x15, 0x16, 0x19);

/// Dark #151619 background, corners at 0 and tight spacing, installed with `theme::apply_to_egui`. Call once at
/// startup, before the first frame.
pub fn apply_theme(ctx: &egui::Context) {
    apply_to_egui(ctx, &chrome_theme());
}

fn chrome_theme() -> Theme {
    let mut theme = Theme::dark();
    theme.ui.panel_bg = CHROME;
    theme.ui.panel_bg_secondary = CHROME;
    theme.chart.bg = CHROME;
    theme.chart.bg_axis = CHROME;
    let r = &mut theme.radius;
    (r.xs, r.sm, r.md, r.lg, r.xl) = (0.0, 0.0, 0.0, 0.0, 0.0);
    let s = &mut theme.spacing;
    (s.xs, s.sm, s.md, s.lg, s.xl, s.xxl, s.xxxl) = (1.0, 2.0, 3.0, 4.0, 6.0, 8.0, 12.0);
    theme
}

/// A connection to a Gateway: the worker thread that runs the async client, and what the UI reads from it.
pub struct Backend {
    feed: TickbrewFeed,
    events: mpsc::Receiver<Event>,
    board: StatusBoard,
    account: Option<AccountSession>,
}

/// The account the user picked: the read-only broker, the stream of its events, what the panel reads and what the
/// events add up to.
struct AccountSession {
    reader: EventsReader<AccountEvent>,
    board: AccountBoard,
    view: AccountView,
}

impl Backend {
    /// Validates `url` and `token` and starts the worker. The token is never logged or printed.
    pub fn connect(url: &str, token: &str, repaint: Repaint) -> Result<Self, String> {
        let client = Client::new(url, token).map_err(|e| e.to_string())?;
        Ok(Self::start(move || client, repaint))
    }

    pub(crate) fn start<T: Transport + 'static>(
        make_client: impl FnOnce() -> Client<T> + Send + 'static,
        repaint: Repaint,
    ) -> Self {
        let board = StatusBoard::default();
        let (tx, events) = mpsc::channel();
        let feed = spawn_worker(make_client, board.clone(), repaint, tx);
        Self {
            feed,
            events,
            board,
            account: None,
        }
    }

    /// Asks `users:/me`; the answer arrives as [`Event::Whoami`].
    pub fn whoami(&self) {
        self.feed.send(Cmd::Whoami);
    }

    /// Searches instruments; the answer arrives as [`Event::SearchDone`] with the same `seq`.
    pub fn search(&self, seq: u64, text: &str) {
        self.feed.send(Cmd::AppSearch {
            seq,
            text: text.to_owned(),
        });
    }

    /// Lists the accounts the user can read; the answer arrives as [`Event::AccountsDone`] with the same `seq`.
    pub fn accounts(&self, seq: u64, text: &str) {
        self.feed.send(Cmd::AppSearchAccounts {
            seq,
            text: text.to_owned(),
        });
    }

    /// Connects the read-only broker of the account `path`, replacing the one connected before. It reads the
    /// account and watches its balance, orders and positions; nothing is ever sent to it.
    pub fn open_account(&mut self, path: &str) {
        let board = AccountBoard::default();
        board.reset(path);
        let broker = TickbrewBroker::new(self.feed.clone(), path, board.clone());
        let (reader, events) = EventsReader::new();
        broker.connect(events);
        self.account = Some(AccountSession {
            reader,
            board,
            view: AccountView::new(path),
        });
    }

    /// What the account panel shows; `None` before an account is opened.
    pub fn account_state(&self) -> Option<AccountState> {
        self.account.as_ref().map(|a| a.board.snapshot())
    }

    /// What the worker reported since the last call. Also folds the broker's events into the chart lines.
    pub fn events(&mut self) -> Vec<Event> {
        if let Some(account) = &mut self.account {
            for event in account.reader.take() {
                account.view.apply(event);
            }
        }
        self.events.try_iter().collect()
    }

    pub fn status(&self) -> FeedStatus {
        self.board.snapshot()
    }

    /// A chart of `symbol` (an instrument path) fed by this connection.
    pub fn chart(&self, symbol: &str) -> ChartView {
        let feed: Arc<dyn Datafeed> = Arc::new(self.feed.clone());
        let chart = ChartBuilder::new()
            .with_symbol(symbol)
            .with_timeframe(Timeframe::Sec1)
            .with_feed(feed)
            .build();
        ChartView::new(chart, symbol)
    }
}

pub struct ChartView {
    chart: Chart,
    symbol: String,
}

/// The tick size when the Gateway has not listed the instrument.
const DEFAULT_TICK: f64 = 0.00001;

/// Turns off every trading control egui-charts draws by default. The app is read-only: no SELL/BUY quote
/// boxes (the B and S shortcuts act only while they are drawn) and no quote panel with order buttons.
fn read_only_config(config: &mut egui_charts::config::ChartConfig) {
    config.show_quote_boxes = false;
    config.quote_panel = false;
}

/// The options of the order and position lines: informational only, with no drag, close, reverse, TP/SL,
/// exit or submit affordance and no menus. `TradingLineOptions::new` starts with all of them off; this
/// function names them so a test pins it.
fn line_options<'a>(currency: &'a str, tick: f64) -> TradingLineOptions<'a> {
    let mut options = TradingLineOptions::new(currency, tick);
    options.modify = false;
    options.close = false;
    options.reverse = false;
    options.take_profit = false;
    options.stop_loss = false;
    options.order_exits = false;
    options.submit = false;
    options.menu = None;
    options
}

impl ChartView {
    fn new(mut chart: Chart, symbol: &str) -> Self {
        read_only_config(chart.config_mut());
        Self {
            chart,
            symbol: symbol.to_owned(),
        }
    }

    pub fn set_symbol(&mut self, symbol: &str) {
        self.chart.set_symbol(symbol);
        self.symbol = symbol.to_owned();
    }

    /// Opens the same symbol's feed again after a failure. Only a user action calls this; nothing retries.
    pub fn reload_feed(&mut self) {
        self.chart.reload_feed();
    }

    /// Draws the chart, then the order and position lines of the connected account that belong to this
    /// instrument. Returns `true` when the user triggered a trading action on a line (drag, cancel, close,
    /// reverse); it is dropped here, and nothing is sent anywhere.
    pub fn show(&mut self, ui: &mut egui::Ui, backend: &Backend) -> bool {
        self.chart.show(ui);
        let Some(account) = &backend.account else {
            return false;
        };
        let state = account.board.snapshot();
        let (orders, positions) = account.view.lines(&self.symbol, &state);
        if orders.is_empty() && positions.is_empty() {
            return false;
        }
        let tick = instrument_symbol(&self.symbol)
            .and_then(|s| state.tick_sizes.get(&s).and_then(|t| convert::finite(t)))
            .filter(|t| *t > 0.0)
            .unwrap_or(DEFAULT_TICK);
        let currency = state.currency.clone().unwrap_or_default();
        let options = line_options(&currency, tick);
        let mapping = self.chart.get_chart_mapping();
        render_trading_lines(ui, &mapping, orders, positions, &options)
            .action
            .is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_chart_hides_every_trading_control() {
        // Start from a chart that has them on, as egui-charts builds it.
        let mut chart = ChartBuilder::new().build();
        chart.config_mut().show_quote_boxes = true;
        chart.config_mut().quote_panel = true;
        let view = ChartView::new(chart, "instrument:/x");
        assert!(!view.chart.config().show_quote_boxes);
        assert!(!view.chart.config().quote_panel);
    }

    #[test]
    fn a_default_built_chart_has_the_quote_boxes_off() {
        let view = ChartView::new(ChartBuilder::new().build(), "instrument:/x");
        assert!(!view.chart.config().show_quote_boxes);
    }

    #[test]
    fn the_trading_lines_offer_no_action() {
        let o = line_options("USD", 0.01);
        assert!(!o.modify && !o.close && !o.reverse);
        assert!(!o.take_profit && !o.stop_loss && !o.order_exits && !o.submit);
        assert!(o.menu.is_none());
    }
}
