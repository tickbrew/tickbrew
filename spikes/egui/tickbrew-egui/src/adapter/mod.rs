//! The only module that imports `egui_charts`. The rest of the app uses [`Backend`], [`ChartView`], [`Hit`],
//! [`Event`] and [`apply_theme`], which are this app's own types.

mod convert;
mod feed;

use std::sync::{Arc, mpsc};

use egui_charts::{
    ChartBuilder,
    data::Datafeed,
    model::Timeframe,
    theme::{Theme, apply_to_egui},
    widget::Chart,
};
use tickbrew_client::{Client, Transport};

use feed::{Cmd, TickbrewFeed, spawn_worker};
pub use feed::{Event, Hit};

use crate::status::{FeedStatus, Repaint, StatusBoard};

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

    /// What the worker reported since the last call.
    pub fn events(&self) -> Vec<Event> {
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
        ChartView { chart }
    }
}

pub struct ChartView {
    chart: Chart,
}

impl ChartView {
    pub fn set_symbol(&mut self, symbol: &str) {
        self.chart.set_symbol(symbol);
    }

    /// Opens the same symbol's feed again after a failure. Only a user action calls this; nothing retries.
    pub fn reload_feed(&mut self) {
        self.chart.reload_feed();
    }

    pub fn show(&mut self, ui: &mut egui::Ui) {
        self.chart.show(ui);
    }
}
