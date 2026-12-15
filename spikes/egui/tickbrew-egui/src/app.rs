//! The window: a connect panel, a symbol search and the chart. It knows only the adapter's own types.

use std::sync::Arc;

use crate::{
    adapter::{Backend, ChartView, Event, Hit},
    status::{AccountState, FeedState, Mark, PartState, Repaint},
};

/// How long the read-only note stays after a trading action on a chart line was dropped.
const NOTE_SECONDS: f64 = 6.0;

pub struct App {
    url: String,
    token: String,
    backend: Option<Backend>,
    /// `connected as <user>`, or why the Gateway refused.
    link: Option<Result<String, String>>,
    search_text: String,
    search_seq: u64,
    hits: Option<Result<Vec<Hit>, String>>,
    selected: Option<String>,
    chart: Option<ChartView>,
    accounts: Option<Result<Vec<Hit>, String>>,
    accounts_seq: u64,
    account: Option<Hit>,
    /// Until when (egui time) the read-only note shows.
    note_until: f64,
    stats: crate::stats::FrameStats,
    /// Monotonic clock for the statistics (egui's own time stops advancing while idle, so it is not used).
    started: web_time::Instant,
}

impl App {
    pub fn new() -> Self {
        Self {
            url: default_url(),
            token: String::new(),
            backend: None,
            link: None,
            search_text: String::new(),
            search_seq: 0,
            hits: None,
            selected: None,
            chart: None,
            accounts: None,
            accounts_seq: 0,
            account: None,
            note_until: 0.0,
            stats: crate::stats::FrameStats::new(crate::stats::enabled_from_env()),
            started: web_time::Instant::now(),
        }
    }

    fn connect(&mut self, ctx: &egui::Context) {
        let ctx = ctx.clone();
        let repaint: Repaint = Arc::new(move || ctx.request_repaint());
        match Backend::connect(self.url.trim(), self.token.trim(), repaint) {
            Ok(backend) => {
                backend.whoami();
                self.backend = Some(backend);
                self.link = None;
            }
            Err(e) => {
                self.backend = None;
                self.link = Some(Err(e));
            }
        }
        self.chart = None;
        self.selected = None;
        self.hits = None;
        self.accounts = None;
        self.account = None;
    }

    fn drain_events(&mut self) {
        let Some(backend) = &mut self.backend else {
            return;
        };
        for event in backend.events() {
            match event {
                Event::Whoami(result) => {
                    if result.is_ok() {
                        self.accounts_seq += 1;
                        backend.accounts(self.accounts_seq, "");
                    }
                    self.link = Some(result.map(|user| format!("connected as {user}")))
                }
                Event::AccountsDone { seq, result } if seq == self.accounts_seq => {
                    self.accounts = Some(result)
                }
                Event::AccountsDone { .. } => {}
                Event::SearchDone { seq, result } if seq == self.search_seq => {
                    self.hits = Some(result)
                }
                Event::SearchDone { .. } => {}
            }
        }
    }

    fn open(&mut self, hit: &Hit) {
        let Some(backend) = &self.backend else { return };
        match &mut self.chart {
            // Clicking the shown instrument again is a user-initiated re-watch; `set_symbol` would be a no-op.
            Some(chart) if self.selected.as_deref() == Some(hit.path.as_str()) => {
                chart.reload_feed()
            }
            Some(chart) => chart.set_symbol(&hit.path),
            None => self.chart = Some(backend.chart(&hit.path)),
        }
        self.selected = Some(hit.path.clone());
    }
}

impl eframe::App for App {
    fn ui(&mut self, ui: &mut egui::Ui, frame: &mut eframe::Frame) {
        if self.stats.enabled() {
            let now = self.started.elapsed().as_secs_f64();
            if let Some(line) = self.stats.frame(now, frame.info().cpu_usage) {
                eprintln!("{line}");
            }
        }
        self.drain_events();
        let ctx = ui.ctx().clone();
        let mut open: Option<Hit> = None;
        let mut pick: Option<Hit> = None;

        egui::Panel::top("connect").show(ui, |ui| {
            ui.horizontal(|ui| {
                ui.label("Server");
                ui.add(egui::TextEdit::singleline(&mut self.url).desired_width(220.0));
                ui.label("Token");
                // Masked; never logged or printed.
                ui.add(
                    egui::TextEdit::singleline(&mut self.token)
                        .password(true)
                        .desired_width(220.0),
                );
                if ui
                    .button(if self.backend.is_some() {
                        "Reconnect"
                    } else {
                        "Connect"
                    })
                    .clicked()
                {
                    self.connect(&ctx);
                }
                match &self.link {
                    Some(Ok(text)) => ui.colored_label(egui::Color32::LIGHT_GREEN, text),
                    Some(Err(text)) => ui.colored_label(egui::Color32::LIGHT_RED, text),
                    None => ui.label(""),
                };
            });
            if let Some(backend) = &self.backend {
                ui.horizontal(|ui| {
                    ui.label("Search");
                    let edit = ui.add(
                        egui::TextEdit::singleline(&mut self.search_text).desired_width(220.0),
                    );
                    if edit.changed() {
                        self.search_seq += 1;
                        backend.search(self.search_seq, &self.search_text);
                    }
                    if edit.gained_focus() && self.hits.is_none() {
                        self.search_seq += 1;
                        backend.search(self.search_seq, &self.search_text);
                    }
                    let status = backend.status();
                    let (text, color) = match &status.state {
                        FeedState::Idle => ("no feed".to_owned(), egui::Color32::GRAY),
                        FeedState::Connecting => ("connecting".into(), egui::Color32::YELLOW),
                        FeedState::Live => ("live".into(), egui::Color32::LIGHT_GREEN),
                        FeedState::Closed => ("closed by the server".into(), egui::Color32::GRAY),
                        FeedState::Failed(why) => {
                            (format!("feed failed: {why}"), egui::Color32::LIGHT_RED)
                        }
                    };
                    ui.colored_label(color, text);
                    ui.label(format!(
                        "quotes {}  dropped {}",
                        status.quotes, status.dropped
                    ));
                });
                ui.horizontal(|ui| {
                    ui.label("Account");
                    match &self.accounts {
                        Some(Ok(list)) if list.is_empty() => {
                            ui.label("no account is readable by this user");
                        }
                        Some(Ok(list)) => {
                            let shown = self
                                .account
                                .as_ref()
                                .map_or("pick an account", |a| &a.title);
                            egui::ComboBox::from_id_salt("account")
                                .selected_text(shown)
                                .show_ui(ui, |ui| {
                                    for hit in list {
                                        let on = self.account.as_ref().map(|a| &a.path)
                                            == Some(&hit.path);
                                        if ui
                                            .selectable_label(on, &hit.title)
                                            .on_hover_text(&hit.path)
                                            .clicked()
                                        {
                                            pick = Some(hit.clone());
                                        }
                                    }
                                });
                            if self.account.is_some() && ui.button("Reconnect account").clicked() {
                                pick = self.account.clone();
                            }
                        }
                        Some(Err(why)) => {
                            ui.colored_label(
                                egui::Color32::LIGHT_RED,
                                format!("accounts failed: {why}"),
                            );
                        }
                        None => match &self.link {
                            // `whoami` failed: no account list is coming, and the link line says why.
                            Some(Err(why)) => {
                                ui.colored_label(
                                    egui::Color32::LIGHT_RED,
                                    format!("accounts not loaded: {why}"),
                                );
                            }
                            _ => {
                                ui.label("loading accounts");
                            }
                        },
                    }
                });
                match &self.hits {
                    Some(Ok(hits)) => {
                        egui::ScrollArea::vertical()
                            .max_height(120.0)
                            .show(ui, |ui| {
                                for hit in hits {
                                    let on = self.selected.as_deref() == Some(hit.path.as_str());
                                    if ui
                                        .selectable_label(on, &hit.title)
                                        .on_hover_text(&hit.path)
                                        .clicked()
                                    {
                                        open = Some(hit.clone());
                                    }
                                }
                            });
                    }
                    Some(Err(why)) => {
                        ui.colored_label(egui::Color32::LIGHT_RED, format!("search failed: {why}"));
                    }
                    None => {}
                }
            }
        });
        if let Some(hit) = open {
            self.open(&hit);
        }
        if let Some(hit) = pick {
            if let Some(backend) = &mut self.backend {
                backend.open_account(&hit.path);
            }
            self.account = Some(hit);
        }

        let state = self.backend.as_ref().and_then(Backend::account_state);
        if let Some(state) = &state {
            egui::Panel::right("account")
                .default_size(360.0)
                .show(ui, |ui| account_panel(ui, state));
        }

        let now = ui.input(|i| i.time);
        let note = now < self.note_until;
        egui::CentralPanel::default().show(ui, |ui| {
            if note {
                // Wake once more when the note expires, even if nothing else repaints an idle window.
                ui.request_repaint_after(std::time::Duration::from_secs_f64(
                    (self.note_until - now).max(0.0),
                ));
                ui.colored_label(
                    egui::Color32::YELLOW,
                    "read-only: this client never places, cancels or modifies an order; the action was ignored",
                );
            }
            match (&mut self.chart, &self.backend) {
                (Some(chart), Some(backend)) => {
                    if chart.show(ui, backend) {
                        self.note_until = now + NOTE_SECONDS;
                        // Now, so the note shows at once; the frame that shows it schedules the expiry wakeup.
                        ui.request_repaint();
                    }
                }
                _ => {
                    ui.label("Connect, search an instrument and select it to open its chart.");
                }
            }
        });
    }
}

fn mark_color(mark: Mark) -> egui::Color32 {
    match mark {
        Mark::Plain => egui::Color32::LIGHT_GRAY,
        Mark::Pending => egui::Color32::YELLOW,
        Mark::Unknown => egui::Color32::LIGHT_RED,
    }
}

fn part_label(ui: &mut egui::Ui, name: &str, part: &PartState) {
    let (text, color) = match part {
        PartState::Idle => ("idle".to_owned(), egui::Color32::GRAY),
        PartState::Loading => ("loading".into(), egui::Color32::YELLOW),
        PartState::Ready => ("read".into(), egui::Color32::LIGHT_GRAY),
        PartState::Live => ("live".into(), egui::Color32::LIGHT_GREEN),
        PartState::Closed => ("closed by the server".into(), egui::Color32::GRAY),
        PartState::Failed(why) => (format!("failed: {why}"), egui::Color32::LIGHT_RED),
    };
    ui.colored_label(color, format!("{name}: {text}"));
}

/// The read-only account: parts, balance, positions and orders. A pending or unknown order is listed here with its
/// TickBrew state; it is never drawn as a working line on the chart.
fn account_panel(ui: &mut egui::Ui, state: &AccountState) {
    ui.heading("Account (read-only)");
    ui.label(format!(
        "{}  owner {}  {}",
        state.path.rsplit('/').next().unwrap_or(&state.path),
        state.owner.as_deref().unwrap_or("?"),
        state.oms.as_deref().unwrap_or("")
    ));
    let p = &state.parts;
    for (name, part) in [
        ("account", &p.account),
        ("instruments", &p.instruments),
        ("balance", &p.balance),
        ("orders", &p.orders),
        ("positions", &p.positions),
    ] {
        part_label(ui, name, part);
    }
    match &state.balance {
        Some((amount, currency)) => ui.label(format!("Balance {amount} {currency}")),
        None => ui.label("Balance: none reported by the engine yet"),
    };
    ui.separator();
    ui.strong(format!("Positions ({})", state.positions.len()));
    egui::ScrollArea::vertical()
        .id_salt("positions")
        .max_height(160.0)
        .show(ui, |ui| {
            egui::Grid::new("positions").striped(true).show(ui, |ui| {
                for row in &state.positions {
                    let color = mark_color(row.mark);
                    ui.colored_label(color, &row.symbol);
                    ui.colored_label(
                        color,
                        if row.mark == Mark::Unknown {
                            "UNKNOWN"
                        } else {
                            &row.state
                        },
                    );
                    ui.colored_label(color, format!("{} {}", row.side, row.quantity));
                    ui.colored_label(color, format!("@ {}", row.avg_px_open));
                    ui.colored_label(color, format!("pnl {} {}", row.realized_pnl, row.currency));
                    ui.end_row();
                }
            });
        });
    ui.separator();
    ui.strong(format!("Orders ({})", state.orders.len()));
    egui::ScrollArea::vertical()
        .id_salt("orders")
        .show(ui, |ui| {
            egui::Grid::new("orders").striped(true).show(ui, |ui| {
                for row in &state.orders {
                    let color = mark_color(row.mark);
                    ui.colored_label(color, &row.symbol);
                    ui.colored_label(color, format!("{} {} {}", row.side, row.kind, row.quantity));
                    let at = match (&row.price, &row.trigger_price) {
                        (Some(p), Some(t)) => format!("@ {p} trig {t}"),
                        (Some(p), None) => format!("@ {p}"),
                        (None, Some(t)) => format!("trig {t}"),
                        (None, None) => String::new(),
                    };
                    ui.colored_label(color, at);
                    ui.colored_label(color, &row.label)
                        .on_hover_text(if row.on_chart {
                            "drawn on the chart"
                        } else {
                            "not drawn on the chart"
                        });
                    ui.end_row();
                }
            });
        });
}

/// The native default: a Gateway on this machine.
#[cfg_attr(target_arch = "wasm32", allow(dead_code))]
const NATIVE_DEFAULT_URL: &str = "http://127.0.0.1:7600";

/// The server URL the form starts with. In a browser it is the page's own origin (the Gateway serves the page with
/// `--static-dir`, so it is same-origin and needs no CORS); natively, or when the page has no usable origin
/// (`file://`, which reports `"null"`), the local Gateway.
#[cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
fn url_from_origin(origin: Option<&str>) -> String {
    match origin.map(str::trim) {
        Some(o) if o.starts_with("http://") || o.starts_with("https://") => o.to_owned(),
        _ => NATIVE_DEFAULT_URL.to_owned(),
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn default_url() -> String {
    url_from_origin(None)
}

#[cfg(target_arch = "wasm32")]
fn default_url() -> String {
    let origin = web_sys::window().and_then(|w| w.location().origin().ok());
    url_from_origin(origin.as_deref())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_web_default_is_the_page_origin() {
        assert_eq!(
            url_from_origin(Some("http://127.0.0.1:7620")),
            "http://127.0.0.1:7620"
        );
        assert_eq!(
            url_from_origin(Some("http://gw.example:8080")),
            "http://gw.example:8080"
        );
    }

    #[test]
    fn without_a_usable_origin_the_default_is_the_local_gateway() {
        for origin in [None, Some("null"), Some(""), Some("file://")] {
            assert_eq!(url_from_origin(origin), "http://127.0.0.1:7600");
        }
        assert_eq!(default_url(), "http://127.0.0.1:7600");
    }
}
