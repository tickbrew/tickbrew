//! The window: a connect panel, a symbol search and the chart. It knows only the adapter's own types.

use std::sync::Arc;

use crate::{
    adapter::{Backend, ChartView, Event, Hit},
    status::{FeedState, Repaint},
};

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
}

impl App {
    pub fn new() -> Self {
        Self {
            url: "http://127.0.0.1:7600".into(),
            token: String::new(),
            backend: None,
            link: None,
            search_text: String::new(),
            search_seq: 0,
            hits: None,
            selected: None,
            chart: None,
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
    }

    fn drain_events(&mut self) {
        let Some(backend) = &self.backend else { return };
        for event in backend.events() {
            match event {
                Event::Whoami(result) => {
                    self.link = Some(result.map(|user| format!("connected as {user}")))
                }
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
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        self.drain_events();
        let ctx = ui.ctx().clone();
        let mut open: Option<Hit> = None;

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

        egui::CentralPanel::default().show(ui, |ui| match &mut self.chart {
            Some(chart) => chart.show(ui),
            None => {
                ui.label("Connect, search an instrument and select it to open its chart.");
            }
        });
    }
}
