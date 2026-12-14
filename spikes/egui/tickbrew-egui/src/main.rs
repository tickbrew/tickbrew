//! TickBrew egui spike: a native, read-only chart of a Gateway instrument. See `odd/tasks/egui-spike.md`.
//!
//! Set `TICKBREW_EGUI_STATS=1` to print one frame-statistics line (frames, fps, CPU ms per frame) to stderr each second.

mod adapter;
mod app;
mod stats;
mod status;

fn main() -> eframe::Result {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default().with_inner_size([1280.0, 720.0]),
        ..Default::default()
    };
    eframe::run_native(
        "TickBrew (egui spike)",
        options,
        Box::new(|cc| {
            adapter::apply_theme(&cc.egui_ctx);
            Ok(Box::new(app::App::new()))
        }),
    )
}
