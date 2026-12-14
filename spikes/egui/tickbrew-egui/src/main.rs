//! TickBrew egui spike: a native, read-only chart of a Gateway instrument. See `odd/tasks/egui-spike.md`.

mod adapter;
mod app;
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
