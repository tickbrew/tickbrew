//! TickBrew egui spike: a read-only chart of a Gateway instrument, native or in a browser (wasm32). See
//! `odd/tasks/egui-spike.md`.
//!
//! Natively, set `TICKBREW_EGUI_STATS=1` to print one frame-statistics line (frames, fps, CPU ms per frame) to
//! stderr each second. The statistics are native-only: a browser has no stderr, so the variable is not read there.

mod adapter;
mod app;
mod stats;
mod status;

#[cfg(not(target_arch = "wasm32"))]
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

/// The id of the `<canvas>` in `web/index.html`.
#[cfg(target_arch = "wasm32")]
const CANVAS_ID: &str = "tickbrew_canvas";

#[cfg(target_arch = "wasm32")]
fn main() {
    use wasm_bindgen::JsCast;

    wasm_bindgen_futures::spawn_local(async {
        let canvas = web_sys::window()
            .and_then(|w| w.document())
            .and_then(|d| d.get_element_by_id(CANVAS_ID))
            .and_then(|e| e.dyn_into::<web_sys::HtmlCanvasElement>().ok());
        let Some(canvas) = canvas else {
            web_sys::console::error_1(
                &format!("no <canvas id=\"{CANVAS_ID}\"> in the page").into(),
            );
            return;
        };
        let started = eframe::WebRunner::new()
            .start(
                canvas,
                eframe::WebOptions::default(),
                Box::new(|cc| {
                    adapter::apply_theme(&cc.egui_ctx);
                    Ok(Box::new(app::App::new()))
                }),
            )
            .await;
        if let Err(e) = started {
            web_sys::console::error_1(&e);
        }
    });
}
