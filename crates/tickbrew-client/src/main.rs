use std::process::ExitCode;

use tickbrew_client::{
    app::TickBrewApp,
    config::{USAGE, parse_args},
};

fn main() -> ExitCode {
    let config = match parse_args(std::env::args_os().skip(1), |k| std::env::var(k)) {
        Ok(cfg) => cfg,
        Err(err) => {
            eprintln!("tickbrew-client: {err}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };

    if config.help {
        print!("{USAGE}");
        return ExitCode::SUCCESS;
    }

    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_title("TickBrew")
            .with_inner_size([1440.0, 900.0])
            .with_min_inner_size([960.0, 600.0]),
        ..Default::default()
    };

    match eframe::run_native(
        "TickBrew",
        options,
        Box::new(move |_cc| Ok(Box::new(TickBrewApp::new(config)))),
    ) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("tickbrew-client: failed to start window: {err}");
            ExitCode::FAILURE
        }
    }
}
