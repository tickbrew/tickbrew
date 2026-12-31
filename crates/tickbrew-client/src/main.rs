use std::{process::ExitCode, sync::Arc};

use tickbrew_client::{
    app::TickBrewApp,
    config::{USAGE, parse_command_line},
    control::ControlOptions,
};

fn main() -> ExitCode {
    let line = match parse_command_line(std::env::args_os().skip(1), |k| std::env::var(k)) {
        Ok(line) => line,
        Err(err) => {
            eprintln!("tickbrew-client: {err}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };

    let config = line.config;
    if config.help {
        print!("{USAGE}");
        return ExitCode::SUCCESS;
    }

    let control = line
        .control
        .then(|| ControlOptions::from_env(|k| std::env::var_os(k), line.control_clx));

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
        Box::new(move |cc| {
            let mut app = TickBrewApp::new(config);
            if let Some(control) = control {
                let ctx = cc.egui_ctx.clone();
                if let Err(cause) =
                    app.start_control(control, Arc::new(move || ctx.request_repaint()))
                {
                    eprintln!("tickbrew-client: no control channel: {cause}");
                }
            }
            Ok(Box::new(app))
        }),
    ) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("tickbrew-client: failed to start window: {err}");
            ExitCode::FAILURE
        }
    }
}
