#![cfg(feature = "snapshots")]

use std::path::PathBuf;

use egui::vec2;
use egui_kittest::Harness;
use tempfile::TempDir;
use tickbrew_client::{
    app::TickBrewApp,
    config::{CliConfig, DEFAULT_SERVER},
    state::{AccountOption, Action, AppState, ConnectionState},
    theme::ThemeMode,
};
use tickbrew_client_core::WorkspaceOp;

fn sample_app(mode: ThemeMode) -> TickBrewApp {
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");
    let mut state = AppState::from_workspace_file(
        ws_path,
        CliConfig {
            server: DEFAULT_SERVER.to_owned(),
            token: Some("snapshot-token".to_owned()),
            workspace_path: None,
            help: false,
        },
    );
    state.theme_mode = mode;
    state.show_connect_form = false;
    state.connection = ConnectionState::Connected {
        server: DEFAULT_SERVER.to_owned(),
        user: "trader".to_owned(),
    };
    state.accounts = vec![
        AccountOption {
            path: "adapter:/sim/TickBrew/sim/SIM-001".to_owned(),
            title: "SIM-001".to_owned(),
            broker: Some("TickBrew".to_owned()),
            environment: Some("sim".to_owned()),
        },
        AccountOption {
            path: "adapter:/cTrader/Fusion%20Markets/demo/49906084".to_owned(),
            title: "49906084".to_owned(),
            broker: Some("Fusion Markets".to_owned()),
            environment: Some("demo".to_owned()),
        },
    ];
    state.selected_account = Some(state.accounts[0].path.clone());
    let _ = state.workspace.apply(&[WorkspaceOp::Bind {
        group: Some("A".to_owned()),
        view: None,
        instrument: Some("adapter:/sim/TickBrew/sim/SIM-001/instruments/cfd/EURUSD".to_owned()),
    }]);
    let mut app = TickBrewApp::with_state(state);
    app.dispatch(Action::SetTheme(mode));
    app
}

#[test]
fn window_snapshots_dark_and_light_1440x900() {
    let snapshot_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/snapshots");
    std::fs::create_dir_all(&snapshot_dir).expect("create snapshots dir");

    let mut dark_harness = Harness::builder()
        .with_size(vec2(1440.0, 900.0))
        .build_ui_state(
            |ui, app| {
                app.render_ui(ui);
            },
            sample_app(ThemeMode::Dark),
        );
    dark_harness.run();
    let dark_img = dark_harness.render().expect("render dark snapshot");
    assert_eq!(dark_img.dimensions(), (1440, 900));
    dark_img
        .save(snapshot_dir.join("window_dark.png"))
        .expect("write dark snapshot");

    let mut light_harness = Harness::builder()
        .with_size(vec2(1440.0, 900.0))
        .build_ui_state(
            |ui, app| {
                app.render_ui(ui);
            },
            sample_app(ThemeMode::Light),
        );
    light_harness.run();
    let light_img = light_harness.render().expect("render light snapshot");
    assert_eq!(light_img.dimensions(), (1440, 900));
    light_img
        .save(snapshot_dir.join("window_light.png"))
        .expect("write light snapshot");

    assert_ne!(
        dark_img.as_raw(),
        light_img.as_raw(),
        "dark and light window snapshots must differ visually"
    );
}
