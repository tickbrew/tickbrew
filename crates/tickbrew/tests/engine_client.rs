//! S7: the real client app against a real `serve` and engine, through an engine restart, a stopped engine and
//! "Start engine".

#![cfg(target_os = "linux")]

mod common;

use std::{
    os::unix::net::UnixListener,
    time::{Duration, Instant},
};

use common::{
    ALICE, ID_A, ID_B, SERIAL, SIM_1, Server, engine_child, list, send_signal, wait_until,
};
use egui::{Event, Modifiers, MouseWheelUnit, vec2};
use egui_kittest::{
    Harness,
    kittest::{NodeT, Queryable},
};
use tempfile::TempDir;
use tickbrew_client::{
    app::TickBrewApp,
    config::CliConfig,
    layout::tree_to_arrangement,
    state::{Action, display_symbol},
};

/// Longest wait for the app or the engine: a restart starts a real engine on a machine that may be loaded.
const BOUND: Duration = Duration::from_secs(60);

fn collect_accessible_strings(harness: &Harness<'_, TickBrewApp>) -> Vec<String> {
    let mut out = Vec::new();
    let root = harness.root();
    fn visit(node: egui_kittest::Node<'_>, out: &mut Vec<String>) {
        let ak = node.accesskit_node();
        if let Some(name) = ak.label() {
            out.push(name);
        }
        if let Some(value) = ak.value() {
            out.push(value);
        }
        if let Some(desc) = ak.description() {
            out.push(desc);
        }
        for child in node.children() {
            visit(child, out);
        }
    }
    visit(root, &mut out);
    out
}

fn wait_ui(
    harness: &mut Harness<'_, TickBrewApp>,
    what: &str,
    mut pred: impl FnMut(&Harness<'_, TickBrewApp>, &[String]) -> bool,
) -> Vec<String> {
    let deadline = Instant::now() + BOUND;
    loop {
        harness.step();
        let strings = collect_accessible_strings(harness);
        if pred(harness, &strings) {
            return strings;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {what}; last accessible strings: {strings:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

const CONFIG: &str = r#"{
  "users":[{"name":"alice","token":"dev-alice"}],
  "administrators":["alice"],
  "accounts":[{"id":"SIM-001","owner":"alice","oms":"netting","currency":"USD","starting_balance":"1000000"}],
  "instruments":[{"symbol":"SYN","tick_size":"0.25","size_increment":"1","quote_currency":"USD",
     "start_price":"100.00","top_size":"10"}]
}"#;

#[test]
fn client_recovers_from_an_engine_restart_and_starts_a_stopped_engine() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::configured(CONFIG, &"100.00\n".repeat(20000));
    wait_until("the account", || server.get(SIM_1, Some(ALICE)).0 == 200);
    let ws_dir = TempDir::new().unwrap();
    let config = CliConfig {
        server: format!("http://{}", server.addr),
        token: Some("dev-alice".to_owned()),
        workspace_path: Some(ws_dir.path().join("main.json")),
        help: false,
    };
    let mut h = Harness::builder()
        .with_size(vec2(1440.0, 900.0))
        .build_ui_state(|ui, app| app.render_ui(ui), TickBrewApp::new(config));
    wait_ui(&mut h, "connected", |_, s| {
        s.iter().any(|l| l.contains("SYN") && l.contains("100.25"))
    });
    assert_eq!(server.submit("dev-alice", "SIM-001", ID_B, "99.00").0, 202);
    assert_eq!(server.submit("dev-alice", "SIM-001", ID_A, "100.25").0, 202);
    server.wait_order(ALICE, "SIM-001", ID_A, |o| o["state"] == "filled");
    // The notice counts the position, and its event may follow the fill.
    wait_until("the position", || {
        list(&server, SIM_1, ALICE, "positions").len() == 1
    });
    h.get_by_label("Orders").click();
    wait_ui(&mut h, "working order", |_, s| {
        s.iter()
            .any(|l| l.contains("99.00") && l.contains("accepted"))
    });

    let chart = h
        .state()
        .state()
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "chart")
        .expect("a chart")
        .id
        .clone();
    let syn = h
        .state()
        .state()
        .active_account_view()
        .expect("account view")
        .instruments
        .items
        .iter()
        .map(|entry| entry.path.clone())
        .find(|path| display_symbol(path) == "SYN")
        .expect("SYN");
    h.state_mut().dispatch(Action::BindLinkGroup {
        group_id: "A".to_owned(),
        instrument: Some(syn),
    });
    wait_ui(&mut h, "bars", |h, _| {
        h.state().charts().visible_bars(&chart).is_some()
    });
    let initial = h.state().charts().visible_bars(&chart).unwrap();
    let tile = h.state().tree().tiles.find_pane(&chart).unwrap();
    let center = h.state().tree().tiles.rect(tile).unwrap().center();
    h.hover_at(center);
    h.event(Event::MouseWheel {
        unit: MouseWheelUnit::Line,
        delta: vec2(0.0, 4.0),
        modifiers: Modifiers::NONE,
        phase: egui::TouchPhase::Move,
        source: egui::MouseWheelSource::Wheel,
    });
    wait_ui(&mut h, "zoomed", |h, _| {
        h.state()
            .charts()
            .visible_bars(&chart)
            .is_some_and(|v| v < initial)
    });
    let zoom = h.state().charts().visible_bars(&chart).unwrap();
    let arrangement = tree_to_arrangement(h.state().tree());
    let socket = server.dir.path().join("rt/engine.sock");
    let first = engine_child(server.pid(), &socket, None, BOUND).unwrap();
    send_signal(first, "-KILL");
    // "Engine starting" lasts about a second and may fall between two frames: not waited for.
    let s = wait_ui(&mut h, "restart notice and no marks", |_, s| {
        s.iter().any(|l| l.contains("restarted"))
            && !s.iter().any(|l| {
                l.contains("Engine starting")
                    || l.contains("Engine link lost")
                    || l.contains("last known")
            })
    });
    assert!(
        s.iter()
            .any(|l| l == "The simulated engine restarted: 1 position and 1 order are gone"),
        "{s:?}"
    );

    // Stopped: a foreign listener takes the socket. It does so before the kill, so the restart cannot win it.
    let second = engine_child(server.pid(), &socket, Some(first), BOUND).unwrap();
    std::fs::remove_file(&socket).unwrap();
    let foreign = UnixListener::bind(&socket).unwrap();
    send_signal(second, "-KILL");
    wait_ui(&mut h, "stopped", |_, s| {
        s.iter().any(|l| l.contains("Start engine"))
    });
    drop(foreign);
    std::fs::remove_file(&socket).unwrap();
    // Nothing starts it by itself.
    let until = Instant::now() + Duration::from_secs(4);
    while Instant::now() < until {
        h.step();
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(
        server.get("/v1/ns/engine", Some(ALICE)).1["state"],
        "stopped"
    );
    h.get_by_label("Start engine").click();
    let s = wait_ui(&mut h, "running again", |_, s| {
        !s.iter().any(|l| {
            l.contains("Start engine")
                || l.contains("Engine st")
                || l.contains("Engine link lost")
                || l.contains("last known")
        }) && server.get("/v1/ns/engine", Some(ALICE)).1["state"] == "running"
    });
    let zoom_after = h.state().charts().visible_bars(&chart).unwrap();
    assert!((zoom_after - zoom).abs() < 0.05, "{zoom} -> {zoom_after}");
    assert_eq!(tree_to_arrangement(h.state().tree()), arrangement);
    assert!(s.iter().any(|l| l.starts_with("Bars since ")), "{s:?}");
}
