//! End-to-end integration test of `TickBrewApp` against a real Gateway and simulator engine.

mod common;

use std::time::{Duration, Instant};

use common::{ID_A, ID_B, SERIAL, Server};
use egui::vec2;
use egui_kittest::{
    Harness,
    kittest::{NodeT, Queryable},
};
use tempfile::TempDir;
use tickbrew_client::{
    app::TickBrewApp,
    config::CliConfig,
    state::{Action, display_symbol},
};

const ACCOUNT_URL: &str = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001";
const BOUND: Duration = Duration::from_secs(20);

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

/// The legend's close equals the bid of the quote received last.
fn closes_at_last_bid(
    harness: &Harness<'_, TickBrewApp>,
    strings: &[String],
    instrument: &str,
) -> bool {
    let quotes = &harness.state().state().live_data.quotes;
    let Some(quote) = quotes.get(instrument).and_then(|view| view.quote.as_ref()) else {
        return false;
    };
    strings
        .iter()
        .any(|line| line.starts_with("O ") && line.contains(&format!("  C {}  ", quote.bid)))
}

#[test]
fn app_connects_shows_account_quote_order_position_and_survives_server_loss() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut server = Server::real(None);

    // Wait for the engine to announce SIM-001 before connecting the client.
    let ready_deadline = Instant::now() + BOUND;
    while server.get(ACCOUNT_URL, Some("dev-alice")).0 != 200 {
        assert!(
            Instant::now() < ready_deadline,
            "engine never announced SIM-001"
        );
        std::thread::sleep(Duration::from_millis(50));
    }

    let ws_dir = TempDir::new().unwrap();
    let ws_path = ws_dir.path().join("main.json");
    let config = CliConfig {
        server: format!("http://{}", server.addr),
        token: Some("dev-alice".to_owned()),
        workspace_path: Some(ws_path),
        help: false,
    };

    let mut harness = Harness::builder()
        .with_size(vec2(1440.0, 900.0))
        .build_ui_state(
            |ui, app| {
                app.render_ui(ui);
            },
            TickBrewApp::new(config),
        );

    // 1. App connects, discovers SIM-001, and shows the live SYN quote in the Watchlist.
    wait_ui(
        &mut harness,
        "connected account and live SYN quote",
        |_, s| {
            s.iter().any(|line| {
                line.contains("SYN") && line.contains("100.00") && line.contains("100.25")
            })
        },
    );

    // The chart of the link group bound to SYN closes its last bar at the last bid received.
    let syn = harness
        .state()
        .state()
        .active_account_view()
        .expect("account view")
        .instruments
        .items
        .iter()
        .map(|entry| entry.path.clone())
        .find(|path| display_symbol(path) == "SYN")
        .expect("SYN is an instrument of the account");
    harness.state_mut().dispatch(Action::BindLinkGroup {
        group_id: "A".to_owned(),
        instrument: Some(syn.clone()),
    });
    wait_ui(&mut harness, "chart closing at the last bid", |h, s| {
        closes_at_last_bid(h, s, &syn)
    });

    // Switch to Account tab to verify account details are rendered live.
    harness.get_by_label("Account").click();
    wait_ui(&mut harness, "account summary with balance", |_, s| {
        s.iter().any(|l| l.contains("SIM-001"))
            && s.iter().any(|l| l.contains("TickBrew"))
            && s.iter().any(|l| l.contains("1000000"))
    });

    // 2. Submit a resting buy limit order (stays working) and a crossing buy limit order (fills & opens position).
    assert_eq!(server.submit("dev-alice", "SIM-001", ID_B, "99.00").0, 202);
    assert_eq!(server.submit("dev-alice", "SIM-001", ID_A, "100.25").0, 202);

    // Switch to Orders tab: working order (99.00 accepted) appears by default.
    harness.get_by_label("Orders").click();
    wait_ui(&mut harness, "working order row in Orders", |_, s| {
        s.iter()
            .any(|l| l.contains("SYN") && l.contains("99.00") && l.contains("accepted"))
    });

    // Switch Orders filter to "All" to verify the filled order reached its final state.
    harness.get_by_label("All").click();
    wait_ui(&mut harness, "filled order row in Orders All", |_, s| {
        s.iter()
            .any(|l| l.contains("SYN") && l.contains("100.25") && l.contains("filled"))
    });

    // 3. Switch to Positions tab and verify the opened SYN long position appears.
    harness.get_by_label("Positions").click();
    wait_ui(&mut harness, "opened SYN long position", |_, s| {
        s.iter()
            .any(|l| l.contains("SYN") && l.contains("Long") && l.contains("100.25"))
    });

    // 4. Terminate the server: existing rows stay visible and the S6 lost-link strip appears.
    server.terminate();
    let after_loss = wait_ui(
        &mut harness,
        "lost-link strip with rows and bars preserved after server terminate",
        |h, s| {
            let has_strip = s.iter().any(|l| l.contains("Link lost - last known data"));
            let has_quote = s
                .iter()
                .any(|l| l.contains("SYN") && l.contains("100.00") && l.contains("100.25"));
            let has_pos = s
                .iter()
                .any(|l| l.contains("SYN") && l.contains("Long") && l.contains("100.25"));
            let has_bars = s.iter().any(|l| l.starts_with("Bars since "));
            has_strip && has_quote && has_pos && has_bars && closes_at_last_bid(h, s, &syn)
        },
    );
    assert!(
        after_loss
            .iter()
            .any(|l| l.contains("Link lost - last known data"))
    );
}

/// Whether a table row shows all of `words`.
fn row(strings: &[String], words: &[&str]) -> bool {
    strings.iter().any(|l| words.iter().all(|w| l.contains(w)))
}

#[test]
fn the_panic_close_cancels_and_closes_and_a_stopped_gateway_gets_nothing() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut server = Server::real(None);
    let ready_deadline = Instant::now() + BOUND;
    while server.get(ACCOUNT_URL, Some("dev-alice")).0 != 200 {
        assert!(
            Instant::now() < ready_deadline,
            "engine never announced SIM-001"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    // One working order and one open position.
    assert_eq!(server.submit("dev-alice", "SIM-001", ID_B, "99.00").0, 202);
    assert_eq!(server.submit("dev-alice", "SIM-001", ID_A, "100.25").0, 202);
    server.wait_order("dev-alice", "SIM-001", ID_B, |o| o["state"] == "accepted");
    server.wait_order("dev-alice", "SIM-001", ID_A, |o| o["state"] == "filled");

    let ws_dir = TempDir::new().unwrap();
    let config = CliConfig {
        server: format!("http://{}", server.addr),
        token: Some("dev-alice".to_owned()),
        workspace_path: Some(ws_dir.path().join("main.json")),
        help: false,
    };
    let mut harness = Harness::builder()
        .with_size(vec2(1440.0, 900.0))
        .build_ui_state(
            |ui, app| {
                app.render_ui(ui);
            },
            TickBrewApp::new(config),
        );
    wait_ui(&mut harness, "the open position", |_, s| {
        row(s, &["SYN", "Long", "100.25"])
    });
    harness.get_by_label("Orders").click();
    wait_ui(&mut harness, "the working order", |_, s| {
        row(s, &["SYN", "99.00", "accepted"])
    });

    harness.get_by_label("Panic close SIM-001").click();
    wait_ui(&mut harness, "the confirmation", |h, _| {
        h.query_by_label("Close everything").is_some()
    });
    wait_ui(&mut harness, "what the client knows", |_, s| {
        row(s, &["1 working order and 1 open position"])
    });
    harness.get_by_label("Close everything").click();
    wait_ui(&mut harness, "the done panel", |h, _| {
        h.query_by_label("Panic close of SIM-001: Done").is_some()
    });
    let done = collect_accessible_strings(&harness);
    assert!(row(&done, &["order SYN", ": canceled"]), "{done:?}");
    assert!(row(&done, &["position SYN", ": closed"]), "{done:?}");

    // The tables: the working order is canceled and no position is open.
    harness.get_by_label("Dismiss result").click();
    harness.step();
    harness.get_by_label("All").click();
    wait_ui(&mut harness, "the canceled order", |_, s| {
        row(s, &["SYN", "99.00", "canceled"])
    });
    harness.get_by_label("Positions").click();
    wait_ui(&mut harness, "no open position", |h, s| {
        let open = h
            .state()
            .state()
            .active_account_view()
            .is_none_or(|v| v.positions.items.iter().any(|p| p.state != "closed"));
        !open && !row(s, &["SYN", "Long", "100.25"])
    });

    server.terminate();
    harness.get_by_label("Panic close SIM-001").click();
    wait_ui(
        &mut harness,
        "the confirmation without a Gateway",
        |h, _| h.query_by_label("Close everything").is_some(),
    );
    // One more frame: the first one of a dialog only measures it.
    harness.step();
    harness.get_by_label("Close everything").click();
    let gone = wait_ui(&mut harness, "nothing was sent", |h, _| {
        h.query_by_label("Panic close of SIM-001: Nothing was sent")
            .is_some()
    });
    assert!(
        row(&gone, &["Nothing was done", "cannot connect"]),
        "{gone:?}"
    );
}
