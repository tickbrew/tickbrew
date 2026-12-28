use std::{collections::BTreeMap, path::PathBuf};

use egui::vec2;
use egui_kittest::{
    Harness,
    kittest::{NodeT, Queryable},
};
use jiff::{civil::date, tz::TimeZone};
use serde_json::json;
use tempfile::TempDir;
use tickbrew_client::{
    app::TickBrewApp,
    config::{CliConfig, DEFAULT_SERVER},
    rules::{
        can_follow_link_group, next_link_group_color, next_link_group_id,
        required_quote_instruments,
    },
    state::{
        AccountOption, Action, AppState, ConnectionState, LiveData, SymbolSearchTarget,
        WorkspaceStatus,
    },
    theme::{LINK_GROUP_COLORS, Theme},
};
use tickbrew_client_core::{
    AccountStore, AccountStream, LinkGroup, QuoteStore, WatchEvent, Workspace, WorkspaceOp,
    types::Instruments,
};

const SIM: &str = "adapter:/sim/TickBrew/sim/SIM-001";
const ACC2: &str = "adapter:/cTrader/Fusion%20Markets/demo/49906084";
const T0: u64 = 1_766_599_200_000_000_000; // 2025-12-24 18:00:00 UTC
const SEC: u64 = 1_000_000_000;
const MINUTE: u64 = 60 * SEC;

fn inst_path(account: &str, symbol: &str) -> String {
    format!("{account}/instruments/cfd/{symbol}")
}

fn connected_config(workspace_path: Option<PathBuf>) -> CliConfig {
    CliConfig {
        server: DEFAULT_SERVER.to_owned(),
        token: Some("test-token".to_owned()),
        workspace_path,
        help: false,
    }
}

fn build_harness(app: TickBrewApp) -> Harness<'static, TickBrewApp> {
    Harness::builder()
        .with_size(vec2(1440.0, 900.0))
        .build_ui_state(
            |ui, app| {
                app.render_ui(ui);
            },
            app,
        )
}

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

fn make_account_store(account: &str, symbols: &[(&str, &str, u32, &str)]) -> AccountStore {
    let mut store = AccountStore::new(account);
    let items: Vec<serde_json::Value> = symbols
        .iter()
        .map(|(sym, desc, prec, tick)| {
            json!({
                "path": inst_path(account, sym),
                "symbol": sym,
                "kind": "cfd",
                "description": desc,
                "quote_currency": "USD",
                "price_precision": prec,
                "tick_size": tick,
                "size_increment": "1"
            })
        })
        .collect();
    let instruments: Instruments = serde_json::from_value(json!({ "instruments": items })).unwrap();
    store.apply_instruments(Ok(instruments));
    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({ "type": "snapshot", "positions": [] })),
    );
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({ "type": "snapshot", "orders": [] })),
    );
    store.apply(
        AccountStream::ExternalOrders,
        WatchEvent::Message(json!({ "type": "snapshot", "external_orders": [] })),
    );
    store.apply(
        AccountStream::Balance,
        WatchEvent::Message(json!({
            "type": "balance",
            "path": account,
            "currency": "USD",
            "balance": "10000.00",
            "ts_event": T0
        })),
    );
    store.apply(
        AccountStream::Link,
        WatchEvent::Message(json!({
            "type": "link",
            "path": account,
            "state": "current",
            "connected": true,
            "ts_event": T0
        })),
    );
    store
}

fn make_quotes_and_bars(
    account: &str,
    specs: &[(&str, &str, &str)],
) -> (
    BTreeMap<String, tickbrew_client_core::QuoteView>,
    BTreeMap<String, tickbrew_client_core::BarsView>,
) {
    let mut quotes = BTreeMap::new();
    let mut bars = BTreeMap::new();
    for (sym, bid, ask) in specs {
        let path = inst_path(account, sym);
        let mut qstore = QuoteStore::new(&format!("{path}/quotes"));
        for minute in 0..3u64 {
            qstore.apply(WatchEvent::Message(json!({
                "type": "quote",
                "path": path,
                "bid": bid,
                "ask": ask,
                "ts_event": T0 + minute * MINUTE + 5 * SEC
            })));
        }
        bars.insert(path.clone(), qstore.bars(MINUTE));
        quotes.insert(path, qstore.view());
    }
    (quotes, bars)
}

fn live_state_in_dir(ws_path: PathBuf) -> AppState {
    let mut state = AppState::from_workspace_file(ws_path, connected_config(None));
    state.show_connect_form = false;
    state.clock_override = Some((TimeZone::UTC, date(2025, 12, 24)));
    state.connection = ConnectionState::Connected {
        server: DEFAULT_SERVER.to_owned(),
        user: "trader".to_owned(),
    };
    state.accounts = vec![
        AccountOption {
            path: SIM.to_owned(),
            title: "SIM-001".to_owned(),
            broker: Some("TickBrew".to_owned()),
            environment: Some("sim".to_owned()),
            currency: Some("USD".to_owned()),
        },
        AccountOption {
            path: ACC2.to_owned(),
            title: "49906084".to_owned(),
            broker: Some("Fusion Markets".to_owned()),
            environment: Some("demo".to_owned()),
            currency: Some("USD".to_owned()),
        },
    ];
    state.selected_account = Some(SIM.to_owned());

    let store = make_account_store(
        SIM,
        &[
            ("EURUSD", "Euro vs US Dollar", 5, "0.00001"),
            ("GBPUSD", "British Pound vs US Dollar", 5, "0.00001"),
            ("XAUUSD", "Gold Spot vs US Dollar", 2, "0.01"),
        ],
    );
    let (quotes, bars) = make_quotes_and_bars(
        SIM,
        &[
            ("EURUSD", "1.08500", "1.08510"),
            ("GBPUSD", "1.26800", "1.26820"),
            ("XAUUSD", "2640.50", "2641.00"),
        ],
    );
    state.set_live_data(LiveData {
        account_path: Some(SIM.to_owned()),
        account_view: Some(store.view()),
        quotes,
        bars,
    });
    state
}

#[test]
fn two_charts_with_two_different_symbols_create_group_and_round_trip() {
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");
    let mut state = live_state_in_dir(ws_path.clone());
    let eur = inst_path(SIM, "EURUSD");
    let gbp = inst_path(SIM, "GBPUSD");
    state
        .workspace
        .apply(&[WorkspaceOp::Bind {
            group: Some("A".to_owned()),
            view: None,
            instrument: Some(eur.clone()),
        }])
        .unwrap();

    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    // Add a second Chart via the top bar menu.
    harness.get_by_label("Add module").click();
    harness.run();
    harness.get_by_label("Add Chart").click();
    harness.run();

    let chart_ids: Vec<String> = harness
        .state()
        .state()
        .workspace
        .layout
        .views
        .iter()
        .filter(|v| v.kind == "chart")
        .map(|v| v.id.clone())
        .collect();
    assert_eq!(chart_ids.len(), 2, "expected two charts");
    let chart1_id = chart_ids[0].clone();
    let chart2_id = chart_ids[1].clone();

    // Open the second chart's module menu and create a new link group using a color swatch.
    let menus: Vec<_> = harness
        .query_all_by_label("Module menu for Chart")
        .collect();
    assert_eq!(menus.len(), 2, "expected two Chart module menus");
    let rev_before = harness.state().state().workspace.revision;
    menus[1].click();
    harness.run();

    let swatch = harness
        .query_by_label("New group, orange")
        .expect("New group, orange swatch must exist in Chart module menu");
    swatch.click();
    harness.run();

    let st = harness.state().state();
    // Created atomically in a single apply (revision incremented by 1).
    assert_eq!(
        st.workspace.revision,
        rev_before + 1,
        "creating a link group, linking the module, and copying its instrument must be one workspace.apply"
    );
    assert_eq!(st.active_link_group.as_deref(), Some("B"));
    assert_eq!(
        st.workspace.layout.link_groups.len(),
        2,
        "expected link groups A and B"
    );
    assert_eq!(st.workspace.layout.link_groups[0].color, "#3b82f6");
    assert_eq!(st.workspace.layout.link_groups[1].id, "B");
    assert_ne!(st.workspace.layout.link_groups[1].color, "#3b82f6");

    // Chart 2 moved to Group B and kept EURUSD so it does not go blank; Chart 1 stays on Group A.
    assert_eq!(st.workspace.instrument_of(&chart2_id), Some(eur.as_str()));
    assert_eq!(st.workspace.instrument_of(&chart1_id), Some(eur.as_str()));
    let c1_group = st
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.id == chart1_id)
        .unwrap()
        .link_group
        .as_deref();
    let c2_group = st
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.id == chart2_id)
        .unwrap()
        .link_group
        .as_deref();
    assert_eq!(c1_group, Some("A"));
    assert_eq!(c2_group, Some("B"));

    // Choose GBPUSD from the top bar symbol search (acts on active group B).
    let sym_btn = harness
        .query_all_by_role(egui::Role::Button)
        .find(|n| {
            n.accesskit_node()
                .label()
                .is_some_and(|l| l.starts_with("Active symbol"))
        })
        .expect("Active symbol button must exist");
    sym_btn.click();
    harness.run();

    let gbp_hit = harness
        .query_all_by_role(egui::Role::Button)
        .find(|n| {
            n.accesskit_node()
                .label()
                .is_some_and(|l| l.contains("GBPUSD (cfd)"))
        })
        .expect("GBPUSD must appear in symbol search");
    gbp_hit.click();
    harness.run();

    // Chart 2 now shows GBPUSD while Chart 1 kept EURUSD!
    let st = harness.state().state();
    assert_eq!(st.workspace.instrument_of(&chart1_id), Some(eur.as_str()));
    assert_eq!(st.workspace.instrument_of(&chart2_id), Some(gbp.as_str()));

    let acc = collect_accessible_strings(&harness);
    assert!(
        acc.iter().any(|s| s.contains("EURUSD · 1m")),
        "first chart must keep showing EURUSD; got {acc:?}"
    );
    assert!(
        acc.iter().any(|s| s.contains("GBPUSD · 1m")),
        "second chart must show GBPUSD; got {acc:?}"
    );

    // Watchlist menu also offers "New group", while Positions menu does not.
    harness.get_by_label("Module menu for Watchlist").click();
    harness.run();
    assert!(
        harness.query_by_label("New group, blue").is_some(),
        "Watchlist menu must show New group color swatches"
    );
    harness.key_press(egui::Key::Escape);
    harness.run();

    harness.get_by_label("Module menu for Positions").click();
    harness.run();
    assert!(
        harness.query_by_label("New group, blue").is_none(),
        "Positions menu must NOT show New group color swatches"
    );
    harness.key_press(egui::Key::Escape);
    harness.run();

    // Save, reload from disk into a fresh app, and verify exact round-trip.
    harness.state_mut().state_mut().save_workspace_now();
    let expected_ws = harness.state().state().workspace.clone();

    let mut reloaded = live_state_in_dir(ws_path);
    assert_eq!(reloaded.workspace, expected_ws);
    assert_eq!(
        reloaded.workspace.instrument_of(&chart1_id),
        Some(eur.as_str())
    );
    assert_eq!(
        reloaded.workspace.instrument_of(&chart2_id),
        Some(gbp.as_str())
    );
    let _ = &mut reloaded;
}

#[test]
fn top_bar_group_selector_changes_active_group_without_touching_document() {
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");
    let mut state = live_state_in_dir(ws_path);
    let eur = inst_path(SIM, "EURUSD");
    let gbp = inst_path(SIM, "GBPUSD");
    let xau = inst_path(SIM, "XAUUSD");
    state
        .workspace
        .apply(&[
            WorkspaceOp::SetLinkGroup {
                id: "B".to_owned(),
                color: Some("#ea580c".to_owned()),
            },
            WorkspaceOp::SetLinkGroup {
                id: "C".to_owned(),
                color: Some("#16a34a".to_owned()),
            },
            WorkspaceOp::Bind {
                group: Some("A".to_owned()),
                view: None,
                instrument: Some(eur.clone()),
            },
            WorkspaceOp::Bind {
                group: Some("B".to_owned()),
                view: None,
                instrument: Some(gbp.clone()),
            },
        ])
        .unwrap();
    state.save_workspace_now();
    let rev_saved = state.workspace.revision;
    assert_eq!(state.workspace_status, WorkspaceStatus::Saved);

    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    // Click the top bar group selector dot ("Active link group: A").
    let selector = harness
        .query_by_label("Active link group: A")
        .expect("top bar must have Active link group: A control");
    selector.click();
    harness.run();

    // Menu lists all groups with their symbol or "No symbol", and marks active A.
    let group_a_item = harness
        .query_all_by_role(egui::Role::Button)
        .find(|n| {
            n.accesskit_node()
                .label()
                .is_some_and(|l| l.contains("Group A") && l.contains("EURUSD"))
        })
        .expect("menu must list Group A with EURUSD");
    assert_eq!(
        group_a_item.accesskit_node().toggled(),
        Some(egui::accesskit::Toggled::True),
        "Group A must be marked active"
    );

    let group_c_item = harness
        .query_all_by_role(egui::Role::Button)
        .find(|n| {
            n.accesskit_node()
                .label()
                .is_some_and(|l| l.contains("Group C") && l.contains("No symbol"))
        })
        .expect("menu must list Group C with No symbol");
    assert_eq!(
        group_c_item.accesskit_node().toggled(),
        Some(egui::accesskit::Toggled::False)
    );

    let group_b_item = harness
        .query_all_by_role(egui::Role::Button)
        .find(|n| {
            n.accesskit_node()
                .label()
                .is_some_and(|l| l.contains("Group B") && l.contains("GBPUSD"))
        })
        .expect("menu must list Group B with GBPUSD");
    assert_eq!(
        group_b_item.accesskit_node().toggled(),
        Some(egui::accesskit::Toggled::False)
    );
    group_b_item.click();
    harness.run();

    // Active group is now B, document revision and Saved status untouched, bindings unchanged.
    let st = harness.state().state();
    assert_eq!(st.active_link_group.as_deref(), Some("B"));
    assert_eq!(
        st.workspace.revision, rev_saved,
        "selecting active link group must not change workspace revision"
    );
    assert_eq!(
        st.workspace_status,
        WorkspaceStatus::Saved,
        "selecting active link group must not mark workspace dirty"
    );
    assert_eq!(
        st.workspace.live.bindings.get("A").map(String::as_str),
        Some(eur.as_str())
    );
    assert_eq!(
        st.workspace.live.bindings.get("B").map(String::as_str),
        Some(gbp.as_str())
    );
    assert!(harness.query_by_label("Active link group: B").is_some());
    assert!(harness.query_by_label("Active symbol: GBPUSD").is_some());

    // Now use the top bar symbol search -> binds active group B to XAUUSD, leaving A on EURUSD.
    harness.get_by_label("Active symbol: GBPUSD").click();
    harness.run();
    let xau_hit = harness
        .query_all_by_role(egui::Role::Button)
        .find(|n| {
            n.accesskit_node()
                .label()
                .is_some_and(|l| l.contains("XAUUSD (cfd)"))
        })
        .expect("XAUUSD must appear in search");
    xau_hit.click();
    harness.run();

    let st = harness.state().state();
    assert_eq!(
        st.workspace.live.bindings.get("A").map(String::as_str),
        Some(eur.as_str())
    );
    assert_eq!(
        st.workspace.live.bindings.get("B").map(String::as_str),
        Some(xau.as_str())
    );

    // Adding a new Chart links it to the active group B.
    harness.get_by_label("Add module").click();
    harness.run();
    harness.get_by_label("Add Chart").click();
    harness.run();
    let last_chart = harness
        .state()
        .state()
        .workspace
        .layout
        .views
        .iter()
        .rev()
        .find(|v| v.kind == "chart")
        .unwrap();
    assert_eq!(last_chart.link_group.as_deref(), Some("B"));
}

#[test]
fn unlinked_chart_keeps_symbol_and_takes_another_without_changing_group() {
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");
    let mut state = live_state_in_dir(ws_path);
    let eur = inst_path(SIM, "EURUSD");
    let gbp = inst_path(SIM, "GBPUSD");
    state
        .workspace
        .apply(&[WorkspaceOp::Bind {
            group: Some("A".to_owned()),
            view: None,
            instrument: Some(eur.clone()),
        }])
        .unwrap();

    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    // Linked chart does NOT show "Choose symbol for Chart".
    assert!(
        harness.query_by_label("Choose symbol for Chart").is_none(),
        "linked chart must not show Choose symbol button"
    );

    // Add a second chart so Chart 1 stays in Group A while we unlink Chart 2.
    harness.get_by_label("Add module").click();
    harness.run();
    harness.get_by_label("Add Chart").click();
    harness.run();

    let chart_ids: Vec<String> = harness
        .state()
        .state()
        .workspace
        .layout
        .views
        .iter()
        .filter(|v| v.kind == "chart")
        .map(|v| v.id.clone())
        .collect();
    let chart1_id = chart_ids[0].clone();
    let chart2_id = chart_ids[1].clone();

    // Unlink Chart 2 via its module menu: keeps EURUSD in the same apply!
    let rev_before = harness.state().state().workspace.revision;
    let menus: Vec<_> = harness
        .query_all_by_label("Module menu for Chart")
        .collect();
    menus[1].click();
    harness.run();
    harness.get_by_label("Unlinked").click();
    harness.run();

    let st = harness.state().state();
    assert_eq!(
        st.workspace.revision,
        rev_before + 1,
        "unlinking and keeping the instrument must happen in one apply"
    );
    let chart2 = st
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.id == chart2_id)
        .unwrap();
    assert_eq!(chart2.link_group, None);
    assert_eq!(
        st.workspace.instrument_of(&chart2_id),
        Some(eur.as_str()),
        "unlinked chart must keep the instrument it was showing"
    );

    // Now the unlinked chart has "Choose symbol for Chart" in its header (and only 1 such button).
    let choose_btns: Vec<_> = harness
        .query_all_by_label("Choose symbol for Chart")
        .collect();
    assert_eq!(
        choose_btns.len(),
        1,
        "only the unlinked chart should show Choose symbol for Chart"
    );
    choose_btns[0].click();
    harness.run();

    // Pick GBPUSD from the unlinked chart's symbol search.
    let gbp_hit = harness
        .query_all_by_role(egui::Role::Button)
        .find(|n| {
            n.accesskit_node()
                .label()
                .is_some_and(|l| l.contains("GBPUSD (cfd)"))
        })
        .expect("GBPUSD must appear in view symbol search");
    gbp_hit.click();
    harness.run();

    let st = harness.state().state();
    assert_eq!(
        st.workspace.instrument_of(&chart2_id),
        Some(gbp.as_str()),
        "unlinked chart must bind to GBPUSD"
    );
    assert_eq!(
        st.workspace.instrument_of(&chart1_id),
        Some(eur.as_str()),
        "Group A and linked Chart 1 must remain on EURUSD"
    );
    assert_eq!(
        st.workspace.live.bindings.get("A").map(String::as_str),
        Some(eur.as_str())
    );
    let quotes_needed = required_quote_instruments(&st.workspace, Some(SIM), &[]);
    assert!(
        quotes_needed.contains(&gbp),
        "unlinked chart's bound instrument must be requested for live quotes"
    );

    // Empty state of an unlinked chart tells the user how to choose a symbol (not "in the top bar").
    harness.state_mut().dispatch(Action::BindView {
        view_id: chart2_id.clone(),
        instrument: None,
    });
    harness.run();
    let acc = collect_accessible_strings(&harness);
    assert!(
        acc.iter()
            .any(|s| s.contains("No instrument") && !s.contains("in the top bar")),
        "unlinked chart empty state must explain how to choose a symbol on the chart; got {acc:?}"
    );

    // Unlinking a watchlist also keeps its instrument in the same apply.
    let wl_id = harness
        .state()
        .state()
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "watchlist")
        .unwrap()
        .id
        .clone();
    let rev_wl = harness.state().state().workspace.revision;
    harness.get_by_label("Module menu for Watchlist").click();
    harness.run();
    harness.get_by_label("Unlinked").click();
    harness.run();
    assert_eq!(harness.state().state().workspace.revision, rev_wl + 1);
    assert_eq!(
        harness.state().state().workspace.instrument_of(&wl_id),
        Some(eur.as_str()),
        "unlinking watchlist must keep its instrument"
    );

    // Linking Chart 2 back to Group A shows Group A's symbol (EURUSD), clears its old unlinked
    // view binding, and hides Choose symbol.
    harness.state_mut().dispatch(Action::BindView {
        view_id: chart2_id.clone(),
        instrument: Some(gbp.clone()),
    });
    harness.run();
    harness.state_mut().dispatch(Action::SetModuleLinkGroup {
        view_id: chart2_id.clone(),
        link_group: Some("A".to_owned()),
    });
    harness.run();
    assert_eq!(
        harness.state().state().workspace.instrument_of(&chart2_id),
        Some(eur.as_str())
    );
    assert!(
        !harness
            .state()
            .state()
            .workspace
            .live
            .views
            .contains_key(&chart2_id),
        "linking an unlinked chart back to a group must clear its orphaned unlinked binding"
    );
    assert!(harness.query_by_label("Choose symbol for Chart").is_none());

    // Creating a new group from an unlinked chart transfers its symbol to the new group and
    // clears its unlinked view binding in one apply.
    harness.state_mut().dispatch(Action::SetModuleLinkGroup {
        view_id: chart2_id.clone(),
        link_group: None,
    });
    harness.state_mut().dispatch(Action::BindView {
        view_id: chart2_id.clone(),
        instrument: Some(gbp.clone()),
    });
    harness.run();
    let rev_from_unlinked = harness.state().state().workspace.revision;
    harness.state_mut().dispatch(Action::CreateLinkGroup {
        view_id: chart2_id.clone(),
        color: None,
    });
    harness.run();
    assert_eq!(
        harness.state().state().workspace.revision,
        rev_from_unlinked + 1
    );
    assert_eq!(
        harness.state().state().active_link_group.as_deref(),
        Some("B")
    );
    assert_eq!(
        harness.state().state().workspace.instrument_of(&chart2_id),
        Some(gbp.as_str())
    );
    assert!(
        !harness
            .state()
            .state()
            .workspace
            .live
            .views
            .contains_key(&chart2_id)
    );

    // Panic close still closes the unlinked chart's symbol search when its confirmation opens.
    harness.state_mut().dispatch(Action::SetModuleLinkGroup {
        view_id: chart2_id.clone(),
        link_group: None,
    });
    harness.run();
    harness.get_by_label("Choose symbol for Chart").click();
    harness.run();
    assert!(harness.state().state().symbol_search.is_some());
    harness.get_by_label("Panic close SIM-001").click();
    harness.run();
    assert!(
        harness.state().state().symbol_search.is_none(),
        "opening panic close confirmation must close the unlinked chart symbol search"
    );
}

#[test]
fn account_switch_rebinds_both_groups_and_unlinked_chart_and_pending_new_group() {
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");
    let state = live_state_in_dir(ws_path);
    let eur1 = inst_path(SIM, "EURUSD");
    let gbp1 = inst_path(SIM, "GBPUSD");
    let xau1 = inst_path(SIM, "XAUUSD");

    // Add a second and third chart: Chart 1 in A (EURUSD), Chart 2 in B (GBPUSD), Chart 3 unlinked (XAUUSD).
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();
    harness.state_mut().dispatch(Action::AddModule {
        kind: "chart".to_owned(),
    });
    harness.state_mut().dispatch(Action::AddModule {
        kind: "chart".to_owned(),
    });
    harness.run();

    let chart_ids: Vec<String> = harness
        .state()
        .state()
        .workspace
        .layout
        .views
        .iter()
        .filter(|v| v.kind == "chart")
        .map(|v| v.id.clone())
        .collect();
    let c1 = chart_ids[0].clone();
    let c2 = chart_ids[1].clone();
    let c3 = chart_ids[2].clone();

    harness
        .state_mut()
        .state_mut()
        .workspace
        .apply(&[
            WorkspaceOp::SetLinkGroup {
                id: "B".to_owned(),
                color: Some("#ea580c".to_owned()),
            },
            WorkspaceOp::SetView {
                id: c2.clone(),
                settings: None,
                link_group: Some(Some("B".to_owned())),
            },
            WorkspaceOp::SetView {
                id: c3.clone(),
                settings: None,
                link_group: Some(None),
            },
            WorkspaceOp::Bind {
                group: Some("A".to_owned()),
                view: None,
                instrument: Some(eur1),
            },
            WorkspaceOp::Bind {
                group: Some("B".to_owned()),
                view: None,
                instrument: Some(gbp1),
            },
            WorkspaceOp::Bind {
                group: None,
                view: Some(c3.clone()),
                instrument: Some(xau1),
            },
        ])
        .unwrap();
    harness.run();

    // Switch to ACC2; instruments are NOT current yet -> pending_account_rebind is active.
    harness
        .state_mut()
        .dispatch(Action::SelectAccount(ACC2.to_owned()));
    harness.run();
    assert!(harness.state().state().is_pending_account_rebind());

    // While the account switch is pending, create a new group C from Chart 1 (which was on Group A / EURUSD).
    let menus: Vec<_> = harness
        .query_all_by_label("Module menu for Chart")
        .collect();
    menus[0].click();
    harness.run();
    harness
        .query_by_label("New group, green")
        .expect("New group, green swatch must exist")
        .click();
    harness.run();

    // Group C must exist, must be linked to Chart 1, and must NOT be bound to SIM's instrument!
    let st = harness.state().state();
    assert!(
        st.workspace.layout.link_groups.iter().any(|g| g.id == "C"),
        "Group C created during pending rebind must exist"
    );
    assert_eq!(
        st.workspace.live.bindings.get("C"),
        None,
        "Group C created during pending rebind must not be bound to the old account"
    );

    // Now ACC2 instruments arrive as Current (EURUSD, GBPUSD, XAUUSD).
    let store2 = make_account_store(
        ACC2,
        &[
            ("EURUSD", "Euro vs US Dollar", 5, "0.00001"),
            ("GBPUSD", "British Pound vs US Dollar", 5, "0.00001"),
            ("XAUUSD", "Gold Spot vs US Dollar", 2, "0.01"),
        ],
    );
    harness.state_mut().state_mut().live_data.account_view = Some(store2.view());
    harness.run();

    let st = harness.state().state();
    assert!(!st.is_pending_account_rebind());
    assert_eq!(
        st.workspace.live.bindings.get("A").map(String::as_str),
        Some(inst_path(ACC2, "EURUSD").as_str()),
        "Group A must rebind to ACC2 EURUSD"
    );
    assert_eq!(
        st.workspace.live.bindings.get("B").map(String::as_str),
        Some(inst_path(ACC2, "GBPUSD").as_str()),
        "Group B must rebind to ACC2 GBPUSD"
    );
    assert_eq!(
        st.workspace.live.bindings.get("C").map(String::as_str),
        Some(inst_path(ACC2, "EURUSD").as_str()),
        "Group C created while pending must rebind to ACC2 EURUSD (not lost, not old account)"
    );
    assert_eq!(
        st.workspace.instrument_of(&c1),
        Some(inst_path(ACC2, "EURUSD").as_str())
    );
    assert_eq!(
        st.workspace.instrument_of(&c2),
        Some(inst_path(ACC2, "GBPUSD").as_str())
    );
    assert_eq!(
        st.workspace.instrument_of(&c3),
        Some(inst_path(ACC2, "XAUUSD").as_str()),
        "unlinked chart must rebind to ACC2 XAUUSD"
    );

    // Second switch back to SIM where GBPUSD and XAUUSD are absent, and create Group D from Chart 2
    // (which had ACC2 GBPUSD) while pending: Group D must survive and stay unbound, never bound to ACC2.
    harness
        .state_mut()
        .dispatch(Action::SelectAccount(SIM.to_owned()));
    harness.run();
    harness.state_mut().dispatch(Action::CreateLinkGroup {
        view_id: c2.clone(),
        color: Some("#8b5cf6".to_owned()),
    });
    harness.run();
    assert_eq!(
        harness.state().state().workspace.live.bindings.get("D"),
        None,
        "Group D created while pending must not take ACC2 GBPUSD"
    );

    let store_sim_partial =
        make_account_store(SIM, &[("EURUSD", "Euro vs US Dollar", 5, "0.00001")]);
    harness.state_mut().state_mut().live_data.account_view = Some(store_sim_partial.view());
    harness.run();

    let st = harness.state().state();
    assert_eq!(
        st.workspace.instrument_of(&c1),
        Some(inst_path(SIM, "EURUSD").as_str())
    );
    assert!(
        st.workspace.layout.link_groups.iter().any(|g| g.id == "D"),
        "Group D created while pending must not be lost"
    );
    assert_eq!(
        st.workspace.live.bindings.get("D"),
        None,
        "Group D must stay unbound when SIM lacks GBPUSD (never bound to ACC2)"
    );
    assert_eq!(
        st.workspace.live.bindings.get("B"),
        None,
        "Group B must unbind when SIM lacks GBPUSD"
    );
    assert_eq!(
        st.workspace.instrument_of(&c3),
        None,
        "unlinked chart must unbind when SIM lacks XAUUSD"
    );
}

#[test]
fn read_only_workspace_disables_controls_and_changes_nothing() {
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("readonly.json");

    let mut ws = Workspace::first("alice", "main");
    let chart_id = ws
        .layout
        .views
        .iter()
        .find(|v| v.kind == "chart")
        .unwrap()
        .id
        .clone();
    ws.apply(&[
        WorkspaceOp::SetLinkGroup {
            id: "B".to_owned(),
            color: Some("#ea580c".to_owned()),
        },
        WorkspaceOp::Bind {
            group: Some("A".to_owned()),
            view: None,
            instrument: Some(inst_path(SIM, "EURUSD")),
        },
        WorkspaceOp::Bind {
            group: Some("B".to_owned()),
            view: None,
            instrument: Some(inst_path(SIM, "GBPUSD")),
        },
        WorkspaceOp::AddView {
            view: tickbrew_client_core::View {
                id: "v-unlinked-chart".to_owned(),
                kind: "chart".to_owned(),
                link_group: None,
                settings: None,
                extra: BTreeMap::new(),
            },
            window: "w-main".to_owned(),
            path: vec![0, 0],
        },
    ])
    .unwrap();
    ws.schema = 99;
    let raw = serde_json::to_string_pretty(&ws).unwrap();
    std::fs::write(&ws_path, &raw).unwrap();

    let state = live_state_in_dir(ws_path.clone());
    assert!(state.is_read_only());
    let rev_before = state.workspace.revision;
    let groups_before = state.workspace.layout.link_groups.clone();
    let bindings_before = state.workspace.live.bindings.clone();

    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    // Top bar active link group selector still lets the user inspect another group locally,
    // without modifying the workspace.
    harness
        .query_by_label("Active link group: A")
        .expect("Active link group selector must exist")
        .click();
    harness.run();
    let group_b = harness
        .query_all_by_role(egui::Role::Button)
        .find(|n| {
            n.accesskit_node()
                .label()
                .is_some_and(|l| l.contains("Group B"))
        })
        .expect("Group B item must exist");
    group_b.click();
    harness.run();
    assert_eq!(
        harness.state().state().active_link_group.as_deref(),
        Some("B")
    );

    // Top bar symbol button is disabled in read-only mode.
    let sym_btn = harness
        .query_by_label("Active symbol: GBPUSD")
        .expect("Active symbol button must exist");
    assert!(
        sym_btn.accesskit_node().is_disabled(),
        "Active symbol button must be disabled in read-only workspace"
    );

    // Open Chart module menu: "New group, blue" and "Unlinked" must be disabled.
    harness.get_by_label("Module menu for Chart").click();
    harness.run();
    let swatch = harness
        .query_by_label("New group, blue")
        .expect("New group, blue swatch must exist");
    assert!(
        swatch.accesskit_node().is_disabled(),
        "New group swatch must be disabled in read-only workspace"
    );
    let unlinked = harness
        .query_by_label("Unlinked")
        .expect("Unlinked item must exist");
    assert!(
        unlinked.accesskit_node().is_disabled(),
        "Unlinked item must be disabled in read-only workspace"
    );
    harness.key_press(egui::Key::Escape);
    harness.run();

    // Activate the unlinked chart tab and verify its search button is disabled.
    let chart_tabs: Vec<_> = harness.query_all_by_label("Chart").collect();
    assert_eq!(chart_tabs.len(), 2);
    chart_tabs[1].click();
    harness.run();
    let choose = harness
        .query_by_label("Choose symbol for Chart")
        .expect("Choose symbol for Chart must exist on unlinked chart");
    assert!(
        choose.accesskit_node().is_disabled(),
        "Choose symbol for Chart must be disabled in read-only workspace"
    );

    // Direct action dispatches also mutate nothing, and failed actions do not clear symbol_search.
    harness
        .state_mut()
        .dispatch(Action::OpenSymbolSearch(SymbolSearchTarget::BindView {
            view_id: "v-unlinked-chart".to_owned(),
        }));
    harness.run();
    assert_eq!(
        harness.state().state().symbol_search_target_warning(),
        Some("Workspace is read-only")
    );
    harness.state_mut().dispatch(Action::CreateLinkGroup {
        view_id: "v-unlinked-chart".to_owned(),
        color: Some("#16a34a".to_owned()),
    });
    harness.state_mut().dispatch(Action::SetModuleLinkGroup {
        view_id: "v-unlinked-chart".to_owned(),
        link_group: Some("A".to_owned()),
    });
    harness.state_mut().dispatch(Action::CloseModule {
        view_id: "v-unlinked-chart".to_owned(),
    });
    harness.run();
    assert!(
        harness.state().state().symbol_search.is_some(),
        "failed read-only actions must not clear symbol_search"
    );
    harness.state_mut().dispatch(Action::CloseSymbolSearch);

    harness.state_mut().dispatch(Action::CreateLinkGroup {
        view_id: chart_id.clone(),
        color: Some("#16a34a".to_owned()),
    });
    harness.state_mut().dispatch(Action::SetModuleLinkGroup {
        view_id: chart_id,
        link_group: None,
    });
    harness.state_mut().dispatch(Action::BindView {
        view_id: "v-unlinked-chart".to_owned(),
        instrument: Some(inst_path(SIM, "EURUSD")),
    });
    harness.run();

    let st = harness.state().state();
    assert_eq!(st.workspace.revision, rev_before);
    assert_eq!(st.workspace.layout.link_groups, groups_before);
    assert_eq!(st.workspace.live.bindings, bindings_before);
    assert_eq!(std::fs::read_to_string(&ws_path).unwrap(), raw);
}

#[test]
fn next_free_group_id_and_closed_or_linked_view_with_search_open() {
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("ids.json");
    let mut state = live_state_in_dir(ws_path);

    // Pre-populate A..=Z so the next free group id must be A1, then B1.
    let mut ops = Vec::new();
    for c in b'B'..=b'Z' {
        ops.push(WorkspaceOp::SetLinkGroup {
            id: (c as char).to_string(),
            color: Some("#ea580c".to_owned()),
        });
    }
    state.workspace.apply(&ops).unwrap();

    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    // Create two new groups via Chart module menu -> must receive IDs "A1" and "B1".
    harness.get_by_label("Module menu for Chart").click();
    harness.run();
    harness
        .query_by_label("New group, green")
        .expect("New group, green must exist")
        .click();
    harness.run();
    assert_eq!(
        harness.state().state().active_link_group.as_deref(),
        Some("A1")
    );

    harness.get_by_label("Module menu for Chart").click();
    harness.run();
    harness
        .query_by_label("New group, purple")
        .expect("New group, purple must exist")
        .click();
    harness.run();
    assert_eq!(
        harness.state().state().active_link_group.as_deref(),
        Some("B1")
    );

    // Now test a view closed, linked, or put in a new group while its symbol search is open.
    let type_query_and_assert_eur_hit = |harness: &mut Harness<'_, TickBrewApp>| {
        harness
            .state_mut()
            .state_mut()
            .symbol_search
            .as_mut()
            .expect("symbol search must be open")
            .query = "EUR".to_owned();
        harness.run();
        assert!(
            harness.query_all_by_role(egui::Role::Button).any(|n| {
                n.accesskit_node()
                    .label()
                    .is_some_and(|l| l.contains("EURUSD (cfd)"))
            }),
            "query \"EUR\" must render a real EURUSD (cfd) hit"
        );
    };

    harness.state_mut().dispatch(Action::AddModule {
        kind: "chart".to_owned(),
    });
    harness.run();
    let chart_ids: Vec<String> = harness
        .state()
        .state()
        .workspace
        .layout
        .views
        .iter()
        .filter(|v| v.kind == "chart")
        .map(|v| v.id.clone())
        .collect();
    let chart2 = chart_ids[1].clone();

    harness.state_mut().dispatch(Action::SetModuleLinkGroup {
        view_id: chart2.clone(),
        link_group: None,
    });
    harness.run();

    // Case A: link the chart to Group A while search is open with a real hit -> search closes
    // and nothing is bound.
    harness
        .query_by_label("Choose symbol for Chart")
        .expect("Choose symbol for Chart must exist")
        .click();
    harness.run();
    type_query_and_assert_eur_hit(&mut harness);

    // Failed SetModuleLinkGroup (non-existent group) must NOT close the search.
    harness.state_mut().dispatch(Action::SetModuleLinkGroup {
        view_id: chart2.clone(),
        link_group: Some("NO-SUCH-GROUP".to_owned()),
    });
    harness.run();
    assert!(
        harness.state().state().symbol_search.is_some(),
        "failed SetModuleLinkGroup must leave symbol_search open"
    );

    harness.state_mut().dispatch(Action::SetModuleLinkGroup {
        view_id: chart2.clone(),
        link_group: Some("A".to_owned()),
    });
    harness.run();
    assert!(
        harness.state().state().symbol_search.is_none(),
        "linking a view to a group must close its BindView symbol search"
    );
    let rev_linked = harness.state().state().workspace.revision;
    harness.key_press(egui::Key::Enter);
    harness.run();
    assert_eq!(
        harness.state().state().workspace.revision,
        rev_linked,
        "pressing Enter after search closed on link must not mutate workspace"
    );
    assert!(
        !harness
            .state()
            .state()
            .workspace
            .live
            .views
            .contains_key(&chart2)
    );
    assert_eq!(
        harness.state().state().workspace.live.bindings.get("A"),
        None,
        "Group A must not be bound"
    );

    // Case B: put the unlinked chart in a new group while search is open with a real hit ->
    // search closes and nothing is bound.
    harness.state_mut().dispatch(Action::SetModuleLinkGroup {
        view_id: chart2.clone(),
        link_group: None,
    });
    harness.run();
    harness.get_by_label("Choose symbol for Chart").click();
    harness.run();
    type_query_and_assert_eur_hit(&mut harness);

    harness.state_mut().dispatch(Action::CreateLinkGroup {
        view_id: chart2.clone(),
        color: None,
    });
    harness.run();
    assert!(
        harness.state().state().symbol_search.is_none(),
        "creating a link group for a view must close its BindView symbol search"
    );
    let created_group = harness
        .state()
        .state()
        .active_link_group
        .clone()
        .expect("new group must become active");
    let rev_created = harness.state().state().workspace.revision;
    harness.key_press(egui::Key::Enter);
    harness.run();
    assert_eq!(harness.state().state().workspace.revision, rev_created);
    assert!(
        !harness
            .state()
            .state()
            .workspace
            .live
            .views
            .contains_key(&chart2)
    );
    assert_eq!(
        harness
            .state()
            .state()
            .workspace
            .live
            .bindings
            .get(&created_group),
        None,
        "new group must not be bound"
    );

    // Case C: unlink again, open search with a real hit, then close the chart -> search closes
    // and nothing is bound.
    harness.state_mut().dispatch(Action::SetModuleLinkGroup {
        view_id: chart2.clone(),
        link_group: None,
    });
    harness.run();
    harness.get_by_label("Choose symbol for Chart").click();
    harness.run();
    type_query_and_assert_eur_hit(&mut harness);

    // Failed CloseModule (missing view) and CloseModule on an unrelated view must NOT close search.
    let account_view_id = harness
        .state()
        .state()
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "account")
        .unwrap()
        .id
        .clone();
    harness.state_mut().dispatch(Action::CloseModule {
        view_id: "v-does-not-exist".to_owned(),
    });
    harness.state_mut().dispatch(Action::CloseModule {
        view_id: account_view_id,
    });
    harness.run();
    assert!(
        harness.state().state().symbol_search.is_some(),
        "failed or unrelated CloseModule must leave symbol_search open"
    );

    harness.state_mut().dispatch(Action::CloseModule {
        view_id: chart2.clone(),
    });
    harness.run();
    assert!(
        harness.state().state().symbol_search.is_none(),
        "closing a view must close its BindView symbol search"
    );
    let rev_closed = harness.state().state().workspace.revision;
    harness.key_press(egui::Key::Enter);
    harness.run();
    assert_eq!(
        harness.state().state().workspace.revision,
        rev_closed,
        "pressing Enter after search closed on module close must do nothing"
    );
    assert!(
        !harness
            .state()
            .state()
            .workspace
            .live
            .views
            .contains_key(&chart2)
    );

    // Case D: closing a watchlist closes its AddToWatchlist symbol search, while linking it does not.
    let wl_id = harness
        .state()
        .state()
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "watchlist")
        .unwrap()
        .id
        .clone();
    harness.state_mut().dispatch(Action::OpenSymbolSearch(
        SymbolSearchTarget::AddToWatchlist {
            view_id: wl_id.clone(),
        },
    ));
    harness.run();
    type_query_and_assert_eur_hit(&mut harness);

    harness.state_mut().dispatch(Action::SetModuleLinkGroup {
        view_id: wl_id.clone(),
        link_group: Some("A".to_owned()),
    });
    harness.run();
    assert!(
        harness.state().state().symbol_search.is_some(),
        "linking a watchlist must keep AddToWatchlist search open"
    );

    harness.state_mut().dispatch(Action::CloseModule {
        view_id: wl_id.clone(),
    });
    harness.run();
    assert!(
        harness.state().state().symbol_search.is_none(),
        "closing a watchlist must close its AddToWatchlist symbol search"
    );

    // Case E: safety net in ui/search.rs when a search is open on an already-closed view:
    // typing a query shows a real EURUSD (cfd) hit and warning, and clicking it + Enter binds nothing.
    harness
        .state_mut()
        .dispatch(Action::OpenSymbolSearch(SymbolSearchTarget::BindView {
            view_id: chart2.clone(),
        }));
    harness.run();
    type_query_and_assert_eur_hit(&mut harness);
    assert_eq!(
        harness.state().state().symbol_search_target_warning(),
        Some("Module is no longer open")
    );
    let rev_safety = harness.state().state().workspace.revision;
    let acc = collect_accessible_strings(&harness);
    assert!(
        acc.iter().any(|s| s.contains("Module is no longer open")),
        "search safety net must display warning for closed view; got {acc:?}"
    );
    let eur_hit = harness
        .query_all_by_role(egui::Role::Button)
        .find(|n| {
            n.accesskit_node()
                .label()
                .is_some_and(|l| l.contains("EURUSD (cfd)"))
        })
        .expect("EURUSD (cfd) hit must exist in search safety net test");
    eur_hit.click();
    harness.run();
    harness.key_press(egui::Key::Enter);
    harness.run();
    assert_eq!(
        harness.state().state().workspace.revision,
        rev_safety,
        "clicking hit or pressing Enter on invalid search target must not mutate workspace"
    );
    assert!(
        !harness
            .state()
            .state()
            .workspace
            .live
            .views
            .contains_key(&chart2)
    );
    harness.key_press(egui::Key::Escape);
    harness.run();

    // AppState::symbol_search_target_warning covers remaining target cases too.
    assert_eq!(harness.state().state().symbol_search_target_warning(), None);
    harness.state_mut().dispatch(Action::OpenSymbolSearch(
        SymbolSearchTarget::BindLinkGroup {
            group_id: "NO-SUCH-GROUP".to_owned(),
        },
    ));
    assert_eq!(
        harness.state().state().symbol_search_target_warning(),
        Some("No link group in workspace")
    );
    let linked_chart = harness
        .state()
        .state()
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "chart" && v.link_group.is_some())
        .unwrap()
        .id
        .clone();
    harness
        .state_mut()
        .dispatch(Action::OpenSymbolSearch(SymbolSearchTarget::BindView {
            view_id: linked_chart,
        }));
    assert_eq!(
        harness.state().state().symbol_search_target_warning(),
        Some("Module is linked to a group")
    );
    harness.state_mut().dispatch(Action::OpenSymbolSearch(
        SymbolSearchTarget::AddToWatchlist { view_id: wl_id },
    ));
    assert_eq!(
        harness.state().state().symbol_search_target_warning(),
        Some("Module is no longer open")
    );
    harness.state_mut().dispatch(Action::CloseSymbolSearch);
    harness.run();

    // Pure id & color rules: gap filling, A..Z -> A1..Z1 -> A2, theme palette >= 6 colors, first keeps #3b82f6.
    assert!(LINK_GROUP_COLORS.len() >= 6);
    assert_eq!(LINK_GROUP_COLORS[0].hex, "#3b82f6");
    assert_eq!(Theme::dark().colors.link_group_palette, LINK_GROUP_COLORS);
    assert_eq!(Theme::light().colors.link_group_palette, LINK_GROUP_COLORS);

    let mk = |id: &str, color: &str| LinkGroup {
        id: id.to_owned(),
        color: color.to_owned(),
        extra: BTreeMap::new(),
    };
    assert_eq!(next_link_group_id(&[]), "A");
    assert_eq!(
        next_link_group_id(&[mk("A", "#3b82f6"), mk("C", "#ea580c")]),
        "B"
    );
    let a_to_z: Vec<LinkGroup> = (b'A'..=b'Z')
        .map(|c| mk(&(c as char).to_string(), "#3b82f6"))
        .collect();
    assert_eq!(next_link_group_id(&a_to_z), "A1");
    let mut a_to_z1 = a_to_z;
    for c in b'A'..=b'Z' {
        a_to_z1.push(mk(&format!("{}1", c as char), "#3b82f6"));
    }
    assert_eq!(next_link_group_id(&a_to_z1), "A2");

    assert_eq!(next_link_group_color(&[], LINK_GROUP_COLORS).hex, "#3b82f6");
    assert_eq!(
        next_link_group_color(&[mk("A", "#3B82F6")], LINK_GROUP_COLORS).hex,
        LINK_GROUP_COLORS[1].hex
    );
    let all_used: Vec<LinkGroup> = LINK_GROUP_COLORS
        .iter()
        .enumerate()
        .map(|(i, c)| mk(&format!("G{i}"), c.hex))
        .collect();
    assert_eq!(
        next_link_group_color(&all_used, LINK_GROUP_COLORS).hex,
        LINK_GROUP_COLORS[0].hex
    );

    // Atomic rollback: CreateLinkGroup for a non-existent view creates no orphan group.
    let groups_before = harness.state().state().workspace.layout.link_groups.len();
    let rev_before_bad = harness.state().state().workspace.revision;
    harness.state_mut().dispatch(Action::CreateLinkGroup {
        view_id: "v-does-not-exist".to_owned(),
        color: None,
    });
    assert_eq!(
        harness.state().state().workspace.layout.link_groups.len(),
        groups_before,
        "CreateLinkGroup with missing view must roll back atomically"
    );
    assert_eq!(harness.state().state().workspace.revision, rev_before_bad);
}

#[test]
fn create_link_group_refuses_non_instrument_views() {
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("refuse.json");
    let mut state = live_state_in_dir(ws_path);
    state
        .workspace
        .apply(&[WorkspaceOp::AddView {
            view: tickbrew_client_core::View {
                id: "v-unknown".to_owned(),
                kind: "dom".to_owned(),
                link_group: None,
                settings: None,
                extra: BTreeMap::new(),
            },
            window: "w-main".to_owned(),
            path: vec![0, 0],
        }])
        .unwrap();

    assert!(can_follow_link_group("chart"));
    assert!(can_follow_link_group("watchlist"));
    assert!(!can_follow_link_group("positions"));
    assert!(!can_follow_link_group("orders"));
    assert!(!can_follow_link_group("account"));
    assert!(!can_follow_link_group("dom"));

    let non_instrument_views: Vec<(String, String)> = state
        .workspace
        .layout
        .views
        .iter()
        .filter(|v| !can_follow_link_group(&v.kind))
        .map(|v| (v.id.clone(), v.kind.clone()))
        .collect();
    assert!(
        non_instrument_views.iter().any(|(_, k)| k == "positions")
            && non_instrument_views.iter().any(|(_, k)| k == "orders")
            && non_instrument_views.iter().any(|(_, k)| k == "account")
            && non_instrument_views.iter().any(|(_, k)| k == "dom"),
        "expected positions, orders, account, and unknown views; got {non_instrument_views:?}"
    );

    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    let groups_before = harness.state().state().workspace.layout.link_groups.clone();
    let rev_before = harness.state().state().workspace.revision;
    let active_before = harness.state().state().active_link_group.clone();

    for (view_id, kind) in non_instrument_views {
        harness.state_mut().dispatch(Action::CreateLinkGroup {
            view_id: view_id.clone(),
            color: Some("#ea580c".to_owned()),
        });
        harness.run();
        let st = harness.state().state();
        assert_eq!(
            st.workspace.layout.link_groups, groups_before,
            "CreateLinkGroup must refuse {kind} view without creating a group"
        );
        assert_eq!(
            st.workspace.revision, rev_before,
            "CreateLinkGroup must refuse {kind} view without bumping revision"
        );
        assert_eq!(st.active_link_group, active_before);
        let view = st
            .workspace
            .layout
            .views
            .iter()
            .find(|v| v.id == view_id)
            .unwrap();
        assert_eq!(
            view.link_group, None,
            "CreateLinkGroup must not link {kind} view"
        );
    }
}
