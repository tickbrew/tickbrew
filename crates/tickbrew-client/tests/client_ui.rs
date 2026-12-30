use std::{
    collections::BTreeMap,
    env::VarError,
    ffi::OsString,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use egui::{Color32, Pos2, Vec2, vec2};
use egui_kittest::{
    Harness,
    kittest::{NodeT, Queryable},
};
use serde_json::json;
use tempfile::TempDir;
use tickbrew_client::{
    app::TickBrewApp,
    branding::load_symbol,
    config::{CliConfig, DEFAULT_SERVER, config_base_dir, parse_args},
    gateway::connect_and_discover,
    layout::{arrangement_to_tree, format_weight, stabilize_weights, tree_to_arrangement},
    rules::interval_ns,
    state::{Action, AppState, WorkspaceStatus},
    theme::{Theme, ThemeMode},
};
use tickbrew_client_core::{
    AccountStore, AccountStream, ArrangementNode, Client, ClientError, HttpReply, MessageStream,
    QuoteStore, SplitAxis, Target, Transport, View, WatchEvent, Workspace, WorkspaceFile,
    WorkspaceOp, types::Instruments,
};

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

fn find_pane_rect(app: &TickBrewApp, view_id: &str) -> egui::Rect {
    let tree = app.tree();
    let tile_id = tree
        .tiles
        .find_pane(&view_id.to_owned())
        .expect("pane should exist in tree");
    tree.tiles.rect(tile_id).expect("pane should have a rect")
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
        if let Some(placeholder) = ak.placeholder() {
            out.push(placeholder.to_owned());
        }
        for child in node.children() {
            visit(child, out);
        }
    }
    visit(root, &mut out);
    out
}

#[test]
fn arrangement_and_tree_round_trip_without_weight_drift() {
    let ws = Workspace::first("alice", "main");
    let original = &ws.layout.windows[0].arrangement;

    let tree = arrangement_to_tree(original);
    let mut back = tree_to_arrangement(&tree);

    assert_eq!(
        &back, original,
        "round-trip arrangement -> tree -> arrangement must preserve structure and decimal weights"
    );
    assert!(
        !stabilize_weights(original, &mut back),
        "identical arrangement must not be flagged as changed"
    );

    // Non-normalized positive decimal weights must not drift when nothing was dragged.
    let custom = ArrangementNode::Split {
        split: SplitAxis::Horizontal,
        weight: None,
        children: vec![
            ArrangementNode::Tabs {
                weight: Some("2".to_owned()),
                tabs: vec!["v-1".to_owned()],
                extra: BTreeMap::new(),
            },
            ArrangementNode::Tabs {
                weight: Some("3".to_owned()),
                tabs: vec!["v-2".to_owned()],
                extra: BTreeMap::new(),
            },
        ],
        extra: BTreeMap::new(),
    };
    let custom_tree = arrangement_to_tree(&custom);
    let mut custom_back = tree_to_arrangement(&custom_tree);
    assert!(
        !stabilize_weights(&custom, &mut custom_back),
        "proportional weights must not drift when nothing changed"
    );
    assert_eq!(custom_back, custom);

    // Weight formatting must always produce valid positive decimal strings without scientific notation.
    assert_eq!(format_weight(0.7), "0.7");
    assert_eq!(format_weight(0.25), "0.25");
    assert_eq!(format_weight(0.000001), "0.0001");
}

#[test]
fn first_arrangement_shows_all_five_modules() {
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");
    let state = AppState::from_workspace_file(ws_path, connected_config(None));
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    // All five module tabs are present and accessible by name.
    for title in ["Chart", "Watchlist", "Positions", "Orders", "Account"] {
        assert!(
            harness.query_by_label(title).is_some(),
            "expected module tab {title:?} to be present in accessible tree"
        );
    }

    let kinds: Vec<&str> = harness
        .state()
        .state()
        .workspace
        .layout
        .views
        .iter()
        .map(|v| v.kind.as_str())
        .collect();
    assert_eq!(
        kinds,
        vec!["chart", "watchlist", "positions", "orders", "account"]
    );
}

#[test]
fn add_close_and_readd_module_updates_workspace_document() {
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");
    let state = AppState::from_workspace_file(ws_path.clone(), connected_config(None));
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    let initial_rev = harness.state().state().workspace.revision;
    let initial_watchlist_id = harness
        .state()
        .state()
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "watchlist")
        .expect("watchlist exists")
        .id
        .clone();

    // Close Watchlist via its accessible close button.
    harness.get_by_label("Close Watchlist").click();
    harness.run();

    assert!(
        !harness
            .state()
            .state()
            .workspace
            .layout
            .views
            .iter()
            .any(|v| v.id == initial_watchlist_id),
        "closed view must be removed from workspace document"
    );
    let rev_after_close = harness.state().state().workspace.revision;
    assert!(rev_after_close > initial_rev);

    // Re-add Watchlist via the Add module menu (undo-free: brand-new view ID).
    harness.get_by_label("Add module").click();
    harness.run();
    harness.get_by_label("Add Watchlist").click();
    harness.run();

    let new_watchlist = harness
        .state()
        .state()
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "watchlist")
        .expect("re-added watchlist must exist in document");
    assert_ne!(
        new_watchlist.id, initial_watchlist_id,
        "re-adding a module must generate a fresh view id, never reusing the closed id"
    );
    assert!(harness.state().state().workspace.revision > rev_after_close);

    // Adding a second Chart appends another view to the document.
    let count_before = harness.state().state().workspace.layout.views.len();
    harness.get_by_label("Add module").click();
    harness.run();
    harness.get_by_label("Add Chart").click();
    harness.run();
    assert_eq!(
        harness.state().state().workspace.layout.views.len(),
        count_before + 1
    );
}

#[test]
fn dragging_header_changes_arrangement_and_reopening_restores_it() {
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");
    let state = AppState::from_workspace_file(ws_path.clone(), connected_config(None));
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    let before_arrangement = harness.state().state().workspace.layout.windows[0]
        .arrangement
        .clone();
    let chart_id = harness
        .state()
        .state()
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "chart")
        .unwrap()
        .id
        .clone();

    let watchlist_tab_center = harness.get_by_label("Watchlist").rect().center();
    let chart_body_center = find_pane_rect(harness.state(), &chart_id).center();

    // Drag Watchlist tab header onto the center of the Chart pane to stack them as tabs.
    harness.hover_at(watchlist_tab_center);
    harness.step();
    harness.drag_at(watchlist_tab_center);
    harness.step();
    harness.hover_at(Pos2::new(
        (watchlist_tab_center.x + chart_body_center.x) * 0.5,
        (watchlist_tab_center.y + chart_body_center.y) * 0.5,
    ));
    harness.step();
    harness.hover_at(chart_body_center);
    harness.step();
    harness.drop_at(chart_body_center);
    harness.run();

    let after_arrangement = harness.state().state().workspace.layout.windows[0]
        .arrangement
        .clone();
    assert_ne!(
        after_arrangement, before_arrangement,
        "dragging Watchlist header onto Chart must update the workspace document arrangement"
    );

    // Flush save (simulating exit) and reopen a brand-new app from the saved file.
    harness.state_mut().state_mut().save_on_exit();
    let reopened = AppState::from_workspace_file(ws_path, connected_config(None));
    assert_eq!(
        reopened.workspace.layout.windows[0].arrangement, after_arrangement,
        "reopening from the saved file must restore the exact dragged arrangement"
    );
}

#[test]
fn border_drag_changes_weights_and_idle_frames_do_not_drift() {
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");
    let state = AppState::from_workspace_file(ws_path, connected_config(None));
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    let initial_arrangement = harness.state().state().workspace.layout.windows[0]
        .arrangement
        .clone();
    let initial_rev = harness.state().state().workspace.revision;

    // Several idle frames must not drift weights or bump revision.
    harness.run_steps(5);
    assert_eq!(
        harness.state().state().workspace.layout.windows[0].arrangement,
        initial_arrangement
    );
    assert_eq!(harness.state().state().workspace.revision, initial_rev);

    // Locate the vertical border between Chart (left) and Watchlist (right).
    let chart_id = harness
        .state()
        .state()
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "chart")
        .unwrap()
        .id
        .clone();
    let watchlist_id = harness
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

    let chart_rect = find_pane_rect(harness.state(), &chart_id);
    let watchlist_rect = find_pane_rect(harness.state(), &watchlist_id);
    let border_pos = Pos2::new(
        (chart_rect.right() + watchlist_rect.left()) * 0.5,
        chart_rect.center().y,
    );
    let drag_target = Pos2::new(border_pos.x - 160.0, border_pos.y);

    harness.hover_at(border_pos);
    harness.step();
    harness.drag_at(border_pos);
    harness.step();
    harness.hover_at(Pos2::new(border_pos.x - 80.0, border_pos.y));
    harness.step();
    harness.hover_at(drag_target);
    harness.step();
    harness.drop_at(drag_target);
    harness.run();

    let resized_arrangement = harness.state().state().workspace.layout.windows[0]
        .arrangement
        .clone();
    assert_ne!(
        resized_arrangement, initial_arrangement,
        "dragging the split border must change the weights in the workspace document"
    );
    assert!(
        harness.state().state().workspace.revision > initial_rev,
        "border drag must apply a workspace revision"
    );

    // Extract the chart weight and verify it shrank from 0.75.
    let ArrangementNode::Split { children: top, .. } = &resized_arrangement else {
        panic!("root should remain a vertical split");
    };
    let ArrangementNode::Split { children: row, .. } = &top[0] else {
        panic!("top child should remain a horizontal split");
    };
    let ArrangementNode::Tabs {
        weight: Some(chart_w),
        ..
    } = &row[0]
    else {
        panic!("chart tab stack must have a decimal string weight");
    };
    let parsed: f32 = chart_w.parse().expect("weight must parse as decimal");
    assert!(
        parsed < 0.72,
        "chart weight should shrink after dragging border left, got {chart_w}"
    );
}

#[test]
fn theme_switch_changes_active_tokens_and_egui_visuals() {
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");
    let state = AppState::from_workspace_file(ws_path, connected_config(None));
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    assert_eq!(harness.state().theme().mode, ThemeMode::Dark);
    assert_eq!(
        harness.state().theme().colors.background,
        Color32::from_rgb(0x13, 0x17, 0x22)
    );
    assert_eq!(harness.state().theme().sizes.top_bar_height, 38.0);
    assert_eq!(harness.state().theme().sizes.module_header_height, 32.0);
    assert_eq!(harness.state().theme().sizes.table_row_height, 26.0);
    assert_eq!(harness.state().theme().fonts.text_size, 13.0);
    assert_eq!(harness.state().theme().fonts.small_size, 11.0);
    assert_eq!(harness.state().theme().radius.md, 4.0);
    assert_eq!(harness.state().theme().spacing.module_gap, 4.0);
    assert!(harness.ctx.global_style().visuals.dark_mode);
    assert_eq!(
        harness.ctx.global_style().visuals.panel_fill,
        Color32::from_rgb(0x13, 0x17, 0x22)
    );

    harness.get_by_label("Switch theme").click();
    harness.run();

    assert_eq!(harness.state().theme().mode, ThemeMode::Light);
    assert_eq!(
        harness.state().theme().colors.background,
        Color32::from_rgb(0xFF, 0xFF, 0xFF)
    );
    assert!(!harness.ctx.global_style().visuals.dark_mode);
    assert_eq!(
        harness.ctx.global_style().visuals.panel_fill,
        Color32::from_rgb(0xFF, 0xFF, 0xFF)
    );

    // Toggling back returns to Dark.
    harness.get_by_label("Switch theme").click();
    harness.run();
    assert_eq!(harness.state().theme().mode, ThemeMode::Dark);
    assert_eq!(Theme::dark().colors.accent, Theme::light().colors.accent);
}

#[test]
fn unknown_module_kind_keeps_its_place_and_data() {
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");

    let mut ws = Workspace::first("alice", "main");
    let mut extra = BTreeMap::new();
    extra.insert("custom_flag".to_owned(), json!("preserve-me"));
    let unknown_view = View {
        id: "v-unknown-heatmap".to_owned(),
        kind: "dom_heatmap".to_owned(),
        link_group: Some("A".to_owned()),
        settings: Some(json!({ "depth": 20, "mode": "cumulative" })),
        extra: extra.clone(),
    };
    ws.apply(&[WorkspaceOp::AddView {
        view: unknown_view.clone(),
        window: "w-main".to_owned(),
        path: vec![0, 1],
    }])
    .unwrap();
    let mut wf = WorkspaceFile::load(&ws_path).unwrap().0;
    wf.save(&ws).unwrap();

    let state = AppState::from_workspace_file(ws_path.clone(), connected_config(None));
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    // Activate the unknown module tab and verify placeholder shows its kind name.
    harness.get_by_label("dom_heatmap").click();
    harness.run();

    let accessible = collect_accessible_strings(&harness);
    assert!(
        accessible.iter().any(|s| s.contains("dom_heatmap")),
        "unknown kind placeholder must display its kind name; got {accessible:?}"
    );

    // Make an unrelated edit, save, and verify the unknown view kept its place, settings and extra fields.
    harness.state_mut().dispatch(Action::AddModule {
        kind: "orders".to_owned(),
    });
    harness.state_mut().state_mut().save_workspace_now();

    let (_, reloaded) = WorkspaceFile::load(&ws_path).unwrap();
    let tickbrew_client_core::WorkspaceLoad::Loaded(reloaded_ws) = reloaded else {
        panic!("expected Loaded workspace");
    };
    let preserved = reloaded_ws
        .layout
        .views
        .iter()
        .find(|v| v.id == "v-unknown-heatmap")
        .expect("unknown view must be preserved");
    assert_eq!(preserved.kind, "dom_heatmap");
    assert_eq!(preserved.settings, unknown_view.settings);
    assert_eq!(preserved.extra, extra);
}

#[test]
fn connect_form_never_exposes_token_in_accessible_tree() {
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");
    let config = CliConfig {
        server: DEFAULT_SERVER.to_owned(),
        token: None,
        workspace_path: Some(ws_path.clone()),
        help: false,
    };
    let state = AppState::from_workspace_file(ws_path, config);
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    assert!(
        harness.state().state().show_connect_form,
        "connect form must open when TICKBREW_TOKEN is missing"
    );

    let secret = "tb_super_secret_token_999";
    let token_input = harness.get_by_label("Token");
    token_input.click();
    harness.run();
    harness.state_mut().state_mut().connect_token_input = secret.to_owned();
    harness.run();

    let accessible = collect_accessible_strings(&harness);
    assert!(
        !accessible.iter().any(|s| s.contains(secret)),
        "secret token must NEVER appear in the accessible tree"
    );
}

#[test]
fn conflict_shows_message_and_never_overwrites_file() {
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");

    let initial_ws = Workspace::first("alice", "main");
    let mut wf = WorkspaceFile::load(&ws_path).unwrap().0;
    wf.save(&initial_ws).unwrap();

    let state = AppState::from_workspace_file(ws_path.clone(), connected_config(None));
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    // Another process updates the file on disk to a newer revision.
    let mut external_ws = initial_ws.clone();
    external_ws
        .apply(&[WorkspaceOp::AddView {
            view: View {
                id: "v-external".to_owned(),
                kind: "chart".to_owned(),
                link_group: None,
                settings: None,
                extra: BTreeMap::new(),
            },
            window: "w-main".to_owned(),
            path: vec![0, 0],
        }])
        .unwrap();
    let mut external_wf = WorkspaceFile::load(&ws_path).unwrap().0;
    external_wf.save(&external_ws).unwrap();
    let on_disk_before = std::fs::read(&ws_path).unwrap();

    // Make a local change and trigger save.
    harness.state_mut().dispatch(Action::AddModule {
        kind: "orders".to_owned(),
    });
    harness.state_mut().state_mut().save_workspace_now();
    harness.run();

    assert!(
        matches!(
            harness.state().state().workspace_status,
            WorkspaceStatus::Conflict(_)
        ),
        "expected Conflict status, got {:?}",
        harness.state().state().workspace_status
    );
    assert!(harness.state().state().save_blocked);

    // Status bar shows the conflict message.
    let accessible = collect_accessible_strings(&harness);
    assert!(
        accessible
            .iter()
            .any(|s| s.to_ascii_lowercase().contains("conflict")),
        "status bar must display conflict warning; got {accessible:?}"
    );

    // Exit save must STILL never overwrite the conflicting file.
    harness.state_mut().state_mut().save_on_exit();
    let on_disk_after = std::fs::read(&ws_path).unwrap();
    assert_eq!(
        on_disk_after, on_disk_before,
        "conflicting workspace file on disk must never be overwritten"
    );
}

#[test]
fn newer_schema_and_moved_aside_show_status_and_never_overwrite() {
    let dir = TempDir::new().unwrap();

    // Case 1: newer schema -> read-only, never overwrite.
    let newer_path = dir.path().join("newer.json");
    let mut newer_ws = Workspace::first("alice", "main");
    newer_ws.schema = 99;
    let raw_newer = serde_json::to_string_pretty(&newer_ws).unwrap();
    std::fs::write(&newer_path, &raw_newer).unwrap();

    let state = AppState::from_workspace_file(newer_path.clone(), connected_config(None));
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    assert!(matches!(
        harness.state().state().workspace_status,
        WorkspaceStatus::ReadOnlyNewerSchema { schema: 99, .. }
    ));
    harness.state_mut().state_mut().save_workspace_now();
    assert_eq!(std::fs::read_to_string(&newer_path).unwrap(), raw_newer);

    // Case 2: corrupt file moved aside -> saving works as with a missing file, while the status bar
    // keeps showing where the old file went (without "not overwriting"), also after the first save.
    let corrupt_path = dir.path().join("corrupt.json");
    std::fs::write(&corrupt_path, "{ not valid json").unwrap();

    let state2 = AppState::from_workspace_file(corrupt_path.clone(), connected_config(None));
    let mut harness2 = build_harness(TickBrewApp::with_state(state2));
    harness2.run();

    let moved_to = match &harness2.state().state().workspace_status {
        WorkspaceStatus::MovedAside { moved_to, .. } => moved_to.clone(),
        other => panic!("expected MovedAside status, got {other:?}"),
    };
    assert!(!harness2.state().state().save_blocked);
    assert!(!corrupt_path.exists());
    assert_eq!(
        std::fs::read_to_string(&moved_to).unwrap(),
        "{ not valid json"
    );

    let before_save = collect_accessible_strings(&harness2);
    let moved_str = moved_to.display().to_string();
    assert!(
        before_save.iter().any(|s| s.contains(&moved_str)),
        "status bar must show where the corrupt file went; got {before_save:?}"
    );
    assert!(
        !before_save
            .iter()
            .any(|s| s.to_ascii_lowercase().contains("not overwriting")),
        "moved-aside status must not say \"not overwriting\"; got {before_save:?}"
    );

    // Edit and save: the new arrangement writes to the freed path and the moved-aside file stays intact.
    harness2.state_mut().dispatch(Action::AddModule {
        kind: "orders".to_owned(),
    });
    let expected_views = harness2.state().state().workspace.layout.views.len();
    harness2.state_mut().state_mut().save_on_exit();
    harness2.run();

    assert!(
        corrupt_path.exists(),
        "saving after MovedAside must write the new workspace to the freed path"
    );
    assert_eq!(
        std::fs::read_to_string(&moved_to).unwrap(),
        "{ not valid json"
    );
    let (_, reloaded) = WorkspaceFile::load(&corrupt_path).unwrap();
    let tickbrew_client_core::WorkspaceLoad::Loaded(reloaded_ws) = reloaded else {
        panic!("expected saved workspace to reload cleanly");
    };
    assert_eq!(reloaded_ws.layout.views.len(), expected_views);

    let after_save = collect_accessible_strings(&harness2);
    assert!(
        after_save.iter().any(|s| s.contains(&moved_str)),
        "status bar must still show where the old file went after the first save; got {after_save:?}"
    );
    assert!(
        !after_save
            .iter()
            .any(|s| s.to_ascii_lowercase().contains("not overwriting")),
        "status bar must not say \"not overwriting\" after save; got {after_save:?}"
    );
}

#[test]
fn cli_args_env_and_platform_workspace_paths() {
    let env_map = |pairs: &[(&str, &str)]| {
        let pairs: Vec<(String, String)> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        move |key: &str| {
            pairs
                .iter()
                .find(|(k, _)| k == key)
                .map(|(_, v)| v.clone())
                .ok_or(VarError::NotPresent)
        }
    };

    // Env defaults
    let cfg = parse_args(
        Vec::<OsString>::new(),
        env_map(&[
            ("TICKBREW_SERVER", "http://10.0.0.5:7600"),
            ("TICKBREW_TOKEN", "secret-1"),
        ]),
    )
    .unwrap();
    assert_eq!(cfg.server, "http://10.0.0.5:7600");
    assert_eq!(cfg.token.as_deref(), Some("secret-1"));
    assert!(
        !format!("{cfg:?}").contains("secret-1"),
        "Debug formatting must redact the token"
    );

    // --server overrides TICKBREW_SERVER, --workspace sets path
    let cfg = parse_args(
        [
            OsString::from("--server"),
            OsString::from("http://127.0.0.1:9000"),
            OsString::from("--workspace"),
            OsString::from("/tmp/custom.json"),
        ],
        env_map(&[("TICKBREW_SERVER", "http://ignored:7600")]),
    )
    .unwrap();
    assert_eq!(cfg.server, "http://127.0.0.1:9000");
    assert_eq!(cfg.workspace_path, Some(PathBuf::from("/tmp/custom.json")));

    // --token is rejected
    assert!(
        parse_args(
            [OsString::from("--token"), OsString::from("bad")],
            env_map(&[]),
        )
        .is_err()
    );

    // Platform config base dir and the workspace path AppState actually uses.
    let base = config_base_dir(&env_map(&[("XDG_CONFIG_HOME", "/home/alice/.xdg-cfg")]))
        .expect("config base dir should resolve");
    assert_eq!(base, PathBuf::from("/home/alice/.xdg-cfg"));

    let dir = TempDir::new().unwrap();
    let mut state = AppState::new(CliConfig::default());
    state.workspace_base_dir = Some(dir.path().to_path_buf());
    state.apply_gateway_event(tickbrew_client::gateway::GatewayEvent::Connected {
        server: "http://127.0.0.1:7600/".to_owned(),
        user: "alice".to_owned(),
        accounts: Vec::new(),
    });
    let path = state.workspace_file.as_ref().unwrap().path();
    assert_eq!(
        path,
        dir.path()
            .join("tickbrew")
            .join("workspaces")
            .join("http%3A%2F%2F127.0.0.1%3A7600")
            .join("alice")
            .join("main.json")
    );
}

#[test]
fn branding_svgs_load_dark_and_light_geometries() {
    let dark = load_symbol(ThemeMode::Dark);
    let light = load_symbol(ThemeMode::Light);

    assert_eq!(dark.paths.len(), 2, "dark SVG must parse T and B paths");
    assert_eq!(light.paths.len(), 2, "light SVG must parse T and B paths");
    assert_eq!(dark.paths[0].fill, Color32::from_rgb(0x76, 0xA0, 0xEF));
    assert_eq!(light.paths[0].fill, Color32::from_rgb(0x0D, 0x2B, 0x70));
    assert!(!dark.paths[0].triangles.is_empty());
    assert!(!dark.paths[1].triangles.is_empty());
}

struct DummyStream;

impl MessageStream for DummyStream {
    async fn next_text(&mut self) -> Result<Option<String>, ClientError> {
        Ok(None)
    }
}

struct MockGatewayTransport {
    fail_first: bool,
    calls: Arc<AtomicUsize>,
}

impl Transport for MockGatewayTransport {
    type Stream = DummyStream;

    async fn get(&self, target: &Target<'_>) -> Result<HttpReply, ClientError> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        if self.fail_first && n == 0 {
            return Err(ClientError::Connect("connection refused".to_owned()));
        }
        if target.path.contains("/users/me") {
            return Ok(HttpReply {
                status: 200,
                body: br#"{"user":"alice"}"#.to_vec(),
            });
        }
        if target.path.contains("/search") {
            return Ok(HttpReply {
                status: 200,
                body: br#"{"results":[{"path":"adapter:/sim/TickBrew/sim/SIM-001","kind":"account","title":"SIM-001","adapter":"sim","broker":"TickBrew","environment":"sim"},{"path":"adapter:/sim/TickBrew/sim/SIM-002","kind":"account","title":"SIM-002","adapter":"sim","broker":"TickBrew","environment":"sim"}],"truncated":false}"#.to_vec(),
            });
        }
        Ok(HttpReply {
            status: 404,
            body: br#"{"error":{"code":"not_found","message":"not found"}}"#.to_vec(),
        })
    }

    async fn open(&self, _target: &Target<'_>) -> Result<Self::Stream, ClientError> {
        Ok(DummyStream)
    }
}

#[tokio::test]
async fn connect_discovers_whoami_and_accounts_and_retries_after_failure() {
    let calls = Arc::new(AtomicUsize::new(0));
    let transport = MockGatewayTransport {
        fail_first: true,
        calls: Arc::clone(&calls),
    };
    let client = Client::with_transport(DEFAULT_SERVER, "secret-token-xyz", transport).unwrap();

    // First attempt fails with cause and does not leak the token.
    let err = connect_and_discover(client).await.unwrap_err();
    assert!(
        err.contains("connection refused"),
        "expected failure cause, got {err}"
    );
    assert!(
        !err.contains("secret-token-xyz"),
        "error message must never contain the token"
    );

    // Retry succeeds: returns whoami and readable accounts.
    let retry_transport = MockGatewayTransport {
        fail_first: false,
        calls,
    };
    let retry_client =
        Client::with_transport(DEFAULT_SERVER, "secret-token-xyz", retry_transport).unwrap();
    let (whoami, accounts) = connect_and_discover(retry_client).await.unwrap();
    assert_eq!(whoami.user, "alice");
    assert_eq!(accounts.len(), 2);
    assert_eq!(accounts[0].title, "SIM-001");
    assert_eq!(accounts[0].path, "adapter:/sim/TickBrew/sim/SIM-001");
}

fn sample_live_state() -> AppState {
    use tickbrew_client::state::{AccountOption, ConnectionState, LiveData};
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");
    let mut state = AppState::from_workspace_file(ws_path, connected_config(None));
    state.show_connect_form = false;
    state.clock_override = Some((jiff::tz::TimeZone::UTC, jiff::civil::date(2025, 12, 24)));

    let acc1 = "adapter:/sim/TickBrew/sim/SIM-001";
    let acc2 = "adapter:/cTrader/Fusion%20Markets/demo/49906084";
    state.connection = ConnectionState::Connected {
        server: DEFAULT_SERVER.to_owned(),
        user: "alice".to_owned(),
    };
    state.accounts = vec![
        AccountOption {
            path: acc1.to_owned(),
            title: "SIM-001".to_owned(),
            broker: Some("TickBrew".to_owned()),
            environment: Some("sim".to_owned()),
            currency: Some("USD".to_owned()),
        },
        AccountOption {
            path: acc2.to_owned(),
            title: "49906084".to_owned(),
            broker: Some("Fusion Markets".to_owned()),
            environment: Some("demo".to_owned()),
            currency: Some("EUR".to_owned()),
        },
    ];
    state.selected_account = Some(acc1.to_owned());

    let mut store = AccountStore::new(acc1);
    let instruments: Instruments = serde_json::from_value(json!({
        "instruments": [
            {"path": format!("{acc1}/instruments/cfd/EURUSD"), "symbol": "EURUSD", "kind": "cfd", "description": "Euro vs US Dollar", "quote_currency": "USD", "price_precision": 5, "tick_size": "0.00001", "size_increment": "1"},
            {"path": format!("{acc1}/instruments/cfd/GBPUSD"), "symbol": "GBPUSD", "kind": "cfd", "description": "British Pound vs US Dollar", "quote_currency": "USD", "price_precision": 5, "tick_size": "0.00001", "size_increment": "1"},
            {"path": format!("{acc1}/instruments/cfd/XAUUSD"), "symbol": "XAUUSD", "kind": "cfd", "description": "Gold Spot", "quote_currency": "USD", "price_precision": 2, "tick_size": "0.01", "size_increment": "1"}
        ]
    }))
    .unwrap();
    store.apply_instruments(Ok(instruments));
    store.apply(
        AccountStream::Balance,
        WatchEvent::Message(json!({
            "type": "balance",
            "path": acc1,
            "currency": "USD",
            "balance": "100000.00",
            "ts_event": 1_766_599_200_000_000_000_u64
        })),
    );
    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "positions": [
                {
                    "position_id": "P-EUR-1",
                    "path": acc1,
                    "symbol": "EURUSD",
                    "state": "open",
                    "side": "long",
                    "quantity": "10000",
                    "avg_px_open": "1.08500",
                    "unrealized_pnl": "25.40",
                    "realized_pnl": "0.00",
                    "currency": "USD",
                    "owner": "external",
                    "ts_opened": 1_766_599_200_000_000_000_u64,
                    "ts_event": 1_766_599_200_000_000_000_u64
                }
            ]
        })),
    );
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "orders": [
                {
                    "command_id": "O-LOC-1",
                    "path": acc1,
                    "symbol": "XAUUSD",
                    "side": "buy",
                    "order_type": "stop",
                    "quantity": "2",
                    "trigger_price": "2650.00",
                    "state": "emulated",
                    "custody": "local",
                    "commands": [{"command_id": "C-1", "op": "cancel", "state": "pending"}],
                    "history": [{"state": "emulated", "ts_event": 1_766_599_210_000_000_000_u64}]
                }
            ]
        })),
    );
    store.apply(
        AccountStream::ExternalOrders,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "external_orders": [
                {
                    "path": acc1,
                    "symbol": "GBPUSD",
                    "order_id": "EXT-9",
                    "owner": "external",
                    "side": "sell",
                    "order_type": "limit",
                    "quantity": "5000",
                    "filled_qty": "0",
                    "price": "1.27000",
                    "state": "accepted",
                    "ts_event": 1_766_599_220_000_000_000_u64
                }
            ]
        })),
    );

    let eur_path = format!("{acc1}/instruments/cfd/EURUSD");
    let gbp_path = format!("{acc1}/instruments/cfd/GBPUSD");
    let mut q_eur = QuoteStore::new(&format!("{eur_path}/quotes"));
    q_eur.apply(WatchEvent::Message(json!({
        "type": "quote",
        "path": eur_path,
        "bid": "1.08500",
        "ask": "1.08520",
        "ts_event": 1_766_599_200_000_000_000_u64
    })));
    let mut q_gbp = QuoteStore::new(&format!("{gbp_path}/quotes"));
    q_gbp.apply(WatchEvent::Message(json!({
        "type": "quote",
        "path": gbp_path,
        "bid": "1.26800",
        "ask": "1.26830",
        "ts_event": 1_766_599_200_000_000_000_u64
    })));

    let mut quotes = BTreeMap::new();
    quotes.insert(eur_path, q_eur.view());
    quotes.insert(gbp_path, q_gbp.view());

    state.set_live_data(LiveData {
        account_path: Some(acc1.to_owned()),
        account_view: Some(store.view()),
        quotes,
        bars: BTreeMap::new(),
    });
    state
}

#[test]
fn k5a_rows_and_tags_exposed_by_accessible_name() {
    let mut harness = build_harness(TickBrewApp::with_state(sample_live_state()));
    harness.run();

    // Watchlist row carries symbol, bid, ask, spread in its accessible name.
    let accessible = collect_accessible_strings(&harness);
    assert!(
        accessible.iter().any(|s| s.contains("EURUSD")
            && s.contains("1.08500")
            && s.contains("1.08520")
            && s.contains("0.00020")),
        "watchlist row must expose symbol, bid, ask, spread; got {accessible:?}"
    );
    // Position row carries symbol, side, qty, unrealized PnL, and External owner tag.
    assert!(
        accessible.iter().any(|s| s.contains("EURUSD")
            && s.contains("10000")
            && s.contains("25.40")
            && s.contains("External")),
        "positions row must expose values and External tag; got {accessible:?}"
    );

    // Switch to Orders tab and check Local + Pending and External tags.
    harness.get_by_label("Orders").click();
    harness.run();
    let orders_acc = collect_accessible_strings(&harness);
    assert!(
        orders_acc
            .iter()
            .any(|s| s.contains("XAUUSD") && s.contains("Local") && s.contains("Pending")),
        "orders row must expose Local and Pending tags; got {orders_acc:?}"
    );
    assert!(
        orders_acc
            .iter()
            .any(|s| s.contains("GBPUSD") && s.contains("External")),
        "external order row must expose External tag; got {orders_acc:?}"
    );
}

#[test]
fn k5a_watchlist_click_binds_group_and_updates_top_bar() {
    let mut harness = build_harness(TickBrewApp::with_state(sample_live_state()));
    harness.run();

    assert_eq!(harness.state().state().link_group_symbol("A"), None);

    // Find the GBPUSD watchlist row by accessible name and click it.
    let gbp_row = harness
        .query_all_by_role(egui::Role::Button)
        .find(|n| {
            n.accesskit_node()
                .label()
                .is_some_and(|l| l.contains("GBPUSD") && l.contains("1.26800"))
        })
        .expect("GBPUSD watchlist row must exist");
    gbp_row.click();
    harness.run();

    assert_eq!(
        harness.state().state().link_group_symbol("A"),
        Some("GBPUSD")
    );
    let accessible = collect_accessible_strings(&harness);
    assert!(
        accessible
            .iter()
            .any(|s| s.contains("Active symbol") && s.contains("GBPUSD")),
        "top bar active symbol button must reflect GBPUSD; got {accessible:?}"
    );
}

#[test]
fn k5a_symbol_search_by_keyboard_binds_and_escapes() {
    let mut harness = build_harness(TickBrewApp::with_state(sample_live_state()));
    harness.run();

    // Open symbol search from top bar button.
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

    assert!(harness.state().state().symbol_search.is_some());

    // Type "usd", move down once with ArrowDown, press Enter -> chooses second match (GBPUSD).
    harness
        .state_mut()
        .state_mut()
        .symbol_search
        .as_mut()
        .unwrap()
        .query = "usd".to_owned();
    harness.run();
    harness.key_press(egui::Key::ArrowDown);
    harness.run();
    harness.key_press(egui::Key::Enter);
    harness.run();

    assert!(harness.state().state().symbol_search.is_none());
    assert_eq!(
        harness.state().state().link_group_symbol("A"),
        Some("GBPUSD")
    );

    // Open again and press Esc -> closes without changing binding.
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
    assert!(harness.state().state().symbol_search.is_some());
    harness.key_press(egui::Key::Escape);
    harness.run();
    assert!(harness.state().state().symbol_search.is_none());
    assert_eq!(
        harness.state().state().link_group_symbol("A"),
        Some("GBPUSD")
    );
}

#[test]
fn k5a_lost_link_shows_strip_and_keeps_rows() {
    use std::time::Duration;
    use tickbrew_client_core::StreamStatus;

    let mut state = sample_live_state();
    // Transition positions stream to LinkLost while keeping existing records.
    if let Some(view) = state.live_data.account_view.as_mut() {
        view.positions.status = StreamStatus::LinkLost {
            cause: ClientError::ServerClosed,
        };
    }
    let _ = (Duration::from_millis(1), WatchEvent::Open);
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    let accessible = collect_accessible_strings(&harness);
    assert!(
        accessible
            .iter()
            .any(|s| s.contains("Link lost - last known data")),
        "expected S6 lost-link strip; got {accessible:?}"
    );
    assert!(
        accessible
            .iter()
            .any(|s| s.contains("EURUSD") && s.contains("10000")),
        "existing position row must stay visible under lost-link strip; got {accessible:?}"
    );
}

#[test]
fn k5a_switching_account_never_shows_rows_of_first_account() {
    let mut state = sample_live_state();
    bind_group(&mut state, "EURUSD");
    let mut eur_store = minute_quotes("EURUSD", 3);
    show_feed(&mut state, "EURUSD", &mut eur_store);

    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    // Confirm first account's position, quote, and chart bars are visible.
    let before = collect_accessible_strings(&harness);
    assert!(
        before
            .iter()
            .any(|s| s.contains("EURUSD") && s.contains("10000")),
        "first account position must be visible before switching"
    );
    assert!(
        before.iter().any(|s| s.contains("O 1.08520")),
        "first account chart bars must be visible before switching"
    );

    let old_live_data = harness.state().state().live_data.clone();
    let acc2 = "adapter:/cTrader/Fusion%20Markets/demo/49906084";

    // Switch to the second account.
    harness
        .state_mut()
        .dispatch(Action::SelectAccount(acc2.to_owned()));

    // Put old-account data back in AFTER the switch (both with old account_path and with mismatched
    // AccountView::account) to exercise the active_* guards directly.
    harness
        .state_mut()
        .state_mut()
        .set_live_data(old_live_data.clone());
    harness.run();

    let after = collect_accessible_strings(&harness);
    assert!(
        !after
            .iter()
            .any(|s| s.contains("EURUSD") && s.contains("10000")),
        "first account's position row must NEVER appear under second account; got {after:?}"
    );
    assert!(
        !after
            .iter()
            .any(|s| s.contains("1.08500") && s.contains("1.08520")),
        "first account's quote row must NEVER appear under second account; got {after:?}"
    );
    assert!(
        !after.iter().any(|s| s.contains("O 1.08520")),
        "first account's chart bars must NEVER appear under second account; got {after:?}"
    );

    // Even if live_data.account_path matches acc2 while account_view.account is still acc1, hide it.
    let mut mismatched = old_live_data;
    mismatched.account_path = Some(acc2.to_owned());
    harness.state_mut().state_mut().set_live_data(mismatched);
    harness.run();

    let after_mismatched = collect_accessible_strings(&harness);
    assert!(
        !after_mismatched
            .iter()
            .any(|s| s.contains("EURUSD") && s.contains("10000")),
        "mismatched AccountView::account must NEVER appear under second account; got {after_mismatched:?}"
    );
}

#[test]
fn k5a_watchlist_plus_adds_and_remove_button_updates_settings() {
    let mut state = sample_live_state();
    // Start watchlist with just EURUSD so we can add XAUUSD via `+` search and remove EURUSD.
    let wl_id = state
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "watchlist")
        .unwrap()
        .id
        .clone();
    state
        .workspace
        .apply(&[WorkspaceOp::SetView {
            id: wl_id.clone(),
            settings: Some(json!({ "symbols": ["cfd/EURUSD"] })),
            link_group: None,
        }])
        .unwrap();

    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    // Click `+` in watchlist header -> opens symbol search targeting AddToWatchlist.
    harness.get_by_label("Add symbol to watchlist").click();
    harness.run();
    assert!(harness.state().state().symbol_search.is_some());

    // Search "gold" -> picks XAUUSD by Enter.
    harness
        .state_mut()
        .state_mut()
        .symbol_search
        .as_mut()
        .unwrap()
        .query = "gold".to_owned();
    harness.run();
    harness.key_press(egui::Key::Enter);
    harness.run();

    let settings = harness
        .state()
        .state()
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.id == wl_id)
        .unwrap()
        .settings
        .as_ref()
        .unwrap();
    assert_eq!(settings["symbols"], json!(["cfd/EURUSD", "cfd/XAUUSD"]));

    // Click remove button on EURUSD row.
    harness.get_by_label("Remove EURUSD from watchlist").click();
    harness.run();
    let settings = harness
        .state()
        .state()
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.id == wl_id)
        .unwrap()
        .settings
        .as_ref()
        .unwrap();
    assert_eq!(settings["symbols"], json!(["cfd/XAUUSD"]));
}

#[test]
fn k5a_positions_closed_switch_and_account_module_overview() {
    let mut state = sample_live_state();
    // Add a closed position to the account store.
    if let Some(view) = state.live_data.account_view.as_mut() {
        let mut items = (*view.positions.items).clone();
        let closed: tickbrew_client_core::types::Position = serde_json::from_value(json!({
            "position_id": "P-CLOSED-1",
            "path": "adapter:/sim/TickBrew/sim/SIM-001",
            "symbol": "XAUUSD",
            "state": "closed",
            "side": "short",
            "quantity": "3",
            "avg_px_open": "2640.00",
            "realized_pnl": "120.00",
            "currency": "USD",
            "owner": "tickbrew",
            "ts_opened": 1_766_599_100_000_000_000_u64,
            "ts_closed": 1_766_599_150_000_000_000_u64,
            "ts_event": 1_766_599_150_000_000_000_u64
        }))
        .unwrap();
        items.push(Arc::new(closed));
        view.positions.items = Arc::new(items);
    }

    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    // Closed position is hidden by default.
    let before = collect_accessible_strings(&harness);
    assert!(
        !before
            .iter()
            .any(|s| s.contains("Position XAUUSD") && s.contains("Closed")),
        "closed position should be hidden until Closed switch is enabled"
    );

    // Toggle Closed switch -> closed position appears.
    harness.get_by_label("Closed").click();
    harness.run();
    let after = collect_accessible_strings(&harness);
    assert!(
        after
            .iter()
            .any(|s| s.contains("Position XAUUSD") && s.contains("120.00") && s.contains("Closed")),
        "closed position must appear after toggling Closed switch; got {after:?}"
    );

    // Switch to Account tab -> verify name, broker, environment, currency, balance, open positions, working orders.
    harness.get_by_label("Account").click();
    harness.run();
    let acct = collect_accessible_strings(&harness);
    for needle in [
        "Account: SIM-001",
        "Broker: TickBrew",
        "Environment: sim",
        "Currency: USD",
        "Balance: 100000.00",
        "Open positions: 1",
        "Working orders: 2",
    ] {
        assert!(
            acct.iter().any(|s| s.contains(needle)),
            "expected {needle:?} in Account module; got {acct:?}"
        );
    }
}

#[test]
fn link_group_change_from_module_menu_updates_document() {
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");
    let state = AppState::from_workspace_file(ws_path, connected_config(None));
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    // Initially Chart belongs to link group A.
    let chart_before = harness
        .state()
        .state()
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "chart")
        .unwrap();
    assert_eq!(chart_before.link_group.as_deref(), Some("A"));

    // Open Chart module menu and unlink it.
    harness.get_by_label("Module menu for Chart").click();
    harness.run();
    harness.get_by_label("Unlinked").click();
    harness.run();

    let chart_after = harness
        .state()
        .state()
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "chart")
        .unwrap();
    assert_eq!(chart_after.link_group, None);
    let _ = Vec2::ZERO;
}

const SIM: &str = "adapter:/sim/TickBrew/sim/SIM-001";
const T0: u64 = 1_766_599_200_000_000_000; // 2025-12-24 18:00:00 UTC
const SEC: u64 = 1_000_000_000;
const MINUTE: u64 = 60 * SEC;

fn sim_instrument(symbol: &str) -> String {
    format!("{SIM}/instruments/cfd/{symbol}")
}

/// A quote store of `symbol` with one bar per minute: open 1.08500 + 10 per minute, high +30, low -10, close +10
/// (in points).
fn minute_quotes(symbol: &str, minutes: u64) -> QuoteStore {
    let path = sim_instrument(symbol);
    let mut store = QuoteStore::new(&format!("{path}/quotes"));
    for minute in 0..minutes {
        let base = 108_500 + 10 * minute;
        for (second, points) in [(0, 0), (10, 30), (20, -10_i64), (30, 10)] {
            let price = format!("{:.5}", (base as i64 + points) as f64 / 100_000.0);
            send_quote(
                &mut store,
                &path,
                &price,
                T0 + minute * MINUTE + second * SEC,
            );
        }
    }
    store
}

fn send_quote(store: &mut QuoteStore, path: &str, bid: &str, ts: u64) {
    store.apply(WatchEvent::Message(json!({
        "type": "quote", "path": path, "bid": bid, "ask": "9", "ts_event": ts
    })));
}

/// Puts the quote and the bars of `store` in the frame data, at the interval of the top bar.
fn show_feed(state: &mut AppState, symbol: &str, store: &mut QuoteStore) {
    let interval = interval_ns(&state.interval);
    let path = sim_instrument(symbol);
    state.live_data.quotes.insert(path.clone(), store.view());
    state.live_data.bars.insert(path, store.bars(interval));
}

fn bind_group(state: &mut AppState, symbol: &str) {
    state
        .workspace
        .apply(&[WorkspaceOp::Bind {
            group: Some("A".to_owned()),
            view: None,
            instrument: Some(sim_instrument(symbol)),
        }])
        .unwrap();
}

fn chart_state(minutes: u64) -> (AppState, QuoteStore) {
    let mut state = sample_live_state();
    bind_group(&mut state, "EURUSD");
    let mut store = minute_quotes("EURUSD", minutes);
    show_feed(&mut state, "EURUSD", &mut store);
    (state, store)
}

fn chart_id(state: &AppState) -> String {
    state
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "chart")
        .unwrap()
        .id
        .clone()
}

fn has(harness: &Harness<'_, TickBrewApp>, text: &str) -> bool {
    collect_accessible_strings(harness)
        .iter()
        .any(|s| s.contains(text))
}

#[track_caller]
fn assert_shows(harness: &Harness<'_, TickBrewApp>, text: &str) {
    assert!(
        has(harness, text),
        "expected {text:?} in {:?}",
        collect_accessible_strings(harness)
    );
}

#[track_caller]
fn assert_hides(harness: &Harness<'_, TickBrewApp>, text: &str) {
    assert!(!has(harness, text), "did not expect {text:?}");
}

#[test]
fn k5b_legend_shows_the_last_bar_or_the_one_under_the_pointer() {
    let (state, _) = chart_state(3);
    let id = chart_id(&state);
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    assert_shows(&harness, "EURUSD · 1m · TickBrew");
    assert_shows(&harness, "Bars since 18:00:00 - bid");
    let last = "O 1.08520  H 1.08550  L 1.08510  C 1.08530  +0.00010 (+0.01%)";
    assert_shows(&harness, last);
    assert_hides(&harness, "Partial bar");

    let x = harness.state().charts().bar_x(&id, 0).unwrap();
    let y = find_pane_rect(harness.state(), &id).center().y;
    harness.hover_at(egui::pos2(x, y));
    harness.run();
    assert_shows(
        &harness,
        "O 1.08500  H 1.08530  L 1.08490  C 1.08510  +0.00010 (+0.01%)  Partial bar",
    );
    assert_hides(&harness, last);
}

#[test]
fn k5b_interval_and_instrument_changes_show_only_their_own_bars() {
    let (state, mut eur) = chart_state(7);
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    harness.get_by_label("5m").click();
    harness.run();
    show_feed(harness.state_mut().state_mut(), "EURUSD", &mut eur);
    harness.run();
    assert_shows(&harness, "EURUSD · 5m · TickBrew");
    assert_shows(&harness, "O 1.08550  H 1.08590  L 1.08540  C 1.08570");

    // Another instrument with no quote yet shows nothing of the former one.
    let gbp = sim_instrument("GBPUSD");
    let mut store = QuoteStore::new(&format!("{gbp}/quotes"));
    bind_group(harness.state_mut().state_mut(), "GBPUSD");
    show_feed(harness.state_mut().state_mut(), "GBPUSD", &mut store);
    harness.run();
    assert_shows(&harness, "GBPUSD · 5m · TickBrew");
    assert_shows(&harness, "No quotes yet");
    assert_hides(&harness, "O 1.08550");
    assert_hides(&harness, "Bars since");

    send_quote(&mut store, &gbp, "1.26800", T0);
    show_feed(harness.state_mut().state_mut(), "GBPUSD", &mut store);
    harness.run();
    assert_shows(&harness, "O 1.26800  H 1.26800  L 1.26800  C 1.26800");
    assert_hides(&harness, "O 1.08550");
}

#[test]
fn k5b_empty_loading_and_lost_link_states_say_so() {
    let mut harness = build_harness(TickBrewApp::with_state(sample_live_state()));
    harness.run();
    assert_shows(&harness, "No instrument - choose a symbol in the top bar");

    bind_group(harness.state_mut().state_mut(), "XAUUSD");
    harness.run();
    assert_shows(&harness, "Loading...");

    let (state, mut store) = chart_state(3);
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();
    assert_hides(&harness, "Link lost");
    store.apply(WatchEvent::Resyncing {
        cause: ClientError::ServerClosed,
        wait: std::time::Duration::from_secs(1),
    });
    show_feed(harness.state_mut().state_mut(), "EURUSD", &mut store);
    harness.run();
    assert_shows(&harness, "Link lost - last known data");
    assert_shows(&harness, "C 1.08530");
    assert_shows(&harness, "Partial bar");
    assert_shows(&harness, "Bars since 18:00:00 - bid");
}

#[test]
fn k5b_account_lines_inform_with_the_tags_of_the_tables() {
    let (mut state, _) = chart_state(3);
    let mut store = AccountStore::new(SIM);
    store.apply_instruments(Ok(serde_json::from_value::<Instruments>(json!({
        "instruments": [{"path": sim_instrument("EURUSD"), "symbol": "EURUSD", "kind": "cfd",
            "quote_currency": "USD", "price_precision": 5, "tick_size": "0.00001", "size_increment": "1"}]
    }))
    .unwrap()));
    state.live_data.account_view = Some(store.view());
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();
    assert_hides(&harness, "Chart line");

    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({"type": "snapshot", "positions": [{
            "position_id": "P-1", "path": SIM, "symbol": "EURUSD", "state": "open", "side": "long",
            "quantity": "10000", "avg_px_open": "1.08505", "owner": "external",
            "ts_opened": T0, "ts_event": T0
        }]})),
    );
    let order = |id: &str, symbol: &str, state: &str, price: &str| {
        json!({"command_id": id, "path": SIM, "symbol": symbol, "side": "buy", "order_type": "limit",
            "quantity": "5", "price": price, "state": state, "custody": "venue"})
    };
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({"type": "snapshot", "orders": [
            order("O-1", "EURUSD", "accepted", "1.08495"),
            order("O-2", "EURUSD", "unknown", "1.08515"),
            order("O-3", "EURUSD", "filled", "1.08525"),
            order("O-4", "GBPUSD", "accepted", "1.26000"),
        ]})),
    );
    harness.state_mut().state_mut().live_data.account_view = Some(store.view());
    harness.run();
    assert_shows(&harness, "Chart line Long 10000 · External at 1.08505");
    assert_shows(&harness, "Chart line Buy Limit 5 at 1.08495");
    assert_shows(&harness, "Chart line Buy Limit 5 · Unknown at 1.08515");
    assert_hides(&harness, "at 1.08525");
    assert_hides(&harness, "at 1.26000");
    assert_hides(&harness, "Old data");

    store.apply(
        AccountStream::Orders,
        WatchEvent::Resyncing {
            cause: ClientError::ServerClosed,
            wait: std::time::Duration::from_secs(1),
        },
    );
    harness.state_mut().state_mut().live_data.account_view = Some(store.view());
    harness.run();
    assert_shows(&harness, "Chart line Buy Limit 5 · Old data at 1.08495");
    assert_shows(&harness, "Chart line Long 10000 · External at 1.08505");
    assert_hides(&harness, "at 1.08505 old data");
    assert_hides(&harness, "Chart line Buy Limit 5 at 1.08495 old data");
}

#[test]
fn k5b_a_chart_of_an_instrument_this_account_does_not_have_says_so_without_a_broker() {
    let acc2 = "adapter:/cTrader/Fusion%20Markets/demo/49906084";
    // An instrument of another account: its bars and quotes are never read for this account, whether or not the
    // list of this account is there yet.
    for list_loaded in [true, false] {
        let (mut state, mut store) = chart_state(3);
        let foreign = format!("{acc2}/instruments/cfd/EURUSD");
        state
            .workspace
            .apply(&[WorkspaceOp::Bind {
                group: Some("A".to_owned()),
                view: None,
                instrument: Some(foreign.clone()),
            }])
            .unwrap();
        let interval = interval_ns(&state.interval);
        state.live_data.bars.insert(foreign, store.bars(interval));
        if !list_loaded {
            state.live_data.account_view = Some(AccountStore::new(SIM).view());
        }
        let mut harness = build_harness(TickBrewApp::with_state(state));
        harness.run();
        assert_shows(&harness, "EURUSD · 1m");
        assert_shows(&harness, "This account does not have this instrument");
        assert_hides(&harness, "1m · TickBrew");
        assert_hides(&harness, "1m · Fusion");
        if list_loaded {
            // Other modules say Loading... while the list is not there.
            assert_hides(&harness, "Loading...");
        }
        assert_hides(&harness, "Bars since");
        assert_hides(&harness, "O 1.08");
    }

    // An instrument of this account that its current list does not have, although there are bars of it.
    let (mut state, mut store) = chart_state(3);
    bind_group(&mut state, "NOPE");
    let interval = interval_ns(&state.interval);
    state
        .live_data
        .bars
        .insert(sim_instrument("NOPE"), store.bars(interval));
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();
    assert_shows(&harness, "NOPE · 1m");
    assert_shows(&harness, "This account does not have this instrument");
    assert_hides(&harness, "1m · TickBrew");
    assert_hides(&harness, "Loading...");
    assert_hides(&harness, "Bars since");
    assert_hides(&harness, "O 1.08");

    // While the list is not there yet, it is still loading.
    let (mut state, _) = chart_state(3);
    bind_group(&mut state, "NOPE");
    state.live_data.account_view = Some(AccountStore::new(SIM).view());
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();
    assert_shows(&harness, "NOPE · 1m · TickBrew");
    assert_shows(&harness, "Loading...");
    assert_hides(&harness, "does not have");
}

#[test]
fn k5b_without_an_instrument_record_the_symbol_is_decoded_and_the_precision_comes_from_the_bar() {
    let mut state = sample_live_state();
    bind_group(&mut state, "US%20500");
    let path = sim_instrument("US%20500");
    let mut quotes = QuoteStore::new(&format!("{path}/quotes"));
    send_quote(&mut quotes, &path, "5000.5", T0);
    show_feed(&mut state, "US%20500", &mut quotes);
    let mut store = AccountStore::new(SIM);
    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({"type": "snapshot", "positions": [{
            "position_id": "P-1", "path": SIM, "symbol": "US 500", "state": "open", "side": "long",
            "quantity": "2", "avg_px_open": "4999.5", "owner": "tickbrew",
            "ts_opened": T0, "ts_event": T0
        }]})),
    );
    state.live_data.account_view = Some(store.view());
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();
    assert_shows(&harness, "US 500 · 1m · TickBrew");
    assert_hides(&harness, "US%20500 · 1m");
    assert_shows(&harness, "Chart line Long 2 at 4999.5");
    assert_shows(
        &harness,
        "O 5000.5  H 5000.5  L 5000.5  C 5000.5  +0.0 (+0.00%)  Partial bar",
    );
}

#[test]
fn k5b_the_start_of_the_bars_carries_its_date_when_it_is_not_today() {
    let (mut state, _) = chart_state(3);
    state.clock_override = Some((jiff::tz::TimeZone::UTC, jiff::civil::date(2025, 12, 25)));
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();
    assert_shows(&harness, "Bars since 2025-12-24 18:00:00 - bid");
}

fn wheel(harness: &mut Harness<'_, TickBrewApp>, at: Pos2, lines: f32) {
    harness.hover_at(at);
    harness.run();
    harness.event(egui::Event::MouseWheel {
        unit: egui::MouseWheelUnit::Line,
        delta: vec2(0.0, lines),
        modifiers: egui::Modifiers::NONE,
        phase: egui::TouchPhase::Move,
        source: egui::MouseWheelSource::Wheel,
    });
    harness.run();
}

#[test]
fn k5b_each_chart_keeps_its_own_zoom_and_offers_no_trading_control() {
    let (mut state, mut store) = chart_state(300);
    let first = chart_id(&state);
    state.dispatch(
        Action::AddModule {
            kind: "chart".to_owned(),
        },
        std::time::Instant::now(),
    );
    let second = state.workspace.layout.views.last().unwrap().id.clone();
    let window = state.workspace.layout.windows[0].id.clone();
    let tabs = |id: &str| ArrangementNode::Tabs {
        weight: Some("1".to_owned()),
        tabs: vec![id.to_owned()],
        extra: BTreeMap::new(),
    };
    state
        .workspace
        .apply(&[WorkspaceOp::Arrange {
            window,
            arrangement: ArrangementNode::Split {
                split: SplitAxis::Horizontal,
                weight: None,
                children: state
                    .workspace
                    .layout
                    .views
                    .iter()
                    .map(|v| tabs(&v.id))
                    .collect(),
                extra: BTreeMap::new(),
            },
        }])
        .unwrap();
    let mut harness = Harness::builder()
        .with_size(vec2(2600.0, 900.0))
        .build_ui_state(|ui, app| app.render_ui(ui), TickBrewApp::with_state(state));
    harness.run();

    let zoom =
        |h: &Harness<'_, TickBrewApp>, id: &str| h.state().charts().visible_bars(id).unwrap();
    let (first_before, second_before) = (zoom(&harness, &first), zoom(&harness, &second));
    let at = find_pane_rect(harness.state(), &first).center();
    wheel(&mut harness, at, 5.0);
    let zoomed = zoom(&harness, &first);
    assert!(zoomed < first_before, "{zoomed} {first_before}");
    assert_eq!(zoom(&harness, &second), second_before);

    // A new quote keeps the zoom.
    let path = sim_instrument("EURUSD");
    send_quote(&mut store, &path, "1.09000", T0 + 300 * MINUTE);
    show_feed(harness.state_mut().state_mut(), "EURUSD", &mut store);
    harness.run();
    assert_eq!(zoom(&harness, &first), zoomed);
    assert_eq!(zoom(&harness, &second), second_before);

    // Nothing of the library trades: no button, and its keys and the right click do nothing.
    let revision = harness.state().state().workspace.revision;
    for modifiers in [egui::Modifiers::NONE, egui::Modifiers::SHIFT] {
        for key in [egui::Key::B, egui::Key::S] {
            harness.key_press_modifiers(modifiers, key);
            harness.run();
        }
    }
    harness.event(egui::Event::PointerButton {
        pos: at,
        button: egui::PointerButton::Secondary,
        pressed: true,
        modifiers: egui::Modifiers::NONE,
    });
    harness.event(egui::Event::PointerButton {
        pos: at,
        button: egui::PointerButton::Secondary,
        pressed: false,
        modifiers: egui::Modifiers::NONE,
    });
    harness.run();
    assert!(!egui::Popup::is_any_open(&harness.ctx));
    assert_eq!(harness.state().state().workspace.revision, revision);
    for text in collect_accessible_strings(&harness) {
        let lower = text.to_lowercase();
        assert!(
            !["buy", "sell"].contains(&lower.as_str()) && !lower.starts_with("sell "),
            "{text}"
        );
    }
}

#[test]
fn k5b_a_chart_moved_away_offers_to_return_and_an_idle_window_does_not_repaint() {
    let (state, _) = chart_state(300);
    let id = chart_id(&state);
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();
    assert_hides(&harness, "Scroll to the latest bar");

    let from = find_pane_rect(harness.state(), &id).center();
    let to = from + vec2(300.0, 0.0);
    harness.drag_at(from);
    harness.run();
    harness.hover_at(to);
    harness.run();
    harness.drop_at(to);
    harness.run();
    assert_shows(&harness, "Scroll to the latest bar");

    harness.get_by_label("Scroll to the latest bar").click();
    harness.run();
    assert_hides(&harness, "Scroll to the latest bar");

    harness.hover_at(egui::pos2(0.0, 0.0));
    harness.run();
    harness.step();
    assert_eq!(
        harness.output().viewport_output[&egui::ViewportId::ROOT].repaint_delay,
        std::time::Duration::MAX
    );
}

#[test]
fn newer_schema_unreadable_structure_shows_default_layout_read_only() {
    let dir = TempDir::new().unwrap();
    let newer_path = dir.path().join("newer_v2.json");
    let raw = r#"{"schema": 99, "layout": "incompatible-v2-shape"}"#;
    std::fs::write(&newer_path, raw).unwrap();

    let state = AppState::from_workspace_file(newer_path.clone(), connected_config(None));
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    assert!(
        newer_path.exists(),
        "newer schema file with unreadable structure must stay in place"
    );
    assert_eq!(std::fs::read_to_string(&newer_path).unwrap(), raw);
    assert!(matches!(
        harness.state().state().workspace_status,
        WorkspaceStatus::ReadOnlyNewerSchema { schema: 99, .. }
    ));
    assert!(harness.state().state().save_blocked);
    assert!(harness.state().state().is_read_only());

    for title in ["Chart", "Watchlist", "Positions", "Orders", "Account"] {
        assert!(
            harness.query_by_label(title).is_some(),
            "expected default layout module {title:?}"
        );
    }

    let accessible = collect_accessible_strings(&harness);
    assert!(
        accessible
            .iter()
            .any(|s| s.contains("Read-only") && s.contains("99")),
        "status bar must display newer-schema read-only message; got {accessible:?}"
    );

    harness.state_mut().state_mut().save_workspace_now();
    harness.state_mut().state_mut().save_on_exit();
    assert_eq!(std::fs::read_to_string(&newer_path).unwrap(), raw);
}

#[cfg(unix)]
#[test]
fn read_only_directory_workspace_loads_and_reports_not_saved() {
    use std::os::unix::fs::PermissionsExt;

    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("workspace.json");
    let mut doc = Workspace::first("alice", "main");
    doc.apply(&[WorkspaceOp::SetPrivacy {
        masked: vec!["account_number".into()],
    }])
    .unwrap();
    {
        let (mut file, _) = WorkspaceFile::load(&ws_path).unwrap();
        file.save(&doc).unwrap();
    }
    let _ = std::fs::remove_file(dir.path().join("workspace.json.lock"));

    let orig_mode = std::fs::metadata(dir.path()).unwrap().permissions().mode();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o500)).unwrap();
    let enforced = std::fs::File::create(dir.path().join("probe")).is_err();

    let state = AppState::from_workspace_file(ws_path.clone(), connected_config(None));
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(orig_mode)).unwrap();

    if enforced {
        let mut harness = build_harness(TickBrewApp::with_state(state));
        harness.run();

        assert_eq!(
            harness.state().state().workspace.revision,
            doc.revision,
            "readable workspace in read-only directory must be loaded, not replaced by default"
        );
        assert!(harness.state().state().is_read_only());
        assert!(harness.state().state().save_blocked);

        let accessible = collect_accessible_strings(&harness);
        assert!(
            accessible
                .iter()
                .any(|s| s.to_ascii_lowercase().contains("not be saved")
                    || s.to_ascii_lowercase().contains("read-only")),
            "status bar must say workspace will not be saved; got {accessible:?}"
        );
    }
}

fn drag_tab_to(harness: &mut Harness<'_, TickBrewApp>, tab_label: &str, target: Pos2) {
    let from = harness.get_by_label(tab_label).rect().center();
    harness.hover_at(from);
    harness.step();
    harness.drag_at(from);
    harness.step();
    harness.hover_at(Pos2::new(
        (from.x + target.x) * 0.5,
        (from.y + target.y) * 0.5,
    ));
    harness.step();
    harness.hover_at(target);
    harness.step();
    harness.drop_at(target);
    harness.run();
}

fn find_tabs_containing<'a>(node: &'a ArrangementNode, view_id: &str) -> Option<&'a [String]> {
    match node {
        ArrangementNode::Tabs { tabs, .. } => {
            if tabs.iter().any(|t| t == view_id) {
                Some(tabs)
            } else {
                None
            }
        }
        ArrangementNode::Split { children, .. } => children
            .iter()
            .find_map(|child| find_tabs_containing(child, view_id)),
    }
}

fn has_split_with_axis(node: &ArrangementNode, axis: SplitAxis) -> bool {
    match node {
        ArrangementNode::Tabs { .. } => false,
        ArrangementNode::Split {
            split, children, ..
        } => *split == axis || children.iter().any(|c| has_split_with_axis(c, axis)),
    }
}

#[test]
fn item1_drag_to_bottom_and_side_edge_alone_and_in_stack_of_two() {
    // 1. Alone -> bottom edge: drag Watchlist onto bottom edge of Chart (alone in its stack).
    {
        let dir = TempDir::new().unwrap();
        let state =
            AppState::from_workspace_file(dir.path().join("a.json"), connected_config(None));
        let mut harness = build_harness(TickBrewApp::with_state(state));
        harness.run();

        let chart = chart_id(harness.state().state());
        let wl = harness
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
        let rect = find_pane_rect(harness.state(), &chart);
        let bottom_edge = Pos2::new(rect.center().x, rect.bottom() - rect.height() * 0.25);
        drag_tab_to(&mut harness, "Watchlist", bottom_edge);

        let doc = harness.state().state().workspace.layout.windows[0]
            .arrangement
            .clone();
        assert_ne!(
            find_tabs_containing(&doc, &chart),
            find_tabs_containing(&doc, &wl),
            "dragging Watchlist to Chart bottom edge must split, not stack as tabs: {doc:#?}"
        );
        assert!(has_split_with_axis(&doc, SplitAxis::Vertical));
        harness.step();
        assert_eq!(
            tree_to_arrangement(harness.state().tree()),
            doc,
            "tree_to_arrangement(tree) must equal document after another frame"
        );
    }

    // 2. Alone -> side edge: drag Positions onto right edge of Chart (alone in its stack).
    {
        let dir = TempDir::new().unwrap();
        let state =
            AppState::from_workspace_file(dir.path().join("b.json"), connected_config(None));
        let mut harness = build_harness(TickBrewApp::with_state(state));
        harness.run();

        let chart = chart_id(harness.state().state());
        let pos_id = harness
            .state()
            .state()
            .workspace
            .layout
            .views
            .iter()
            .find(|v| v.kind == "positions")
            .unwrap()
            .id
            .clone();
        let rect = find_pane_rect(harness.state(), &chart);
        let right_edge = Pos2::new(rect.right() - rect.width() * 0.25, rect.center().y);
        drag_tab_to(&mut harness, "Positions", right_edge);

        let doc = harness.state().state().workspace.layout.windows[0]
            .arrangement
            .clone();
        assert_ne!(
            find_tabs_containing(&doc, &chart),
            find_tabs_containing(&doc, &pos_id),
            "dragging Positions to Chart side edge must split, not stack as tabs: {doc:#?}"
        );
        assert!(has_split_with_axis(&doc, SplitAxis::Horizontal));
        harness.step();
        assert_eq!(
            tree_to_arrangement(harness.state().tree()),
            doc,
            "tree_to_arrangement(tree) must equal document after another frame"
        );
    }

    // 3. Stack of two -> bottom edge: bottom stack has [Positions, Orders]; drag Watchlist to bottom edge of Positions.
    {
        let dir = TempDir::new().unwrap();
        let mut state =
            AppState::from_workspace_file(dir.path().join("c.json"), connected_config(None));
        // Close Account so bottom stack has exactly two tabs: [Positions, Orders].
        let acct_id = state
            .workspace
            .layout
            .views
            .iter()
            .find(|v| v.kind == "account")
            .unwrap()
            .id
            .clone();
        state.dispatch(
            Action::CloseModule { view_id: acct_id },
            std::time::Instant::now(),
        );
        let mut harness = build_harness(TickBrewApp::with_state(state));
        harness.run();

        let pos_id = harness
            .state()
            .state()
            .workspace
            .layout
            .views
            .iter()
            .find(|v| v.kind == "positions")
            .unwrap()
            .id
            .clone();
        let ord_id = harness
            .state()
            .state()
            .workspace
            .layout
            .views
            .iter()
            .find(|v| v.kind == "orders")
            .unwrap()
            .id
            .clone();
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

        let rect = find_pane_rect(harness.state(), &pos_id);
        let bottom_edge = Pos2::new(rect.center().x, rect.bottom() - rect.height() * 0.25);
        drag_tab_to(&mut harness, "Watchlist", bottom_edge);

        let doc = harness.state().state().workspace.layout.windows[0]
            .arrangement
            .clone();
        let pos_stack = find_tabs_containing(&doc, &pos_id).expect("positions stack");
        let wl_stack = find_tabs_containing(&doc, &wl_id).expect("watchlist stack");
        assert!(
            pos_stack.contains(&ord_id),
            "Orders must stay stacked with Positions: {doc:#?}"
        );
        assert!(
            !pos_stack.contains(&wl_id) && wl_stack == [wl_id.clone()],
            "Watchlist must be in its own split pane, not in Positions stack: {doc:#?}"
        );
        harness.step();
        assert_eq!(
            tree_to_arrangement(harness.state().tree()),
            doc,
            "tree_to_arrangement(tree) must equal document after another frame"
        );
    }

    // 4. Stack of two -> side edge (left edge): drag Watchlist to left edge of Positions in [Positions, Orders].
    {
        let dir = TempDir::new().unwrap();
        let mut state =
            AppState::from_workspace_file(dir.path().join("d.json"), connected_config(None));
        let acct_id = state
            .workspace
            .layout
            .views
            .iter()
            .find(|v| v.kind == "account")
            .unwrap()
            .id
            .clone();
        state.dispatch(
            Action::CloseModule { view_id: acct_id },
            std::time::Instant::now(),
        );
        let mut harness = build_harness(TickBrewApp::with_state(state));
        harness.run();

        let pos_id = harness
            .state()
            .state()
            .workspace
            .layout
            .views
            .iter()
            .find(|v| v.kind == "positions")
            .unwrap()
            .id
            .clone();
        let ord_id = harness
            .state()
            .state()
            .workspace
            .layout
            .views
            .iter()
            .find(|v| v.kind == "orders")
            .unwrap()
            .id
            .clone();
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

        let rect = find_pane_rect(harness.state(), &pos_id);
        let left_edge = Pos2::new(rect.left() + rect.width() * 0.25, rect.center().y);
        drag_tab_to(&mut harness, "Watchlist", left_edge);

        let doc = harness.state().state().workspace.layout.windows[0]
            .arrangement
            .clone();
        let pos_stack = find_tabs_containing(&doc, &pos_id).expect("positions stack");
        let wl_stack = find_tabs_containing(&doc, &wl_id).expect("watchlist stack");
        assert!(
            pos_stack.contains(&ord_id),
            "Orders must stay stacked with Positions on side split: {doc:#?}"
        );
        assert!(
            !pos_stack.contains(&wl_id) && wl_stack == [wl_id.clone()],
            "Watchlist must be in its own split pane, not in Positions stack: {doc:#?}"
        );
        harness.step();
        assert_eq!(
            tree_to_arrangement(harness.state().tree()),
            doc,
            "tree_to_arrangement(tree) must equal document after another frame"
        );
    }
}

#[test]
fn item2_empty_token_keeps_connection_and_disconnected_never_shows_current_data() {
    use tickbrew_client::state::ConnectionState;

    let (state, _) = chart_state(3);
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    // Open connect form while connected and submit an empty token.
    harness.state_mut().dispatch(Action::OpenConnectForm);
    harness.state_mut().dispatch(Action::SubmitConnect {
        server: DEFAULT_SERVER.to_owned(),
        token: "   ".to_owned(),
    });
    harness.run();

    assert!(
        matches!(
            harness.state().state().connection,
            ConnectionState::Connected { .. }
        ),
        "empty token while connected must leave connection as Connected, got {:?}",
        harness.state().state().connection
    );
    assert_shows(&harness, "token is required");
    assert_shows(&harness, "EURUSD");

    // Whatever the way connection leaves Connected, rows and bars without a running feed are never Current.
    harness.state_mut().state_mut().connection = ConnectionState::Failed {
        server: DEFAULT_SERVER.to_owned(),
        cause: "dropped".to_owned(),
    };
    harness.run();

    assert!(
        harness
            .state()
            .state()
            .live_data
            .account_view
            .as_ref()
            .is_none_or(|v| !v.positions.status.is_current() && !v.orders.status.is_current()),
        "positions/orders must never stay Current without a running feed"
    );
    assert!(
        harness
            .state()
            .state()
            .live_data
            .quotes
            .values()
            .all(|q| !q.status.is_current()),
        "quotes must never stay Current without a running feed"
    );
    assert!(
        harness.state().state().live_data.bars.is_empty(),
        "bars must not remain painted as Current without a running feed"
    );
    assert_hides(&harness, "O 1.08520");
    assert_hides(&harness, "Position EURUSD");
}

#[test]
fn item4_orders_table_waits_for_both_order_streams_before_saying_no_working_orders() {
    let mut state = sample_live_state();
    let mut store = AccountStore::new(SIM);
    // Orders is Current (empty), ExternalOrders is still Loading.
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({"type": "snapshot", "orders": []})),
    );
    state.live_data.account_view = Some(store.view());

    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();
    harness.get_by_label("Orders").click();
    harness.run();

    assert_shows(&harness, "Loading...");
    assert_hides(&harness, "No working orders");

    // Once ExternalOrders is also Current (empty), "No working orders" appears.
    store.apply(
        AccountStream::ExternalOrders,
        WatchEvent::Message(json!({"type": "snapshot", "external_orders": []})),
    );
    harness.state_mut().state_mut().live_data.account_view = Some(store.view());
    harness.run();
    assert_shows(&harness, "No working orders");
}

#[test]
fn item6_reconcile_node_preserves_unknown_fields_across_reorder_and_depth_change() {
    let mut tab_extra = BTreeMap::new();
    tab_extra.insert("tab_vendor".to_owned(), json!("keep-tab"));
    let mut split_extra = BTreeMap::new();
    split_extra.insert("split_vendor".to_owned(), json!("keep-split"));

    let prev = ArrangementNode::Split {
        split: SplitAxis::Vertical,
        weight: None,
        children: vec![
            ArrangementNode::Tabs {
                weight: Some("0.6".to_owned()),
                tabs: vec!["v-1".to_owned()],
                extra: BTreeMap::new(),
            },
            ArrangementNode::Tabs {
                weight: Some("0.4".to_owned()),
                tabs: vec!["v-2".to_owned(), "v-3".to_owned()],
                extra: tab_extra.clone(),
            },
        ],
        extra: split_extra.clone(),
    };

    // Reorder tabs [v-3, v-2] AND move that tab stack deeper inside a new horizontal split.
    let mut cand = ArrangementNode::Split {
        split: SplitAxis::Vertical,
        weight: None,
        children: vec![ArrangementNode::Split {
            split: SplitAxis::Horizontal,
            weight: Some("1".to_owned()),
            children: vec![
                ArrangementNode::Tabs {
                    weight: Some("0.5".to_owned()),
                    tabs: vec!["v-1".to_owned()],
                    extra: BTreeMap::new(),
                },
                ArrangementNode::Tabs {
                    weight: Some("0.5".to_owned()),
                    tabs: vec!["v-3".to_owned(), "v-2".to_owned()],
                    extra: BTreeMap::new(),
                },
            ],
            extra: BTreeMap::new(),
        }],
        extra: BTreeMap::new(),
    };

    assert!(stabilize_weights(&prev, &mut cand));
    let ArrangementNode::Split {
        extra: root_extra,
        children,
        ..
    } = &cand
    else {
        panic!("expected root split");
    };
    assert_eq!(
        root_extra, &split_extra,
        "root Split unknown fields must survive drag"
    );
    let ArrangementNode::Split {
        children: inner, ..
    } = &children[0]
    else {
        panic!("expected inner split");
    };
    let ArrangementNode::Tabs {
        extra: moved_extra, ..
    } = &inner[1]
    else {
        panic!("expected moved tabs");
    };
    assert_eq!(
        moved_extra, &tab_extra,
        "Tabs unknown fields must survive tab reorder and depth change"
    );
}

#[cfg(unix)]
#[test]
fn item7_save_on_exit_retries_after_save_error() {
    use std::os::unix::fs::PermissionsExt;

    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");
    let mut state = AppState::from_workspace_file(ws_path.clone(), connected_config(None));
    state.save_workspace_now();

    // Make directory non-writable so the next save hits SaveError (not Conflict/read-only load).
    let orig_mode = std::fs::metadata(dir.path()).unwrap().permissions().mode();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o500)).unwrap();
    let enforced = std::fs::File::create(dir.path().join("probe")).is_err();

    state.dispatch(
        Action::AddModule {
            kind: "orders".to_owned(),
        },
        std::time::Instant::now(),
    );
    let expected_rev = state.workspace.revision;
    state.save_workspace_now();

    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(orig_mode)).unwrap();

    if enforced {
        assert!(
            matches!(state.workspace_status, WorkspaceStatus::SaveError(_)),
            "expected SaveError, got {:?}",
            state.workspace_status
        );
        state.save_on_exit();
        assert_eq!(
            state.workspace_status,
            WorkspaceStatus::Saved,
            "save_on_exit must retry after SaveError"
        );
        let (_, reloaded) = WorkspaceFile::load(&ws_path).unwrap();
        let tickbrew_client_core::WorkspaceLoad::Loaded(ws) = reloaded else {
            panic!("expected Loaded");
        };
        assert_eq!(ws.revision, expected_rev);
    }
}

#[test]
fn item8_active_link_group_resets_on_load_and_reports_when_none() {
    let dir = TempDir::new().unwrap();

    // Case 1: loaded workspace has only group "B" (no "A").
    let path_b = dir.path().join("only_b.json");
    let mut ws_b = Workspace::first("alice", "main");
    ws_b.layout.link_groups.clear();
    ws_b.layout
        .link_groups
        .push(tickbrew_client_core::LinkGroup {
            id: "B".to_owned(),
            color: "#f59e0b".to_owned(),
            extra: BTreeMap::new(),
        });
    for v in &mut ws_b.layout.views {
        if v.link_group.as_deref() == Some("A") {
            v.link_group = Some("B".to_owned());
        }
    }
    WorkspaceFile::load(&path_b).unwrap().0.save(&ws_b).unwrap();

    let mut state = sample_live_state();
    state.load_workspace_file(path_b, "alice");
    assert_eq!(
        state.active_link_group.as_deref(),
        Some("B"),
        "active_link_group must reset to an existing group in the loaded workspace"
    );

    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();
    let sym_btn = harness
        .query_all_by_role(egui::Role::Button)
        .find(|n| {
            n.accesskit_node()
                .label()
                .is_some_and(|l| l.starts_with("Active symbol"))
        })
        .expect("Active symbol button");
    sym_btn.click();
    harness.run();
    harness.key_press(egui::Key::Enter);
    harness.run();
    assert!(
        harness
            .state()
            .state()
            .workspace
            .live
            .bindings
            .contains_key("B"),
        "symbol search must bind the existing group B"
    );

    // Case 2: loaded workspace has NO link groups at all.
    let path_none = dir.path().join("no_groups.json");
    let mut ws_none = Workspace::first("alice", "main");
    ws_none.layout.link_groups.clear();
    for v in &mut ws_none.layout.views {
        v.link_group = None;
    }
    WorkspaceFile::load(&path_none)
        .unwrap()
        .0
        .save(&ws_none)
        .unwrap();

    let mut state2 = sample_live_state();
    state2.load_workspace_file(path_none, "alice");
    assert_eq!(state2.active_link_group, None);
    let mut harness2 = build_harness(TickBrewApp::with_state(state2));
    harness2.run();
    assert_shows(&harness2, "No link group");
}

#[test]
fn item9_missing_watchlist_symbol_marks_only_that_row_not_whole_watchlist() {
    use tickbrew_client_core::{ApiError, StreamStatus};

    let mut state = sample_live_state();
    let wl_id = state
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "watchlist")
        .unwrap()
        .id
        .clone();
    state
        .workspace
        .apply(&[WorkspaceOp::SetView {
            id: wl_id,
            settings: Some(json!({ "symbols": ["cfd/EURUSD", "cfd/MISSING"] })),
            link_group: None,
        }])
        .unwrap();

    let missing_path = sim_instrument("MISSING");
    state.live_data.quotes.insert(
        missing_path.clone(),
        tickbrew_client_core::QuoteView {
            path: format!("{missing_path}/quotes"),
            status: StreamStatus::NotAvailable {
                cause: ClientError::NotFound(ApiError {
                    code: "not_found".into(),
                    message: "symbol absent".into(),
                }),
            },
            quote: None,
            total: 0,
        },
    );

    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    // No watchlist-wide "Not available" strip (only the missing row is marked).
    let accessible = collect_accessible_strings(&harness);
    assert!(
        !accessible.iter().any(|l| l == "Not available"),
        "one absent symbol must NOT put a watchlist-wide Not available strip; accessible={accessible:?}"
    );
    assert!(
        accessible
            .iter()
            .any(|b| b.contains("MISSING") && b.contains("Not available")),
        "missing row must be marked Not available; accessible={accessible:?}"
    );
    assert!(
        accessible
            .iter()
            .any(|b| b.contains("EURUSD") && b.contains("1.08500") && !b.contains("Not available")),
        "available EURUSD row must stay live and unmarked; accessible={accessible:?}"
    );
}

#[test]
fn item10_account_switch_defers_unbind_until_new_instruments_are_current() {
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");
    let mut state = sample_live_state();
    state.load_workspace_file(ws_path.clone(), "alice");
    // Add group B and bind A -> EURUSD, B -> XAUUSD on SIM-001.
    state
        .workspace
        .apply(&[
            WorkspaceOp::SetLinkGroup {
                id: "B".to_owned(),
                color: Some("#f59e0b".to_owned()),
            },
            WorkspaceOp::Bind {
                group: Some("A".to_owned()),
                view: None,
                instrument: Some(sim_instrument("EURUSD")),
            },
            WorkspaceOp::Bind {
                group: Some("B".to_owned()),
                view: None,
                instrument: Some(sim_instrument("XAUUSD")),
            },
        ])
        .unwrap();
    state.save_workspace_now();
    let saved_rev = state.workspace.revision;

    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    let acc2 = "adapter:/cTrader/Fusion%20Markets/demo/49906084";
    harness
        .state_mut()
        .dispatch(Action::SelectAccount(acc2.to_owned()));
    harness.run();

    // Before acc2 instruments arrive as Current: bindings MUST still be in the document (not saved as unbound!).
    assert_eq!(
        harness
            .state()
            .state()
            .workspace
            .live
            .bindings
            .get("A")
            .map(String::as_str),
        Some(sim_instrument("EURUSD").as_str()),
        "group A binding must stay in document until acc2 instruments are Current"
    );
    assert_eq!(
        harness.state().state().workspace.revision,
        saved_rev,
        "switching account must not dirty/save unbound workspace before acc2 instruments arrive"
    );
    // And nothing of the old account is painted on screen.
    assert_hides(&harness, "Active symbol: EURUSD");

    // Now acc2 instruments arrive as Current with EURUSD only (no XAUUSD).
    let mut store2 = AccountStore::new(acc2);
    let inst2: Instruments = serde_json::from_value(json!({
        "instruments": [{
            "path": format!("{acc2}/instruments/cfd/EURUSD"),
            "symbol": "EURUSD", "kind": "cfd",
            "quote_currency": "EUR", "price_precision": 5,
            "tick_size": "0.00001", "size_increment": "1"
        }]
    }))
    .unwrap();
    store2.apply_instruments(Ok(inst2));
    harness.state_mut().state_mut().live_data.account_view = Some(store2.view());
    harness.run();

    assert_eq!(
        harness
            .state()
            .state()
            .workspace
            .live
            .bindings
            .get("A")
            .map(String::as_str),
        Some(format!("{acc2}/instruments/cfd/EURUSD").as_str()),
        "group A must rebind to acc2 EURUSD once acc2 instruments are Current"
    );
    assert!(
        !harness
            .state()
            .state()
            .workspace
            .live
            .bindings
            .contains_key("B"),
        "group B must unbind only once acc2 instruments are Current and lack XAUUSD"
    );
}

#[test]
fn item12_positions_and_orders_show_account_link_strip_with_cause() {
    for (link_state, connected, expected_fragment, badge_text) in [
        ("unknown", true, "engine link lost", "Engine link lost"),
        ("incomplete", true, "incomplete", "incomplete"),
        ("current", false, "disconnected", "current"),
        ("catching_up", true, "catching up", "catching_up"),
    ] {
        let mut state = sample_live_state();
        let mut store = AccountStore::new(SIM);
        store.apply(
            AccountStream::Positions,
            WatchEvent::Message(json!({"type": "snapshot", "positions": []})),
        );
        store.apply(
            AccountStream::Orders,
            WatchEvent::Message(json!({"type": "snapshot", "orders": []})),
        );
        store.apply(
            AccountStream::ExternalOrders,
            WatchEvent::Message(json!({"type": "snapshot", "external_orders": []})),
        );
        store.apply(
            AccountStream::Link,
            WatchEvent::Message(json!({
                "type": "link",
                "path": SIM,
                "state": link_state,
                "connected": connected,
                "ts_event": T0
            })),
        );
        state.live_data.account_view = Some(store.view());

        let mut harness = build_harness(TickBrewApp::with_state(state));
        harness.run();

        // Positions tab is active by default: must show the thin strip with the cause
        // (distinct from the top-bar badge "Account link: <badge_text>").
        let pos_strings = collect_accessible_strings(&harness);
        assert!(
            pos_strings.iter().any(|l| {
                l.to_ascii_lowercase().contains(expected_fragment)
                    && l != &format!("Account link: {badge_text}")
            }),
            "Positions must carry its own link strip with cause for ({link_state}, {connected}); strings={pos_strings:?}"
        );

        // Switch to Orders tab and check the same strip.
        harness.get_by_label("Orders").click();
        harness.run();
        let ord_strings = collect_accessible_strings(&harness);
        assert!(
            ord_strings.iter().any(|l| {
                l.to_ascii_lowercase().contains(expected_fragment)
                    && l != &format!("Account link: {badge_text}")
            }),
            "Orders must carry its own link strip with cause for ({link_state}, {connected}); strings={ord_strings:?}"
        );
    }
}

#[test]
fn item3_second_user_or_other_server_switches_workspace_file_saves_old_and_reports_save_failure() {
    use tickbrew_client::{gateway::GatewayEvent, state::AccountOption};

    let dir = TempDir::new().unwrap();
    let mut state = AppState::new(CliConfig::default());
    state.workspace_base_dir = Some(dir.path().to_path_buf());

    let acc = vec![AccountOption {
        path: SIM.to_owned(),
        title: "SIM-001".to_owned(),
        broker: Some("TickBrew".to_owned()),
        environment: Some("sim".to_owned()),
        currency: Some("USD".to_owned()),
    }];

    // 1. Connect alice on server-1, add a module (dirty, not yet saved).
    assert!(state.apply_gateway_event(GatewayEvent::Connected {
        server: "http://127.0.0.1:7601".to_owned(),
        user: "alice".to_owned(),
        accounts: acc.clone(),
    }));
    let alice_s1_path = state.workspace_file.as_ref().unwrap().path().to_path_buf();
    state.dispatch(
        Action::AddModule {
            kind: "orders".to_owned(),
        },
        std::time::Instant::now(),
    );
    let alice_s1_rev = state.workspace.revision;
    let alice_s1_views = state.workspace.layout.views.len();
    assert!(matches!(
        state.workspace_status,
        WorkspaceStatus::Dirty { .. }
    ));

    // 2. Connect bob on server-1: alice's dirty change MUST be saved to alice's file, and bob gets
    //    bob's own workspace file (fresh default view count, not alice's extra module).
    assert!(state.apply_gateway_event(GatewayEvent::Connected {
        server: "http://127.0.0.1:7601".to_owned(),
        user: "bob".to_owned(),
        accounts: acc.clone(),
    }));
    let bob_s1_path = state.workspace_file.as_ref().unwrap().path().to_path_buf();
    assert_ne!(bob_s1_path, alice_s1_path);
    assert_eq!(state.workspace.layout.views.len(), 5);
    assert_eq!(state.previous_workspace_notice, None);

    let (_, reloaded_alice) = WorkspaceFile::load(&alice_s1_path).unwrap();
    let tickbrew_client_core::WorkspaceLoad::Loaded(alice_ws) = reloaded_alice else {
        panic!("expected alice's saved workspace on disk");
    };
    assert_eq!(alice_ws.revision, alice_s1_rev);
    assert_eq!(alice_ws.layout.views.len(), alice_s1_views);

    // 3. Connect alice on server-2 (same name, other server!): must get a DIFFERENT file from
    //    alice on server-1, and save bob's pending edit first.
    state.dispatch(
        Action::AddModule {
            kind: "chart".to_owned(),
        },
        std::time::Instant::now(),
    );
    let bob_rev = state.workspace.revision;
    assert!(state.apply_gateway_event(GatewayEvent::Connected {
        server: "http://127.0.0.1:7602".to_owned(),
        user: "alice".to_owned(),
        accounts: acc.clone(),
    }));
    let alice_s2_path = state.workspace_file.as_ref().unwrap().path().to_path_buf();
    assert_ne!(alice_s2_path, alice_s1_path);
    assert_ne!(alice_s2_path, bob_s1_path);
    assert_eq!(state.workspace.layout.views.len(), 5);

    let (_, reloaded_bob) = WorkspaceFile::load(&bob_s1_path).unwrap();
    let tickbrew_client_core::WorkspaceLoad::Loaded(bob_ws) = reloaded_bob else {
        panic!("expected bob's saved workspace on disk");
    };
    assert_eq!(bob_ws.revision, bob_rev);

    // 4. If the old workspace cannot be saved on switch (external conflict on disk), say so in UI.
    state.save_workspace_now();
    let mut external = state.workspace.clone();
    external
        .apply(&[WorkspaceOp::AddView {
            view: View {
                id: "v-ext-conflict".to_owned(),
                kind: "chart".to_owned(),
                link_group: None,
                settings: None,
                extra: BTreeMap::new(),
            },
            window: "w-main".to_owned(),
            path: vec![0, 0],
        }])
        .unwrap();
    WorkspaceFile::load(&alice_s2_path)
        .unwrap()
        .0
        .save(&external)
        .unwrap();

    state.dispatch(
        Action::AddModule {
            kind: "orders".to_owned(),
        },
        std::time::Instant::now(),
    );
    assert!(state.apply_gateway_event(GatewayEvent::Connected {
        server: "http://127.0.0.1:7601".to_owned(),
        user: "alice".to_owned(),
        accounts: acc,
    }));
    assert!(
        state
            .previous_workspace_notice
            .as_deref()
            .is_some_and(|m| m.contains("Previous workspace could not be saved")),
        "expected failure notice when old workspace cannot be saved, got {:?}",
        state.previous_workspace_notice
    );
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();
    assert_shows(&harness, "Previous workspace could not be saved");
}

#[test]
fn item11_idle_and_flash_frames_do_not_rebuild_rows_instruments_or_search() {
    let mut harness = build_harness(TickBrewApp::with_state(sample_live_state()));
    harness.run();

    // First frame builds positions (active tab) and instruments index (watchlist).
    let after_first = harness.state().view_build_counts();
    assert_eq!(after_first.positions, 1);
    assert_eq!(after_first.instruments, 1);
    assert_eq!(after_first.orders, 0);
    assert_eq!(after_first.search, 0);

    // Trigger a quote tick (causes flash repaints) and run several idle frames:
    // neither positions nor instruments index may rebuild when their Arc did not change.
    let eur = sim_instrument("EURUSD");
    let mut q_store = QuoteStore::new(&format!("{eur}/quotes"));
    q_store.apply(WatchEvent::Message(json!({
        "type": "quote",
        "path": eur,
        "bid": "1.08515",
        "ask": "1.08535",
        "ts_event": T0 + 2 * SEC
    })));
    harness
        .state_mut()
        .state_mut()
        .live_data
        .quotes
        .insert(eur, q_store.view());
    harness.run_steps(6);

    let after_idle_and_flash = harness.state().view_build_counts();
    assert_eq!(after_idle_and_flash.positions, 1);
    assert_eq!(after_idle_and_flash.instruments, 1);

    // Toggling Closed filter rebuilds positions once, then stays cached over idle frames.
    harness.get_by_label("Closed").click();
    harness.run();
    harness.run_steps(5);
    assert_eq!(harness.state().view_build_counts().positions, 2);

    // Switch to Orders tab: builds once, stays at 1 over idle frames; changing filter rebuilds once.
    harness.get_by_label("Orders").click();
    harness.run();
    harness.run_steps(5);
    assert_eq!(harness.state().view_build_counts().orders, 1);

    harness.get_by_label("All").click();
    harness.run();
    harness.run_steps(5);
    assert_eq!(harness.state().view_build_counts().orders, 2);

    // Open Symbol Search: builds once, stays at 1 over idle frames; changing query rebuilds once.
    let sym_btn = harness
        .query_all_by_role(egui::Role::Button)
        .find(|n| {
            n.accesskit_node()
                .label()
                .is_some_and(|l| l.starts_with("Active symbol"))
        })
        .expect("Active symbol button");
    sym_btn.click();
    harness.run();
    harness.run_steps(5);
    assert_eq!(harness.state().view_build_counts().search, 1);

    harness
        .state_mut()
        .state_mut()
        .symbol_search
        .as_mut()
        .unwrap()
        .query = "eur".to_owned();
    harness.run();
    harness.run_steps(5);
    assert_eq!(harness.state().view_build_counts().search, 2);
}

fn drag_tab_to_pane_point(
    harness: &mut Harness<'_, TickBrewApp>,
    tab_label: &str,
    pane_center: Pos2,
    target: Pos2,
) {
    let from = harness.get_by_label(tab_label).rect().center();
    harness.hover_at(from);
    harness.step();
    harness.drag_at(from);
    harness.step();
    // Move into the pane body first so we do not hover another tab header mid-drag.
    harness.hover_at(pane_center);
    harness.step();
    harness.hover_at(target);
    harness.step();
    harness.drop_at(target);
    harness.run();
}

#[test]
fn review1_drag_sibling_in_stack_keeps_other_siblings_with_target_and_order() {
    #[derive(Clone, Copy)]
    enum Edge {
        Left,
        Right,
        Top,
        Bottom,
    }

    let run_case = |tab_kinds: &[(&str, &str)], drag_idx: usize, target_idx: usize, edge: Edge| {
        let dir = TempDir::new().unwrap();
        let mut state =
            AppState::from_workspace_file(dir.path().join("stack.json"), connected_config(None));
        let ids: Vec<String> = tab_kinds
            .iter()
            .map(|(kind, _)| {
                state
                    .workspace
                    .layout
                    .views
                    .iter()
                    .find(|v| v.kind == *kind)
                    .unwrap()
                    .id
                    .clone()
            })
            .collect();
        // Close any unused default views so only `tab_kinds` remain in one root tab stack.
        let extra_ids: Vec<String> = state
            .workspace
            .layout
            .views
            .iter()
            .filter(|v| !ids.contains(&v.id))
            .map(|v| v.id.clone())
            .collect();
        for id in extra_ids {
            state.dispatch(
                Action::CloseModule { view_id: id },
                std::time::Instant::now(),
            );
        }
        let window_id = state.workspace.layout.windows[0].id.clone();
        state
            .workspace
            .apply(&[WorkspaceOp::Arrange {
                window: window_id,
                arrangement: ArrangementNode::Tabs {
                    weight: None,
                    tabs: ids.clone(),
                    extra: BTreeMap::new(),
                },
            }])
            .unwrap();

        let mut harness = build_harness(TickBrewApp::with_state(state));
        harness.run();

        let (drag_label, target_label) = (tab_kinds[drag_idx].1, tab_kinds[target_idx].1);
        harness.get_by_label(target_label).click();
        harness.run();

        let rect = find_pane_rect(harness.state(), &ids[target_idx]);
        let target_pos = match edge {
            Edge::Left => Pos2::new(rect.left() + rect.width() * 0.15, rect.center().y),
            Edge::Right => Pos2::new(rect.right() - rect.width() * 0.15, rect.center().y),
            Edge::Top => Pos2::new(rect.center().x, rect.top() + rect.height() * 0.15),
            Edge::Bottom => Pos2::new(rect.center().x, rect.bottom() - rect.height() * 0.15),
        };
        drag_tab_to_pane_point(&mut harness, drag_label, rect.center(), target_pos);

        let doc = harness.state().state().workspace.layout.windows[0]
            .arrangement
            .clone();
        let expected_axis = match edge {
            Edge::Left | Edge::Right => SplitAxis::Horizontal,
            Edge::Top | Edge::Bottom => SplitAxis::Vertical,
        };
        let dragged_id = ids[drag_idx].clone();
        let remaining_in_order: Vec<String> = ids
            .iter()
            .filter(|id| **id != dragged_id)
            .cloned()
            .collect();
        let (expected_first, expected_second) = match edge {
            Edge::Left | Edge::Top => (vec![dragged_id], remaining_in_order),
            Edge::Right | Edge::Bottom => (remaining_in_order, vec![dragged_id]),
        };

        let ArrangementNode::Split {
            split, children, ..
        } = &doc
        else {
            panic!("expected root Split after edge drop, got {doc:#?}");
        };
        assert_eq!(*split, expected_axis, "wrong split axis: {doc:#?}");
        assert_eq!(children.len(), 2, "expected 2 split children: {doc:#?}");
        let (ArrangementNode::Tabs { tabs: first, .. }, ArrangementNode::Tabs { tabs: second, .. }) =
            (&children[0], &children[1])
        else {
            panic!("expected Tabs children: {doc:#?}");
        };
        assert_eq!(
            first, &expected_first,
            "drag {drag_label} onto {target_label}: wrong first stack in {doc:#?}"
        );
        assert_eq!(
            second, &expected_second,
            "drag {drag_label} onto {target_label}: wrong second stack in {doc:#?}"
        );

        harness.step();
        assert_eq!(
            tree_to_arrangement(harness.state().tree()),
            doc,
            "tree_to_arrangement(tree) must equal document after another frame"
        );
    };

    // Stack of four [A, B, C, D]: drop D onto B's left and top edge -> [D] | [A, B, C].
    let four = [
        ("chart", "Chart"),
        ("watchlist", "Watchlist"),
        ("positions", "Positions"),
        ("orders", "Orders"),
    ];
    for edge in [Edge::Left, Edge::Right, Edge::Top, Edge::Bottom] {
        run_case(&four, 3, 1, edge);
    }

    // Stack of three [A, B, C]: drop C on B and B on C on all four edges.
    let three = [
        ("chart", "Chart"),
        ("watchlist", "Watchlist"),
        ("positions", "Positions"),
    ];
    for edge in [Edge::Left, Edge::Right, Edge::Top, Edge::Bottom] {
        run_case(&three, 2, 1, edge); // C on B
        run_case(&three, 1, 2, edge); // B on C
    }
}

#[test]
fn review2_connected_reports_save_blocked_conflict_and_save_error_but_not_newer_schema() {
    use tickbrew_client::{gateway::GatewayEvent, state::AccountOption};

    let dir = TempDir::new().unwrap();
    let mut state = AppState::new(CliConfig::default());
    state.workspace_base_dir = Some(dir.path().to_path_buf());
    let acc = vec![AccountOption {
        path: SIM.to_owned(),
        title: "SIM-001".to_owned(),
        broker: Some("TickBrew".to_owned()),
        environment: Some("sim".to_owned()),
        currency: Some("USD".to_owned()),
    }];

    // 1. Conflict with save_blocked already set before switching user.
    assert!(state.apply_gateway_event(GatewayEvent::Connected {
        server: "http://127.0.0.1:7601".to_owned(),
        user: "alice".to_owned(),
        accounts: acc.clone(),
    }));
    let alice_path = state.workspace_file.as_ref().unwrap().path().to_path_buf();
    state.save_workspace_now();
    let mut external = state.workspace.clone();
    external
        .apply(&[WorkspaceOp::AddView {
            view: View {
                id: "v-ext".to_owned(),
                kind: "chart".to_owned(),
                link_group: None,
                settings: None,
                extra: BTreeMap::new(),
            },
            window: "w-main".to_owned(),
            path: vec![0, 0],
        }])
        .unwrap();
    WorkspaceFile::load(&alice_path)
        .unwrap()
        .0
        .save(&external)
        .unwrap();
    state.dispatch(
        Action::AddModule {
            kind: "orders".to_owned(),
        },
        std::time::Instant::now(),
    );
    state.save_workspace_now();
    assert!(matches!(
        state.workspace_status,
        WorkspaceStatus::Conflict(_)
    ));
    assert!(state.save_blocked);

    assert!(state.apply_gateway_event(GatewayEvent::Connected {
        server: "http://127.0.0.1:7601".to_owned(),
        user: "bob".to_owned(),
        accounts: acc.clone(),
    }));
    assert!(
        state
            .previous_workspace_notice
            .as_deref()
            .is_some_and(|m| m.contains("Previous workspace could not be saved")),
        "expected notice when replacing save_blocked Conflict, got {:?}",
        state.previous_workspace_notice
    );

    // 2. SaveError with save_blocked already set before switching user.
    state.workspace_status = WorkspaceStatus::SaveError("disk full".to_owned());
    state.save_blocked = true;
    assert!(state.apply_gateway_event(GatewayEvent::Connected {
        server: "http://127.0.0.1:7601".to_owned(),
        user: "carol".to_owned(),
        accounts: acc.clone(),
    }));
    assert!(
        state.previous_workspace_notice.as_deref().is_some_and(|m| m
            .contains("Previous workspace could not be saved")
            && m.contains("disk full")),
        "expected notice when replacing save_blocked SaveError, got {:?}",
        state.previous_workspace_notice
    );

    // 3. Read-only newer schema document (nothing could be edited): needs no notice.
    let dave_path = dir
        .path()
        .join("tickbrew")
        .join("workspaces")
        .join("http%3A%2F%2F127.0.0.1%3A7601")
        .join("dave")
        .join("main.json");
    std::fs::create_dir_all(dave_path.parent().unwrap()).unwrap();
    std::fs::write(&dave_path, r#"{"schema": 99, "layout": "future"}"#).unwrap();
    assert!(state.apply_gateway_event(GatewayEvent::Connected {
        server: "http://127.0.0.1:7601".to_owned(),
        user: "dave".to_owned(),
        accounts: acc.clone(),
    }));
    assert!(matches!(
        state.workspace_status,
        WorkspaceStatus::ReadOnlyNewerSchema { schema: 99, .. }
    ));
    assert!(state.save_blocked);
    assert!(state.apply_gateway_event(GatewayEvent::Connected {
        server: "http://127.0.0.1:7601".to_owned(),
        user: "eve".to_owned(),
        accounts: acc,
    }));
    assert_eq!(
        state.previous_workspace_notice, None,
        "read-only newer-schema document must produce no unsaved notice"
    );
}

#[test]
fn review3_watchlist_add_and_remove_noop_without_settings_and_current_instruments() {
    use tickbrew_client::state::ConnectionState;

    let mut state = sample_live_state();
    let wl_id = state
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "watchlist")
        .unwrap()
        .id
        .clone();
    assert_eq!(
        state
            .workspace
            .layout
            .views
            .iter()
            .find(|v| v.id == wl_id)
            .unwrap()
            .settings,
        None
    );

    // 1. Disconnected with settings absent: both actions do nothing.
    state.connection = ConnectionState::Disconnected;
    let rev_before = state.workspace.revision;
    state.dispatch(
        Action::WatchlistAddSymbol {
            view_id: wl_id.clone(),
            symbol_key: "cfd/EURUSD".to_owned(),
        },
        std::time::Instant::now(),
    );
    state.dispatch(
        Action::WatchlistRemoveSymbol {
            view_id: wl_id.clone(),
            symbol_key: "cfd/EURUSD".to_owned(),
        },
        std::time::Instant::now(),
    );
    assert_eq!(state.workspace.revision, rev_before);
    assert_eq!(
        state
            .workspace
            .layout
            .views
            .iter()
            .find(|v| v.id == wl_id)
            .unwrap()
            .settings,
        None,
        "disconnected watchlist action must not save an empty symbols list"
    );

    // 2. Connected, instruments still Loading with settings absent: both actions do nothing.
    state.connection = ConnectionState::Connected {
        server: DEFAULT_SERVER.to_owned(),
        user: "alice".to_owned(),
    };
    state.live_data.account_view = Some(AccountStore::new(SIM).view());
    state.dispatch(
        Action::WatchlistAddSymbol {
            view_id: wl_id.clone(),
            symbol_key: "cfd/EURUSD".to_owned(),
        },
        std::time::Instant::now(),
    );
    state.dispatch(
        Action::WatchlistRemoveSymbol {
            view_id: wl_id.clone(),
            symbol_key: "cfd/EURUSD".to_owned(),
        },
        std::time::Instant::now(),
    );
    assert_eq!(state.workspace.revision, rev_before);
    assert_eq!(
        state
            .workspace
            .layout
            .views
            .iter()
            .find(|v| v.id == wl_id)
            .unwrap()
            .settings,
        None,
        "loading instruments must not cause watchlist action to save an empty symbols list"
    );

    // 3. With settings.symbols present, both work even when disconnected or Loading.
    state
        .workspace
        .apply(&[WorkspaceOp::SetView {
            id: wl_id.clone(),
            settings: Some(json!({ "symbols": ["cfd/EURUSD"] })),
            link_group: None,
        }])
        .unwrap();
    state.connection = ConnectionState::Disconnected;
    state.dispatch(
        Action::WatchlistAddSymbol {
            view_id: wl_id.clone(),
            symbol_key: "cfd/GBPUSD".to_owned(),
        },
        std::time::Instant::now(),
    );
    assert_eq!(
        state
            .workspace
            .layout
            .views
            .iter()
            .find(|v| v.id == wl_id)
            .unwrap()
            .settings
            .as_ref()
            .unwrap()["symbols"],
        json!(["cfd/EURUSD", "cfd/GBPUSD"])
    );
    state.dispatch(
        Action::WatchlistRemoveSymbol {
            view_id: wl_id.clone(),
            symbol_key: "cfd/EURUSD".to_owned(),
        },
        std::time::Instant::now(),
    );
    assert_eq!(
        state
            .workspace
            .layout
            .views
            .iter()
            .find(|v| v.id == wl_id)
            .unwrap()
            .settings
            .as_ref()
            .unwrap()["symbols"],
        json!(["cfd/GBPUSD"])
    );
}

#[test]
fn review4_chart_pending_rebind_shows_fault_banner_with_tooltip_and_recovers() {
    use tickbrew_client::rules::stream_banner;
    use tickbrew_client_core::{ApiError, StreamStatus};

    let acc2 = "adapter:/cTrader/Fusion%20Markets/demo/49906084";
    let mut state = sample_live_state();
    bind_group(&mut state, "EURUSD");
    let cid = chart_id(&state);

    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();
    harness
        .state_mut()
        .dispatch(Action::SelectAccount(acc2.to_owned()));
    harness.run();

    // Helper: set acc2's account_view with all other streams Current (empty) and given instruments status.
    let make_acc2_view = |status: StreamStatus| {
        let mut store = AccountStore::new(acc2);
        store.apply(
            AccountStream::Positions,
            WatchEvent::Message(json!({"type": "snapshot", "positions": []})),
        );
        store.apply(
            AccountStream::Orders,
            WatchEvent::Message(json!({"type": "snapshot", "orders": []})),
        );
        store.apply(
            AccountStream::ExternalOrders,
            WatchEvent::Message(json!({"type": "snapshot", "external_orders": []})),
        );
        let mut view = store.view();
        view.instruments.status = status;
        view
    };

    // While Loading, chart says "Loading...".
    harness.state_mut().state_mut().live_data.account_view =
        Some(make_acc2_view(StreamStatus::Loading));
    harness.run();
    assert_shows(&harness, "Loading...");

    let faults = [
        StreamStatus::Forbidden,
        StreamStatus::Removed,
        StreamStatus::Failed {
            cause: ClientError::Decode("bad instruments payload".into()),
        },
        StreamStatus::NotAvailable {
            cause: ClientError::NotFound(ApiError {
                code: "not_found".into(),
                message: "instruments absent".into(),
            }),
        },
        StreamStatus::LinkLost {
            cause: ClientError::ServerClosed,
        },
    ];

    for status in faults {
        let expected = stream_banner(&status).expect("fault must have stream_banner");
        harness.state_mut().state_mut().live_data.account_view =
            Some(make_acc2_view(status.clone()));
        harness.run();

        // Chart pane must NOT say "Loading...", and must show banner text.
        assert_hides(&harness, "Loading...");
        let chart_rect = find_pane_rect(harness.state(), &cid);
        let chart_labels: Vec<String> = harness
            .query_all_by_role(egui::Role::Label)
            .filter(|n| chart_rect.intersects(n.rect()))
            .filter_map(|n| {
                let ak = n.accesskit_node();
                ak.label().or_else(|| ak.value())
            })
            .collect();
        assert!(
            chart_labels.iter().any(|l| l == expected.text.as_ref()),
            "chart must show {:?} for {status:?}; got {chart_labels:?}",
            expected.text
        );
        assert!(
            !chart_labels.iter().any(|l| l.contains("Loading")),
            "chart must not show Loading for {status:?}; got {chart_labels:?}"
        );

        // Hovering the chart shows the banner tooltip.
        harness.hover_at(chart_rect.center());
        harness.run();
        assert_shows(&harness, &expected.tooltip);

        // Move pointer away so next fault starts clean.
        harness.hover_at(Pos2::ZERO);
        harness.run();

        // Pending rebind stays intact across faults.
        assert!(
            harness.state().state().is_pending_account_rebind(),
            "pending rebind must stay intact for {status:?}"
        );
    }

    // When instruments recover to Current, the pending rebind still binds the chart.
    let mut store2 = AccountStore::new(acc2);
    let inst2: Instruments = serde_json::from_value(json!({
        "instruments": [{
            "path": format!("{acc2}/instruments/cfd/EURUSD"),
            "symbol": "EURUSD", "kind": "cfd",
            "quote_currency": "EUR", "price_precision": 5,
            "tick_size": "0.00001", "size_increment": "1"
        }]
    }))
    .unwrap();
    store2.apply_instruments(Ok(inst2));
    harness.state_mut().state_mut().live_data.account_view = Some(store2.view());
    harness.run();

    assert!(!harness.state().state().is_pending_account_rebind());
    assert_eq!(
        harness
            .state()
            .state()
            .workspace
            .live
            .bindings
            .get("A")
            .map(String::as_str),
        Some(format!("{acc2}/instruments/cfd/EURUSD").as_str())
    );
}

#[test]
fn review6_dot_and_dotdot_users_encode_dots_and_do_not_collide_with_default() {
    use tickbrew_client::gateway::GatewayEvent;

    let dir = TempDir::new().unwrap();
    let mut paths = std::collections::BTreeMap::new();
    for user in ["default", ".", "..", "%2E", "%2E%2E"] {
        let mut state = AppState::new(CliConfig::default());
        state.workspace_base_dir = Some(dir.path().to_path_buf());
        state.apply_gateway_event(GatewayEvent::Connected {
            server: "http://127.0.0.1:7600".to_owned(),
            user: user.to_owned(),
            accounts: Vec::new(),
        });
        let path = state.workspace_file.as_ref().unwrap().path().to_path_buf();
        paths.insert(user, path);
    }

    assert!(
        paths["."].ends_with("tickbrew/workspaces/http%3A%2F%2F127.0.0.1%3A7600/%2E/main.json"),
        "expected %2E segment, got {}",
        paths["."].display()
    );
    assert!(
        paths[".."].ends_with("tickbrew/workspaces/http%3A%2F%2F127.0.0.1%3A7600/%2E%2E/main.json"),
        "expected %2E%2E segment, got {}",
        paths[".."].display()
    );
    assert!(
        paths["default"]
            .ends_with("tickbrew/workspaces/http%3A%2F%2F127.0.0.1%3A7600/default/main.json"),
        "expected default segment, got {}",
        paths["default"].display()
    );
    let unique: std::collections::BTreeSet<&std::path::PathBuf> = paths.values().collect();
    assert_eq!(
        unique.len(),
        paths.len(),
        "every user name must map to a distinct workspace file: {paths:#?}"
    );
}

#[test]
fn set_interval_updates_every_chart_preserves_other_bars_fields_and_survives_restart() {
    let dir = TempDir::new().unwrap();
    let ws_path = dir.path().join("main.json");

    let mut ws = Workspace::first("alice", "main");
    let chart1_id = ws
        .layout
        .views
        .iter()
        .find(|v| v.kind == "chart")
        .unwrap()
        .id
        .clone();
    let chart2_id = ws.new_view_id();
    ws.apply(&[
        WorkspaceOp::SetView {
            id: chart1_id.clone(),
            settings: Some(json!({
                "bars": { "type": "time", "size": "1m", "source": "bid", "custom_flag": true },
                "keep_me": "yes"
            })),
            link_group: None,
        },
        WorkspaceOp::AddView {
            view: View {
                id: chart2_id.clone(),
                kind: "chart".to_owned(),
                link_group: Some("A".to_owned()),
                settings: Some(json!({
                    "bars": { "type": "time", "size": "1m", "precision": 5 }
                })),
                extra: BTreeMap::new(),
            },
            window: "w-main".to_owned(),
            path: vec![0, 0],
        },
    ])
    .unwrap();
    let mut wf = WorkspaceFile::load(&ws_path).unwrap().0;
    wf.save(&ws).unwrap();

    let mut state = AppState::from_workspace_file(ws_path.clone(), connected_config(None));
    // Focus the second chart so active_view_id points to chart2, not chart1.
    state.dispatch(
        Action::FocusView {
            view_id: chart2_id.clone(),
        },
        std::time::Instant::now(),
    );
    state.dispatch(
        Action::SetInterval {
            interval: "15m".to_owned(),
        },
        std::time::Instant::now(),
    );
    state.save_workspace_now();

    let chart1 = state
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.id == chart1_id)
        .unwrap();
    let chart2 = state
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.id == chart2_id)
        .unwrap();

    assert_eq!(
        chart1.settings.as_ref().unwrap(),
        &json!({
            "bars": { "type": "time", "size": "15m", "source": "bid", "custom_flag": true },
            "keep_me": "yes"
        })
    );
    assert_eq!(
        chart2.settings.as_ref().unwrap(),
        &json!({
            "bars": { "type": "time", "size": "15m", "precision": 5 }
        })
    );

    let reopened = AppState::from_workspace_file(ws_path, connected_config(None));
    assert_eq!(reopened.interval, "15m");
}

#[cfg(unix)]
#[test]
fn unmovable_corrupt_workspace_keeps_blocking_saves() {
    use std::os::unix::fs::PermissionsExt;

    let dir = TempDir::new().unwrap();
    let ro_dir = dir.path().join("readonly");
    std::fs::create_dir(&ro_dir).unwrap();
    let corrupt_path = ro_dir.join("main.json");
    std::fs::write(&corrupt_path, "{ broken").unwrap();
    std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o500)).unwrap();

    let state = AppState::from_workspace_file(corrupt_path.clone(), connected_config(None));
    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();

    assert!(harness.state().state().save_blocked);
    assert!(harness.state().state().workspace_file.is_none());
    assert!(matches!(
        harness.state().state().workspace_status,
        WorkspaceStatus::SaveError(_)
    ));

    harness.state_mut().dispatch(Action::AddModule {
        kind: "orders".to_owned(),
    });
    harness.state_mut().state_mut().save_workspace_now();
    harness.state_mut().state_mut().save_on_exit();
    assert_eq!(std::fs::read_to_string(&corrupt_path).unwrap(), "{ broken");

    std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
}

/// A workspace whose saving is blocked (a conflict on disk, a file that could not be read) takes no change: nothing
/// that would be kept in memory only.
#[test]
fn a_workspace_that_cannot_be_saved_takes_no_change() {
    let dir = TempDir::new().unwrap();
    let mut state =
        AppState::from_workspace_file(dir.path().join("main.json"), connected_config(None));
    state.save_blocked = true;
    let before = state.workspace.clone();

    let mut app = TickBrewApp::with_state(state);
    app.dispatch(Action::AddModule {
        kind: "chart".to_owned(),
    });

    assert!(app.state().is_read_only());
    assert_eq!(app.state().workspace, before);
}

#[test]
fn a_read_only_workspace_keeps_its_interval() {
    let dir = TempDir::new().unwrap();
    let mut state =
        AppState::from_workspace_file(dir.path().join("main.json"), connected_config(None));
    state.save_blocked = true;
    let before = state.interval.clone();

    let mut app = TickBrewApp::with_state(state);
    app.dispatch(Action::SetInterval {
        interval: "1h".to_owned(),
    });

    assert_eq!(app.state().interval, before);
}

/// A workspace that cannot be saved takes no edit, but the views still follow the account that is shown: its new name,
/// or the account a person selects.
#[test]
fn a_workspace_that_cannot_be_saved_still_follows_the_account() {
    let dir = TempDir::new().unwrap();
    let mut state = sample_live_state();
    state.load_workspace_file(dir.path().join("main.json"), "alice");
    bind_group(&mut state, "EURUSD");
    state.save_blocked = true;
    let status = state.workspace_status.clone();

    let renamed = "adapter:/sim/TickBrew/sim/SIM-007";
    state.follow_account_rename(SIM, renamed, std::time::Instant::now());
    assert_eq!(
        state.workspace.live.bindings.get("A"),
        Some(&format!("{renamed}/instruments/cfd/EURUSD"))
    );

    let other = "adapter:/cTrader/Fusion%20Markets/demo/49906084";
    state.dispatch(
        Action::SelectAccount(other.to_owned()),
        std::time::Instant::now(),
    );
    let mut store = AccountStore::new(other);
    let instruments: Instruments = serde_json::from_value(json!({
        "instruments": [{
            "path": format!("{other}/instruments/cfd/EURUSD"),
            "symbol": "EURUSD", "kind": "cfd",
            "quote_currency": "EUR", "price_precision": 5,
            "tick_size": "0.00001", "size_increment": "1"
        }]
    }))
    .unwrap();
    store.apply_instruments(Ok(instruments));
    state.live_data.account_view = Some(store.view());
    state.apply_pending_rebind_if_ready(std::time::Instant::now());
    assert_eq!(
        state.workspace.live.bindings.get("A"),
        Some(&format!("{other}/instruments/cfd/EURUSD"))
    );
    // Only in memory.
    assert_eq!(state.workspace_status, status);
}

#[test]
fn focus_view_brings_its_tab_to_the_front() {
    let state = AppState::new(CliConfig::default());
    let orders_id = state
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "orders")
        .unwrap()
        .id
        .clone();
    let positions_id = state
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "positions")
        .unwrap()
        .id
        .clone();

    let mut app = TickBrewApp::with_state(state);
    assert_eq!(
        tickbrew_client::layout::capture_active_views(app.tree()).get(&orders_id),
        Some(&positions_id)
    );

    app.dispatch(Action::FocusView {
        view_id: orders_id.clone(),
    });

    assert_eq!(
        app.state().active_view_id.as_deref(),
        Some(orders_id.as_str())
    );
    assert_eq!(
        tickbrew_client::layout::capture_active_views(app.tree()).get(&orders_id),
        Some(&orders_id),
        "Action::FocusView must activate the view's tab in the tile tree"
    );
    assert!(app.state().active_tabs.contains(&orders_id));
}

#[test]
fn clicking_a_tab_keeps_state_and_tiles_in_sync() {
    let mut state = AppState::new(CliConfig::default());
    state.show_connect_form = false;
    let positions_id = state
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "positions")
        .unwrap()
        .id
        .clone();
    let orders_id = state
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "orders")
        .unwrap()
        .id
        .clone();
    let account_id = state
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == "account")
        .unwrap()
        .id
        .clone();

    let mut harness = build_harness(TickBrewApp::with_state(state));
    harness.run();
    assert_eq!(
        harness.state().state().active_tabs,
        tickbrew_client::layout::active_tabs_from_tree(harness.state().tree())
    );
    assert!(harness.state().state().active_tabs.contains(&positions_id));

    for (label, expected_id) in [
        ("Orders", &orders_id),
        ("Account", &account_id),
        ("Positions", &positions_id),
    ] {
        harness.get_by_label(label).click();
        harness.run();
        assert_eq!(
            harness.state().state().active_view_id.as_deref(),
            Some(expected_id.as_str())
        );
        assert!(harness.state().state().active_tabs.contains(expected_id));
        assert_eq!(
            harness.state().state().active_tabs,
            tickbrew_client::layout::active_tabs_from_tree(harness.state().tree()),
            "state.active_tabs and egui_tiles must agree after clicking {label}"
        );
    }
}
