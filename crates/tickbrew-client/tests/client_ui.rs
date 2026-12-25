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
    config::{CliConfig, DEFAULT_SERVER, parse_args, workspace_path_for_user},
    gateway::connect_and_discover,
    layout::{arrangement_to_tree, format_weight, stabilize_weights, tree_to_arrangement},
    state::{Action, AppState, WorkspaceStatus},
    theme::{Theme, ThemeMode},
};
use tickbrew_client_core::{
    ArrangementNode, Client, ClientError, HttpReply, MessageStream, SplitAxis, Target, Transport,
    View, Workspace, WorkspaceFile, WorkspaceOp,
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

    // Case 2: corrupt file moved aside -> status bar mentions moved aside and never overwrites.
    let corrupt_path = dir.path().join("corrupt.json");
    std::fs::write(&corrupt_path, "{ not valid json").unwrap();

    let state2 = AppState::from_workspace_file(corrupt_path.clone(), connected_config(None));
    let mut harness2 = build_harness(TickBrewApp::with_state(state2));
    harness2.run();

    assert!(matches!(
        harness2.state().state().workspace_status,
        WorkspaceStatus::MovedAside { .. }
    ));
    assert!(!corrupt_path.exists());
    harness2.state_mut().state_mut().save_on_exit();
    assert!(
        !corrupt_path.exists(),
        "moved-aside workspace must not silently overwrite the original path"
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

    // Platform config path rules
    let path = workspace_path_for_user(
        "alice",
        env_map(&[("XDG_CONFIG_HOME", "/home/alice/.xdg-cfg")]),
    )
    .expect("workspace path should resolve");
    assert!(
        path.ends_with("tickbrew/workspaces/alice/main.json"),
        "unexpected workspace path: {}",
        path.display()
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
