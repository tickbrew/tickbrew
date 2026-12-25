use std::collections::{BTreeMap, HashSet};

use serde_json::{Value, json};
use tickbrew_client_core::{
    ArrangementNode, LinkGroup, SplitAxis, View, ViewLive, VisibleRange, WORKSPACE_SCHEMA, Window,
    Workspace, WorkspaceError, WorkspaceFile, WorkspaceFileError, WorkspaceLoad, WorkspaceOp,
};

const CONTRACT_EXAMPLE: &str = r##"{
  "path": "workspaces:/alice/main",
  "schema": 1,
  "revision": 42,
  "layout": {
    "windows": [
      {"id": "w-main", "arrangement":
        {"split": "horizontal", "children": [
          {"weight": "0.7", "tabs": ["v-01"]},
          {"split": "vertical", "weight": "0.3", "children": [
            {"weight": "0.5", "tabs": ["v-02"]},
            {"weight": "0.5", "tabs": ["v-03", "v-04"]}]}]}}
    ],
    "views": [
      {"id": "v-01", "kind": "chart", "link_group": "A", "settings": {"bars": {"type": "range", "size": "10"}}},
      {"id": "v-02", "kind": "chart", "link_group": "A", "settings": {"bars": {"type": "time", "size": "1m"}}},
      {"id": "v-03", "kind": "orders"},
      {"id": "v-04", "kind": "positions"}
    ],
    "link_groups": [{"id": "A", "color": "#3b82f6"}]
  },
  "live": {
    "bindings": {"A": "adapter:/cTrader/Fusion%20Markets/demo/10161651/instruments/cfd/EURUSD"},
    "views": {"v-01": {"visible_range": {"from": 1765000000000000000, "to": 1765003600000000000}}},
    "privacy": {"masked": ["account_number", "currency_pnl"]}
  }
}"##;

const EURUSD: &str = "adapter:/cTrader/Fusion%20Markets/demo/10161651/instruments/cfd/EURUSD";
const BTCUSD: &str = "adapter:/sim/TickBrew/sim/SIM-001/instruments/cfd/BTC%2FUSD";

fn example_workspace() -> Workspace {
    Workspace::from_json_str(CONTRACT_EXAMPLE).expect("contract example must load")
}

fn plain_view(id: &str, kind: &str) -> View {
    View {
        id: id.into(),
        kind: kind.into(),
        link_group: None,
        settings: None,
        extra: BTreeMap::new(),
    }
}

#[test]
fn contract_example_round_trips_equal_as_json() {
    let original: Value = serde_json::from_str(CONTRACT_EXAMPLE).unwrap();
    let doc = Workspace::from_json_str(CONTRACT_EXAMPLE).unwrap();
    assert_eq!(doc.schema, WORKSPACE_SCHEMA);
    assert_eq!(doc.revision, 42);
    let encoded = serde_json::to_value(&doc).unwrap();
    assert_eq!(encoded, original);
}

#[test]
fn unknown_fields_kinds_and_masked_classes_round_trip_unchanged() {
    let raw = json!({
      "path": "workspaces:/alice/main",
      "schema": 1,
      "revision": 7,
      "future_root": {"enabled": true},
      "layout": {
        "future_layout": [1, 2, 3],
        "windows": [
          {
            "id": "w-main",
            "future_window": "monitor-1",
            "arrangement": {
              "split": "horizontal",
              "future_split": "keep-me",
              "children": [
                {
                  "weight": "0.6",
                  "tabs": ["v-01"],
                  "future_tabs": 99
                },
                {
                  "weight": "0.4",
                  "tabs": ["v-02"]
                }
              ]
            }
          }
        ],
        "views": [
          {
            "id": "v-01",
            "kind": "chart",
            "link_group": "A",
            "settings": {"bars": {"type": "range", "size": "10", "future_setting": "x"}},
            "future_view": "preserved"
          },
          {
            "id": "v-02",
            "kind": "future_scanner",
            "future_kind_meta": {"a": 1}
          }
        ],
        "link_groups": [
          {"id": "A", "color": "#3b82f6", "future_group": "blue"}
        ]
      },
      "live": {
        "future_live": "ok",
        "bindings": {"A": EURUSD},
        "views": {
          "v-01": {
            "visible_range": {
              "from": 1765000000000000000_u64,
              "to": 1765003600000000000_u64,
              "future_range": "ns"
            },
            "future_view_live": {"zoom": "2"}
          }
        },
        "privacy": {
          "masked": ["account_number", "future_secret_class"],
          "future_privacy": true
        }
      }
    });

    let doc: Workspace = serde_json::from_value(raw.clone()).unwrap();
    doc.validate().unwrap();
    assert_eq!(serde_json::to_value(&doc).unwrap(), raw);

    // Numeric float weight must be rejected (no f64 in the document).
    let float_weight = json!({
      "path": "workspaces:/alice/main",
      "schema": 1,
      "revision": 1,
      "layout": {
        "windows": [{
          "id": "w-main",
          "arrangement": {
            "split": "horizontal",
            "children": [
              {"weight": 0.5, "tabs": ["v-01"]},
              {"weight": "0.5", "tabs": ["v-02"]}
            ]
          }
        }],
        "views": [
          {"id": "v-01", "kind": "chart"},
          {"id": "v-02", "kind": "orders"}
        ],
        "link_groups": []
      },
      "live": {"bindings": {}, "views": {}, "privacy": {"masked": []}}
    });
    assert!(serde_json::from_value::<Workspace>(float_weight).is_err());
}

#[test]
fn first_arrangement_matches_spec() {
    let doc = Workspace::first("alice", "my setup");
    doc.validate().unwrap();

    assert_eq!(doc.path, "workspaces:/alice/my%20setup");
    assert_eq!(doc.schema, WORKSPACE_SCHEMA);
    assert_eq!(doc.revision, 1);
    assert!(doc.live.bindings.is_empty());
    assert!(doc.live.views.is_empty());
    assert_eq!(doc.layout.link_groups.len(), 1);
    assert_eq!(doc.layout.windows.len(), 1);
    assert_eq!(doc.layout.views.len(), 5);

    let group_id = &doc.layout.link_groups[0].id;
    let view_by_id: BTreeMap<&str, &View> = doc
        .layout
        .views
        .iter()
        .map(|v| (v.id.as_str(), v))
        .collect();

    match &doc.layout.windows[0].arrangement {
        ArrangementNode::Split {
            split: SplitAxis::Vertical,
            weight: None,
            children,
            ..
        } => {
            assert_eq!(children.len(), 2);
            match &children[0] {
                ArrangementNode::Split {
                    split: SplitAxis::Horizontal,
                    weight: Some(_),
                    children: top,
                    ..
                } => {
                    assert_eq!(top.len(), 2);
                    match (&top[0], &top[1]) {
                        (
                            ArrangementNode::Tabs {
                                weight: Some(_),
                                tabs: left,
                                ..
                            },
                            ArrangementNode::Tabs {
                                weight: Some(_),
                                tabs: right,
                                ..
                            },
                        ) => {
                            assert_eq!(left.len(), 1);
                            assert_eq!(right.len(), 1);
                            let chart = view_by_id[left[0].as_str()];
                            let watchlist = view_by_id[right[0].as_str()];
                            assert_eq!(chart.kind, "chart");
                            assert_eq!(chart.link_group.as_deref(), Some(group_id.as_str()));
                            assert_eq!(watchlist.kind, "watchlist");
                            assert_eq!(watchlist.link_group.as_deref(), Some(group_id.as_str()));
                        }
                        other => panic!("expected left/right tab stacks, got {other:?}"),
                    }
                }
                other => panic!("expected horizontal top split, got {other:?}"),
            }
            match &children[1] {
                ArrangementNode::Tabs {
                    weight: Some(_),
                    tabs: bottom,
                    ..
                } => {
                    let kinds: Vec<&str> = bottom
                        .iter()
                        .map(|id| view_by_id[id.as_str()].kind.as_str())
                        .collect();
                    assert_eq!(kinds, vec!["positions", "orders", "account"]);
                    for id in bottom {
                        assert_eq!(view_by_id[id.as_str()].link_group, None);
                    }
                }
                other => panic!("expected bottom tab stack, got {other:?}"),
            }
        }
        other => panic!("expected vertical root split, got {other:?}"),
    }

    for v in &doc.layout.views {
        assert_eq!(doc.instrument_of(&v.id), None);
    }
}

#[test]
fn instrument_of_uses_group_binding_for_linked_view_else_own() {
    let mut doc = example_workspace();
    assert_eq!(doc.instrument_of("v-01"), Some(EURUSD));
    assert_eq!(doc.instrument_of("v-02"), Some(EURUSD));
    assert_eq!(doc.instrument_of("v-03"), None);
    assert_eq!(doc.instrument_of("missing"), None);

    // Unlinked view gets its own binding.
    doc.apply(&[WorkspaceOp::Bind {
        group: None,
        view: Some("v-03".into()),
        instrument: Some(BTCUSD.into()),
    }])
    .unwrap();
    assert_eq!(doc.instrument_of("v-03"), Some(BTCUSD));

    // Unbinding the group leaves linked views unbound even if they had a stray own binding.
    doc.live.views.entry("v-01".into()).or_default().instrument = Some(BTCUSD.into());
    doc.apply(&[WorkspaceOp::Bind {
        group: Some("A".into()),
        view: None,
        instrument: None,
    }])
    .unwrap();
    assert_eq!(doc.instrument_of("v-01"), None);
    assert_eq!(doc.instrument_of("v-02"), None);
}

#[test]
fn new_view_id_generates_valid_non_reused_ids() {
    let mut doc = example_workspace();
    let mut seen = HashSet::new();
    for v in &doc.layout.views {
        seen.insert(v.id.clone());
    }
    for _ in 0..10 {
        let id = doc.new_view_id();
        assert!(seen.insert(id.clone()), "view id reused: {id}");
        doc.apply(&[WorkspaceOp::AddView {
            view: plain_view(&id, "watchlist"),
            window: "w-main".into(),
            path: vec![0],
        }])
        .unwrap();
        doc.apply(&[WorkspaceOp::RemoveView { id }]).unwrap();
    }
}

// --- Validation rules ---

#[test]
fn validation_rejects_invalid_view_ids() {
    let too_long = "a".repeat(65);
    for bad in ["", "bad id", "bad/id", "bad.id", too_long.as_str()] {
        let mut doc = example_workspace();
        doc.layout.views[2].id = bad.into();
        if let ArrangementNode::Split { children, .. } = &mut doc.layout.windows[0].arrangement
            && let ArrangementNode::Split {
                children: inner, ..
            } = &mut children[1]
            && let ArrangementNode::Tabs { tabs, .. } = &mut inner[1]
        {
            tabs[0] = bad.into();
        }
        let err = doc.validate().unwrap_err();
        assert!(
            matches!(err, WorkspaceError::Invalid(ref m) if m.contains("views")),
            "expected Invalid with location for {bad:?}, got {err:?}"
        );
    }
}

#[test]
fn validation_rejects_duplicate_view_id() {
    let mut doc = example_workspace();
    doc.layout.views.push(plain_view("v-03", "account"));
    let err = doc.validate().unwrap_err();
    assert!(matches!(err, WorkspaceError::Invalid(ref m) if m.contains("v-03")));
}

#[test]
fn validation_rejects_unplaced_view() {
    let mut doc = example_workspace();
    doc.layout.views.push(plain_view("v-orphan", "watchlist"));
    let err = doc.validate().unwrap_err();
    assert!(matches!(err, WorkspaceError::Invalid(ref m) if m.contains("v-orphan")));
}

#[test]
fn validation_rejects_view_in_two_stacks_or_windows() {
    let mut doc = example_workspace();
    doc.layout.windows.push(Window {
        id: "w-second".into(),
        arrangement: ArrangementNode::Tabs {
            weight: None,
            tabs: vec!["v-01".into()],
            extra: BTreeMap::new(),
        },
        extra: BTreeMap::new(),
    });
    let err = doc.validate().unwrap_err();
    assert!(matches!(err, WorkspaceError::Invalid(ref m) if m.contains("v-01")));
}

#[test]
fn validation_rejects_unknown_view_in_arrangement() {
    let mut doc = example_workspace();
    if let ArrangementNode::Split { children, .. } = &mut doc.layout.windows[0].arrangement
        && let ArrangementNode::Tabs { tabs, .. } = &mut children[0]
    {
        tabs.push("v-ghost".into());
    }
    let err = doc.validate().unwrap_err();
    assert!(matches!(err, WorkspaceError::Invalid(ref m) if m.contains("v-ghost")));
}

#[test]
fn validation_rejects_split_without_children() {
    let mut doc = example_workspace();
    doc.layout.windows.push(Window {
        id: "w-empty-split".into(),
        arrangement: ArrangementNode::Split {
            split: SplitAxis::Horizontal,
            weight: None,
            children: Vec::new(),
            extra: BTreeMap::new(),
        },
        extra: BTreeMap::new(),
    });
    let err = doc.validate().unwrap_err();
    assert!(matches!(err, WorkspaceError::Invalid(ref m) if m.contains("w-empty-split")));
}

#[test]
fn validation_rejects_empty_tab_stack_except_empty_window() {
    // Empty window with no views is valid.
    let mut doc = example_workspace();
    doc.layout.windows.push(Window {
        id: "w-empty".into(),
        arrangement: ArrangementNode::empty_tabs(),
        extra: BTreeMap::new(),
    });
    doc.validate().unwrap();

    // Empty tab stack inside a split is invalid.
    if let ArrangementNode::Split { children, .. } = &mut doc.layout.windows[0].arrangement {
        children.push(ArrangementNode::Tabs {
            weight: Some("0.1".into()),
            tabs: Vec::new(),
            extra: BTreeMap::new(),
        });
    }
    let err = doc.validate().unwrap_err();
    assert!(matches!(err, WorkspaceError::Invalid(ref m) if m.contains("w-main")));
}

#[test]
fn validation_rejects_invalid_or_non_positive_weights() {
    for bad in [
        None,
        Some(""),
        Some("0"),
        Some("0.000"),
        Some("-0.5"),
        Some("+0.5"),
        Some(".5"),
        Some("5."),
        Some("1e-2"),
        Some("abc"),
    ] {
        let mut doc = example_workspace();
        if let ArrangementNode::Split { children, .. } = &mut doc.layout.windows[0].arrangement
            && let ArrangementNode::Tabs { weight, .. } = &mut children[0]
        {
            *weight = bad.map(str::to_owned);
        }
        let err = doc.validate().unwrap_err();
        assert!(
            matches!(err, WorkspaceError::Invalid(ref m) if m.contains("weight")),
            "expected Invalid for weight {bad:?}, got {err:?}"
        );
    }
}

#[test]
fn validation_rejects_unknown_view_link_group() {
    let mut doc = example_workspace();
    doc.layout.views[2].link_group = Some("Z".into());
    let err = doc.validate().unwrap_err();
    assert!(matches!(err, WorkspaceError::Invalid(ref m) if m.contains('Z')));
}

#[test]
fn validation_rejects_binding_for_unknown_link_group() {
    let mut doc = example_workspace();
    doc.live.bindings.insert("Z".into(), EURUSD.into());
    let err = doc.validate().unwrap_err();
    assert!(matches!(err, WorkspaceError::Invalid(ref m) if m.contains('Z')));
}

#[test]
fn validation_rejects_non_canonical_instrument_names() {
    for bad in [
        "",
        "EURUSD",
        "workspaces:/alice/main",
        "adapter:/sim/TickBrew/sim/SIM-001",
        "adapter:/sim/TickBrew/sim/SIM-001/orders/cfd/EURUSD",
        "adapter:/sim/TickBrew/sim/SIM-001/instruments/cfd/EURUSD/quotes",
        "adapter:/cTrader/Fusion Markets/demo/1/instruments/cfd/EURUSD",
        "adapter:/sim/TickBrew/sim/SIM-001/instruments/cfd/BTC%2fUSD",
        "adapter:/sim/TickBrew/sim/SIM-001/instruments/cfd/..",
        "adapter:/sim/TickBrew/sim/SIM-001/instruments/cfd/%ZZ",
        "adapter:/sim/TickBrew/sim/SIM-001/instruments/cfd/%7E",
    ] {
        let mut doc = example_workspace();
        doc.live.bindings.insert("A".into(), bad.into());
        let err = doc.validate().unwrap_err();
        assert!(
            matches!(err, WorkspaceError::Invalid(ref m) if m.contains("bindings")),
            "expected Invalid for binding {bad:?}, got {err:?}"
        );

        let mut doc2 = example_workspace();
        doc2.live.views.entry("v-03".into()).or_default().instrument = Some(bad.into());
        let err2 = doc2.validate().unwrap_err();
        assert!(
            matches!(err2, WorkspaceError::Invalid(ref m) if m.contains("v-03")),
            "expected Invalid for live.views instrument {bad:?}, got {err2:?}"
        );
    }
}

#[test]
fn validation_rejects_unknown_view_in_live_views() {
    let mut doc = example_workspace();
    doc.live.views.insert(
        "v-missing".into(),
        ViewLive {
            visible_range: Some(VisibleRange {
                from: 1,
                to: 2,
                extra: BTreeMap::new(),
            }),
            ..ViewLive::default()
        },
    );
    let err = doc.validate().unwrap_err();
    assert!(matches!(err, WorkspaceError::Invalid(ref m) if m.contains("v-missing")));
}

#[test]
fn validation_rejects_schema_zero() {
    let mut doc = example_workspace();
    doc.schema = 0;
    let err = doc.validate().unwrap_err();
    assert!(matches!(err, WorkspaceError::Invalid(ref m) if m.contains("schema")));
}

#[test]
fn validation_rejects_duplicate_window_and_link_group_ids() {
    let mut doc = example_workspace();
    doc.layout.windows.push(Window {
        id: "w-main".into(),
        arrangement: ArrangementNode::empty_tabs(),
        extra: BTreeMap::new(),
    });
    let err = doc.validate().unwrap_err();
    assert!(matches!(err, WorkspaceError::Invalid(ref m) if m.contains("w-main")));

    let mut doc2 = example_workspace();
    doc2.layout.link_groups.push(LinkGroup {
        id: "A".into(),
        color: "#000000".into(),
        extra: BTreeMap::new(),
    });
    let err2 = doc2.validate().unwrap_err();
    assert!(matches!(err2, WorkspaceError::Invalid(ref m) if m.contains('A')));
}

// --- Operations ---

#[test]
fn op_add_view_and_refusals() {
    let mut doc = example_workspace();
    let op_json = json!({
        "op": "add_view",
        "view": {"id": "v-05", "kind": "watchlist", "link_group": "A"},
        "window": "w-main",
        "path": [1, 1]
    });
    let op: WorkspaceOp = serde_json::from_value(op_json.clone()).unwrap();
    assert_eq!(serde_json::to_value(&op).unwrap(), op_json);

    doc.apply(&[op]).unwrap();
    assert_eq!(doc.revision, 43);
    assert!(doc.layout.views.iter().any(|v| v.id == "v-05"));
    assert_eq!(doc.instrument_of("v-05"), Some(EURUSD));
    doc.validate().unwrap();

    // Duplicate id -> Conflict, document unchanged.
    let before = doc.clone();
    assert!(matches!(
        doc.apply(&[WorkspaceOp::AddView {
            view: plain_view("v-05", "chart"),
            window: "w-main".into(),
            path: vec![0],
        }]),
        Err(WorkspaceError::Conflict(_))
    ));
    assert_eq!(doc, before);

    // Unknown window -> Conflict.
    assert!(matches!(
        doc.apply(&[WorkspaceOp::AddView {
            view: plain_view("v-06", "chart"),
            window: "w-missing".into(),
            path: vec![0],
        }]),
        Err(WorkspaceError::Conflict(_))
    ));
    assert_eq!(doc, before);

    // Unknown link group -> Conflict.
    let mut bad_group = plain_view("v-06", "chart");
    bad_group.link_group = Some("Z".into());
    assert!(matches!(
        doc.apply(&[WorkspaceOp::AddView {
            view: bad_group,
            window: "w-main".into(),
            path: vec![0],
        }]),
        Err(WorkspaceError::Conflict(_))
    ));
    assert_eq!(doc, before);

    // Path targeting a split (not a tab stack) -> Invalid.
    assert!(matches!(
        doc.apply(&[WorkspaceOp::AddView {
            view: plain_view("v-06", "chart"),
            window: "w-main".into(),
            path: vec![1],
        }]),
        Err(WorkspaceError::Invalid(_))
    ));
    assert_eq!(doc, before);
}

#[test]
fn op_remove_view_collapses_tree_and_refusals() {
    let mut doc = example_workspace();
    let op_json = json!({"op": "remove_view", "id": "v-02"});
    let op: WorkspaceOp = serde_json::from_value(op_json.clone()).unwrap();
    assert_eq!(serde_json::to_value(&op).unwrap(), op_json);

    // Removing v-02 removes its tab stack and collapses the vertical split into [v-03, v-04] with weight 0.3.
    doc.apply(&[op]).unwrap();
    assert_eq!(doc.revision, 43);
    assert!(!doc.layout.views.iter().any(|v| v.id == "v-02"));
    assert_eq!(
        doc.layout.windows[0].arrangement,
        ArrangementNode::Split {
            split: SplitAxis::Horizontal,
            weight: None,
            children: vec![
                ArrangementNode::Tabs {
                    weight: Some("0.7".into()),
                    tabs: vec!["v-01".into()],
                    extra: BTreeMap::new(),
                },
                ArrangementNode::Tabs {
                    weight: Some("0.3".into()),
                    tabs: vec!["v-03".into(), "v-04".into()],
                    extra: BTreeMap::new(),
                },
            ],
            extra: BTreeMap::new(),
        }
    );

    // Removing v-01 also removes its live.views entry and collapses the root split to a single root Tabs with weight None.
    doc.apply(&[WorkspaceOp::RemoveView { id: "v-01".into() }])
        .unwrap();
    assert!(!doc.live.views.contains_key("v-01"));
    assert_eq!(
        doc.layout.windows[0].arrangement,
        ArrangementNode::Tabs {
            weight: None,
            tabs: vec!["v-03".into(), "v-04".into()],
            extra: BTreeMap::new(),
        }
    );

    // Removing remaining views leaves an empty window.
    doc.apply(&[
        WorkspaceOp::RemoveView { id: "v-03".into() },
        WorkspaceOp::RemoveView { id: "v-04".into() },
    ])
    .unwrap();
    assert_eq!(
        doc.layout.windows[0].arrangement,
        ArrangementNode::empty_tabs()
    );
    doc.validate().unwrap();

    // Removing unknown view -> Conflict, unchanged.
    let before = doc.clone();
    assert!(matches!(
        doc.apply(&[WorkspaceOp::RemoveView {
            id: "v-missing".into()
        }]),
        Err(WorkspaceError::Conflict(_))
    ));
    assert_eq!(doc, before);
}

#[test]
fn op_set_view_and_refusals() {
    let mut doc = example_workspace();

    // Omitted link_group preserves existing group "A".
    let keep_group_json = json!({
        "op": "set_view",
        "id": "v-01",
        "settings": {"bars": {"type": "time", "size": "5m"}}
    });
    let op: WorkspaceOp = serde_json::from_value(keep_group_json.clone()).unwrap();
    assert_eq!(serde_json::to_value(&op).unwrap(), keep_group_json);
    doc.apply(&[op]).unwrap();
    assert_eq!(doc.revision, 43);
    assert_eq!(doc.layout.views[0].link_group.as_deref(), Some("A"));
    assert_eq!(
        doc.layout.views[0].settings,
        Some(json!({"bars": {"type": "time", "size": "5m"}}))
    );

    // Explicit link_group: null unlinks the view.
    let unlink_json = json!({
        "op": "set_view",
        "id": "v-01",
        "settings": null,
        "link_group": null
    });
    let op_unlink: WorkspaceOp = serde_json::from_value(unlink_json.clone()).unwrap();
    assert_eq!(serde_json::to_value(&op_unlink).unwrap(), unlink_json);
    doc.apply(&[op_unlink]).unwrap();
    assert_eq!(doc.layout.views[0].link_group, None);
    assert_eq!(doc.layout.views[0].settings, None);

    // Explicit link_group: "A" relinks the view.
    doc.apply(&[WorkspaceOp::SetView {
        id: "v-01".into(),
        settings: None,
        link_group: Some(Some("A".into())),
    }])
    .unwrap();
    assert_eq!(doc.layout.views[0].link_group.as_deref(), Some("A"));

    // Refusals leave doc equal.
    let before = doc.clone();
    assert!(matches!(
        doc.apply(&[WorkspaceOp::SetView {
            id: "v-missing".into(),
            settings: None,
            link_group: None,
        }]),
        Err(WorkspaceError::Conflict(_))
    ));
    assert_eq!(doc, before);

    assert!(matches!(
        doc.apply(&[WorkspaceOp::SetView {
            id: "v-01".into(),
            settings: None,
            link_group: Some(Some("Z".into())),
        }]),
        Err(WorkspaceError::Conflict(_))
    ));
    assert_eq!(doc, before);
}

#[test]
fn op_arrange_and_refusals() {
    let mut doc = example_workspace();
    let op_json = json!({
        "op": "arrange",
        "window": "w-main",
        "arrangement": {"tabs": ["v-04", "v-03", "v-02", "v-01"]}
    });
    let op: WorkspaceOp = serde_json::from_value(op_json.clone()).unwrap();
    assert_eq!(serde_json::to_value(&op).unwrap(), op_json);

    doc.apply(&[op]).unwrap();
    assert_eq!(doc.revision, 43);
    doc.validate().unwrap();

    // Missing view in arrangement -> Invalid, unchanged.
    let before = doc.clone();
    assert!(matches!(
        doc.apply(&[WorkspaceOp::Arrange {
            window: "w-main".into(),
            arrangement: ArrangementNode::Tabs {
                weight: None,
                tabs: vec!["v-01".into(), "v-02".into()],
                extra: BTreeMap::new(),
            },
        }]),
        Err(WorkspaceError::Invalid(_))
    ));
    assert_eq!(doc, before);

    // Unknown window -> Conflict, unchanged.
    assert!(matches!(
        doc.apply(&[WorkspaceOp::Arrange {
            window: "w-missing".into(),
            arrangement: ArrangementNode::empty_tabs(),
        }]),
        Err(WorkspaceError::Conflict(_))
    ));
    assert_eq!(doc, before);
}

#[test]
fn op_set_window_and_refusals() {
    let mut doc = example_workspace();
    let add_json = json!({
        "op": "set_window",
        "window": "w-2",
        "arrangement": {"tabs": []}
    });
    let add_op: WorkspaceOp = serde_json::from_value(add_json.clone()).unwrap();
    assert_eq!(serde_json::to_value(&add_op).unwrap(), add_json);

    doc.apply(&[add_op]).unwrap();
    assert_eq!(doc.revision, 43);
    assert_eq!(doc.layout.windows.len(), 2);

    // Adding a duplicate window -> Conflict, unchanged.
    let before = doc.clone();
    assert!(matches!(
        doc.apply(&[WorkspaceOp::SetWindow {
            window: "w-2".into(),
            arrangement: Some(ArrangementNode::empty_tabs()),
        }]),
        Err(WorkspaceError::Conflict(_))
    ));
    assert_eq!(doc, before);

    // Removing a non-empty window -> Conflict, unchanged.
    assert!(matches!(
        doc.apply(&[WorkspaceOp::SetWindow {
            window: "w-main".into(),
            arrangement: None,
        }]),
        Err(WorkspaceError::Conflict(_))
    ));
    assert_eq!(doc, before);

    // Removing the empty window succeeds.
    let rm_json = json!({"op": "set_window", "window": "w-2", "arrangement": null});
    let rm_op: WorkspaceOp = serde_json::from_value(rm_json.clone()).unwrap();
    assert_eq!(serde_json::to_value(&rm_op).unwrap(), rm_json);
    doc.apply(&[rm_op]).unwrap();
    assert_eq!(doc.layout.windows.len(), 1);

    // Removing a nonexistent window -> Conflict, unchanged.
    let before = doc.clone();
    assert!(matches!(
        doc.apply(&[WorkspaceOp::SetWindow {
            window: "w-2".into(),
            arrangement: None,
        }]),
        Err(WorkspaceError::Conflict(_))
    ));
    assert_eq!(doc, before);
}

#[test]
fn op_set_link_group_and_refusals() {
    let mut doc = example_workspace();
    let add_json = json!({"op": "set_link_group", "id": "B", "color": "#22c55e"});
    let add_op: WorkspaceOp = serde_json::from_value(add_json.clone()).unwrap();
    assert_eq!(serde_json::to_value(&add_op).unwrap(), add_json);

    // Add group B.
    doc.apply(&[add_op]).unwrap();
    assert_eq!(doc.revision, 43);
    assert!(
        doc.layout
            .link_groups
            .iter()
            .any(|g| g.id == "B" && g.color == "#22c55e")
    );

    // Update group A color.
    doc.apply(&[WorkspaceOp::SetLinkGroup {
        id: "A".into(),
        color: Some("#ef4444".into()),
    }])
    .unwrap();
    assert_eq!(doc.layout.link_groups[0].color, "#ef4444");

    // Remove group A: unlinks its views and drops its binding.
    let rm_json = json!({"op": "set_link_group", "id": "A", "color": null});
    let rm_op: WorkspaceOp = serde_json::from_value(rm_json.clone()).unwrap();
    assert_eq!(serde_json::to_value(&rm_op).unwrap(), rm_json);
    doc.apply(&[rm_op]).unwrap();
    assert!(!doc.layout.link_groups.iter().any(|g| g.id == "A"));
    assert!(!doc.live.bindings.contains_key("A"));
    assert!(doc.layout.views.iter().all(|v| v.link_group.is_none()));

    // Removing missing group -> Conflict, unchanged.
    let before = doc.clone();
    assert!(matches!(
        doc.apply(&[WorkspaceOp::SetLinkGroup {
            id: "A".into(),
            color: None,
        }]),
        Err(WorkspaceError::Conflict(_))
    ));
    assert_eq!(doc, before);

    // Empty color -> Invalid, unchanged.
    assert!(matches!(
        doc.apply(&[WorkspaceOp::SetLinkGroup {
            id: "C".into(),
            color: Some(String::new()),
        }]),
        Err(WorkspaceError::Invalid(_))
    ));
    assert_eq!(doc, before);
}

#[test]
fn op_bind_and_refusals() {
    let mut doc = example_workspace();
    let bind_group_json = json!({
        "op": "bind",
        "group": "A",
        "instrument": BTCUSD
    });
    let op: WorkspaceOp = serde_json::from_value(bind_group_json.clone()).unwrap();
    assert_eq!(serde_json::to_value(&op).unwrap(), bind_group_json);
    doc.apply(&[op]).unwrap();
    assert_eq!(doc.revision, 43);
    assert_eq!(doc.instrument_of("v-01"), Some(BTCUSD));

    // Bind and unbind an unlinked view.
    let bind_view_json = json!({
        "op": "bind",
        "view": "v-03",
        "instrument": EURUSD
    });
    let op_v: WorkspaceOp = serde_json::from_value(bind_view_json.clone()).unwrap();
    assert_eq!(serde_json::to_value(&op_v).unwrap(), bind_view_json);
    doc.apply(&[op_v]).unwrap();
    assert_eq!(doc.instrument_of("v-03"), Some(EURUSD));

    doc.apply(&[WorkspaceOp::Bind {
        group: None,
        view: Some("v-03".into()),
        instrument: None,
    }])
    .unwrap();
    assert_eq!(doc.instrument_of("v-03"), None);
    assert!(!doc.live.views.contains_key("v-03"));

    // Refusals leave doc equal.
    let before = doc.clone();
    // Binding a linked view directly -> Conflict.
    assert!(matches!(
        doc.apply(&[WorkspaceOp::Bind {
            group: None,
            view: Some("v-01".into()),
            instrument: Some(EURUSD.into()),
        }]),
        Err(WorkspaceError::Conflict(_))
    ));
    assert_eq!(doc, before);

    // Unknown group -> Conflict.
    assert!(matches!(
        doc.apply(&[WorkspaceOp::Bind {
            group: Some("Z".into()),
            view: None,
            instrument: Some(EURUSD.into()),
        }]),
        Err(WorkspaceError::Conflict(_))
    ));
    assert_eq!(doc, before);

    // Non-canonical instrument -> Invalid.
    assert!(matches!(
        doc.apply(&[WorkspaceOp::Bind {
            group: Some("A".into()),
            view: None,
            instrument: Some("EURUSD".into()),
        }]),
        Err(WorkspaceError::Invalid(_))
    ));
    assert_eq!(doc, before);

    // Both group and view given -> Invalid.
    assert!(matches!(
        doc.apply(&[WorkspaceOp::Bind {
            group: Some("A".into()),
            view: Some("v-03".into()),
            instrument: Some(EURUSD.into()),
        }]),
        Err(WorkspaceError::Invalid(_))
    ));
    assert_eq!(doc, before);
}

#[test]
fn op_set_live_and_refusals() {
    let mut doc = example_workspace();
    // Give v-03 its own instrument binding first.
    doc.apply(&[WorkspaceOp::Bind {
        group: None,
        view: Some("v-03".into()),
        instrument: Some(BTCUSD.into()),
    }])
    .unwrap();

    let op_json = json!({
        "op": "set_live",
        "id": "v-03",
        "live": {"visible_range": {"from": 100, "to": 200}}
    });
    let op: WorkspaceOp = serde_json::from_value(op_json.clone()).unwrap();
    assert_eq!(serde_json::to_value(&op).unwrap(), op_json);

    doc.apply(&[op]).unwrap();
    assert_eq!(doc.revision, 44);
    // Own instrument binding must survive set_live.
    assert_eq!(doc.instrument_of("v-03"), Some(BTCUSD));
    assert_eq!(
        doc.live.views["v-03"].visible_range,
        Some(VisibleRange {
            from: 100,
            to: 200,
            extra: BTreeMap::new(),
        })
    );

    // Refusals leave doc equal.
    let before = doc.clone();
    // set_live must never write an instrument -> Invalid.
    assert!(matches!(
        doc.apply(&[WorkspaceOp::SetLive {
            id: "v-03".into(),
            live: ViewLive {
                instrument: Some(EURUSD.into()),
                ..ViewLive::default()
            },
        }]),
        Err(WorkspaceError::Invalid(_))
    ));
    assert_eq!(doc, before);

    // Unknown view -> Conflict.
    assert!(matches!(
        doc.apply(&[WorkspaceOp::SetLive {
            id: "v-missing".into(),
            live: ViewLive::default(),
        }]),
        Err(WorkspaceError::Conflict(_))
    ));
    assert_eq!(doc, before);
}

#[test]
fn op_set_privacy_and_refusals() {
    let mut doc = example_workspace();
    doc.live.privacy.extra.insert("keep".into(), json!("yes"));

    let op_json = json!({
        "op": "set_privacy",
        "masked": ["buying_power", "unknown_class"]
    });
    let op: WorkspaceOp = serde_json::from_value(op_json.clone()).unwrap();
    assert_eq!(serde_json::to_value(&op).unwrap(), op_json);

    doc.apply(&[op]).unwrap();
    assert_eq!(doc.revision, 43);
    assert_eq!(
        doc.live.privacy.masked,
        vec!["buying_power", "unknown_class"]
    );
    assert_eq!(doc.live.privacy.extra.get("keep"), Some(&json!("yes")));

    let before = doc.clone();
    assert!(matches!(
        doc.apply(&[WorkspaceOp::SetPrivacy {
            masked: vec![String::new()],
        }]),
        Err(WorkspaceError::Invalid(_))
    ));
    assert_eq!(doc, before);
}

#[test]
fn apply_is_atomic_and_refuses_newer_schema() {
    let mut doc = example_workspace();
    let before = doc.clone();
    // First op is valid, second fails -> neither applies and revision stays 42.
    let err = doc
        .apply(&[
            WorkspaceOp::SetPrivacy {
                masked: vec!["buying_power".into()],
            },
            WorkspaceOp::RemoveView {
                id: "v-does-not-exist".into(),
            },
        ])
        .unwrap_err();
    assert!(matches!(err, WorkspaceError::Conflict(_)));
    assert_eq!(doc, before);

    // Two valid ops in one apply raise revision by only 1.
    doc.apply(&[
        WorkspaceOp::SetLinkGroup {
            id: "B".into(),
            color: Some("#111111".into()),
        },
        WorkspaceOp::Bind {
            group: Some("B".into()),
            view: None,
            instrument: Some(BTCUSD.into()),
        },
    ])
    .unwrap();
    assert_eq!(doc.revision, 43);

    // Empty ops rejected.
    let before = doc.clone();
    assert!(matches!(doc.apply(&[]), Err(WorkspaceError::Invalid(_))));
    assert_eq!(doc, before);

    // Newer schema is read-only.
    doc.schema = WORKSPACE_SCHEMA + 1;
    let before = doc.clone();
    assert!(matches!(
        doc.apply(&[WorkspaceOp::SetPrivacy { masked: Vec::new() }]),
        Err(WorkspaceError::Invalid(_))
    ));
    assert_eq!(doc, before);
}

// --- Local file rules ---

#[test]
fn file_missing_save_and_reload() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.json");

    let (mut file, loaded) = WorkspaceFile::load(&path).unwrap();
    assert_eq!(loaded, WorkspaceLoad::Missing);
    assert_eq!(file.revision(), None);
    assert!(!file.is_read_only());

    let doc = Workspace::first("alice", "main");
    file.save(&doc).unwrap();
    assert_eq!(file.revision(), Some(1));

    let (file2, loaded2) = WorkspaceFile::load(&path).unwrap();
    assert_eq!(loaded2, WorkspaceLoad::Loaded(doc));
    assert_eq!(file2.revision(), Some(1));
}

#[test]
fn file_newer_schema_is_read_only_and_refuses_save() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.json");

    let mut future: Value = serde_json::from_str(CONTRACT_EXAMPLE).unwrap();
    future["schema"] = json!(WORKSPACE_SCHEMA + 1);
    future["future_feature"] = json!("kept");
    let raw = serde_json::to_string_pretty(&future).unwrap();
    std::fs::write(&path, &raw).unwrap();

    let (mut file, loaded) = WorkspaceFile::load(&path).unwrap();
    let doc = match loaded {
        WorkspaceLoad::NewerSchema {
            schema,
            workspace: Some(doc),
        } => {
            assert_eq!(schema, WORKSPACE_SCHEMA + 1);
            doc
        }
        other => panic!("expected NewerSchema with workspace, got {other:?}"),
    };
    assert_eq!(doc.schema, WORKSPACE_SCHEMA + 1);
    assert!(file.is_read_only());
    assert_eq!(doc.instrument_of("v-01"), Some(EURUSD));

    // Saving the newer-schema document (or even a schema-1 replacement) is refused.
    assert!(matches!(
        file.save(&doc),
        Err(WorkspaceFileError::NewerSchema { schema, supported })
            if schema == WORKSPACE_SCHEMA + 1 && supported == WORKSPACE_SCHEMA
    ));
    let replacement = Workspace::first("alice", "main");
    assert!(matches!(
        file.save(&replacement),
        Err(WorkspaceFileError::NewerSchema { .. })
    ));
    // Original file on disk is untouched.
    assert_eq!(std::fs::read_to_string(&path).unwrap(), raw);
}

#[test]
fn file_unreadable_is_moved_aside_and_never_overwritten() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.json");

    let corrupt1 = "{not valid json";
    std::fs::write(&path, corrupt1).unwrap();

    let (mut file1, loaded1) = WorkspaceFile::load(&path).unwrap();
    let moved1 = match loaded1 {
        WorkspaceLoad::MovedAside { moved_to, reason } => {
            assert!(!reason.is_empty());
            moved_to
        }
        other => panic!("expected MovedAside, got {other:?}"),
    };
    assert_eq!(moved1.parent(), Some(dir.path()));
    assert!(!path.exists());
    assert_eq!(std::fs::read_to_string(&moved1).unwrap(), corrupt1);

    // A second unreadable file (structurally invalid schema 1 doc) is moved to a different name,
    // never overwriting the first moved-aside file.
    let mut bad_doc: Value = serde_json::from_str(CONTRACT_EXAMPLE).unwrap();
    bad_doc["live"]["bindings"]["Z"] = json!(EURUSD);
    let corrupt2 = serde_json::to_string(&bad_doc).unwrap();
    std::fs::write(&path, &corrupt2).unwrap();

    let (_, loaded2) = WorkspaceFile::load(&path).unwrap();
    let moved2 = match loaded2 {
        WorkspaceLoad::MovedAside { moved_to, .. } => moved_to,
        other => panic!("expected MovedAside, got {other:?}"),
    };
    assert_ne!(moved1, moved2);
    assert_eq!(std::fs::read_to_string(&moved1).unwrap(), corrupt1);
    assert_eq!(std::fs::read_to_string(&moved2).unwrap(), corrupt2);

    // After moving aside, saving a fresh document works.
    let fresh = Workspace::first("alice", "main");
    file1.save(&fresh).unwrap();
    assert_eq!(
        WorkspaceFile::load(&path).unwrap().1,
        WorkspaceLoad::Loaded(fresh)
    );
}

#[test]
fn file_conflict_between_two_handles() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.json");

    // Both handles start from Missing; first wins, second gets Conflict.
    let (mut h1, l1) = WorkspaceFile::load(&path).unwrap();
    let (mut h2, l2) = WorkspaceFile::load(&path).unwrap();
    assert_eq!(l1, WorkspaceLoad::Missing);
    assert_eq!(l2, WorkspaceLoad::Missing);

    let mut doc1 = Workspace::first("alice", "main");
    h1.save(&doc1).unwrap();

    let doc_other = Workspace::first("bob", "other");
    assert!(matches!(
        h2.save(&doc_other),
        Err(WorkspaceFileError::Conflict {
            expected: None,
            actual: Some(1)
        })
    ));

    // Both handles load rev 1; handle 1 saves rev 2; handle 2 is refused with Conflict.
    let (mut a, la) = WorkspaceFile::load(&path).unwrap();
    let (mut b, lb) = WorkspaceFile::load(&path).unwrap();
    let WorkspaceLoad::Loaded(mut doc_a) = la else {
        panic!("expected Loaded");
    };
    let WorkspaceLoad::Loaded(mut doc_b) = lb else {
        panic!("expected Loaded");
    };

    doc_a
        .apply(&[WorkspaceOp::SetPrivacy {
            masked: vec!["account_number".into()],
        }])
        .unwrap();
    doc_b
        .apply(&[WorkspaceOp::SetPrivacy {
            masked: vec!["buying_power".into()],
        }])
        .unwrap();

    a.save(&doc_a).unwrap();
    assert!(matches!(
        b.save(&doc_b),
        Err(WorkspaceFileError::Conflict {
            expected: Some(1),
            actual: Some(2)
        })
    ));

    // Disk still holds doc_a, and handle a can continue saving rev 3.
    assert_eq!(
        WorkspaceFile::load(&path).unwrap().1,
        WorkspaceLoad::Loaded(doc_a.clone())
    );
    doc_a
        .apply(&[WorkspaceOp::SetLinkGroup {
            id: "B".into(),
            color: Some("#00ff00".into()),
        }])
        .unwrap();
    a.save(&doc_a).unwrap();
    assert_eq!(a.revision(), Some(3));

    // Suppress unused warning on doc1.
    let _ = &mut doc1;
}

#[test]
fn file_failed_save_leaves_old_file_whole() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.json");

    let (mut file, _) = WorkspaceFile::load(&path).unwrap();
    let doc = example_workspace();
    file.save(&doc).unwrap();
    let saved_bytes = std::fs::read(&path).unwrap();

    // Saving an invalid document fails and leaves the old file intact.
    let mut bad = doc.clone();
    bad.live.bindings.insert("NOPE".into(), EURUSD.into());
    assert!(matches!(
        file.save(&bad),
        Err(WorkspaceFileError::Invalid(_))
    ));
    assert_eq!(std::fs::read(&path).unwrap(), saved_bytes);

    // On Unix, making the directory read-only causes temp-file creation to fail while keeping the old file whole.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let orig_mode = std::fs::metadata(dir.path()).unwrap().permissions().mode();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o500)).unwrap();
        let enforced = std::fs::File::create(dir.path().join("probe")).is_err();
        let mut next = doc.clone();
        next.apply(&[WorkspaceOp::SetPrivacy { masked: Vec::new() }])
            .unwrap();
        let res = file.save(&next);
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(orig_mode)).unwrap();
        if enforced {
            assert!(
                matches!(res, Err(WorkspaceFileError::Io(_))),
                "expected Io error on read-only dir, got {res:?}"
            );
            assert_eq!(std::fs::read(&path).unwrap(), saved_bytes);
            assert_eq!(file.revision(), Some(42));
        }
    }
}

#[test]
fn file_concurrent_saves_serialize_under_lock_without_corruption() {
    use std::sync::{Arc, Barrier};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.json");

    let (mut init_file, _) = WorkspaceFile::load(&path).unwrap();
    let initial = Workspace::first("alice", "main");
    init_file.save(&initial).unwrap();

    let (mut h1, l1) = WorkspaceFile::load(&path).unwrap();
    let (mut h2, l2) = WorkspaceFile::load(&path).unwrap();
    let WorkspaceLoad::Loaded(mut d1) = l1 else {
        panic!("expected Loaded");
    };
    let WorkspaceLoad::Loaded(mut d2) = l2 else {
        panic!("expected Loaded");
    };
    d1.apply(&[WorkspaceOp::SetPrivacy {
        masked: vec!["account_number".into()],
    }])
    .unwrap();
    d2.apply(&[WorkspaceOp::SetPrivacy {
        masked: vec!["buying_power".into()],
    }])
    .unwrap();

    let barrier = Arc::new(Barrier::new(2));
    let b1 = Arc::clone(&barrier);
    let b2 = Arc::clone(&barrier);
    let d1_clone = d1.clone();
    let d2_clone = d2.clone();

    let t1 = std::thread::spawn(move || {
        b1.wait();
        h1.save(&d1_clone)
    });
    let t2 = std::thread::spawn(move || {
        b2.wait();
        h2.save(&d2_clone)
    });

    let r1 = t1.join().unwrap();
    let r2 = t2.join().unwrap();

    match (r1, r2) {
        (Ok(()), Err(WorkspaceFileError::Conflict { .. })) => {
            assert_eq!(
                WorkspaceFile::load(&path).unwrap().1,
                WorkspaceLoad::Loaded(d1)
            );
        }
        (Err(WorkspaceFileError::Conflict { .. }), Ok(())) => {
            assert_eq!(
                WorkspaceFile::load(&path).unwrap().1,
                WorkspaceLoad::Loaded(d2)
            );
        }
        other => panic!("expected exactly one Ok and one Conflict, got {other:?}"),
    }
}

#[test]
fn file_leftover_temp_file_does_no_harm() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.json");

    let (mut file, _) = WorkspaceFile::load(&path).unwrap();
    let mut doc = example_workspace();
    file.save(&doc).unwrap();

    // Simulate leftover temp files from interrupted earlier saves.
    std::fs::write(dir.path().join("workspace.json.tmp"), "partial{").unwrap();
    std::fs::write(
        dir.path().join(".workspace.json.leftover.tmp"),
        "half-written",
    )
    .unwrap();

    let (mut loaded_file, loaded) = WorkspaceFile::load(&path).unwrap();
    assert_eq!(loaded, WorkspaceLoad::Loaded(doc.clone()));

    doc.apply(&[WorkspaceOp::SetPrivacy {
        masked: vec!["currency_pnl".into()],
    }])
    .unwrap();
    loaded_file.save(&doc).unwrap();
    assert_eq!(
        WorkspaceFile::load(&path).unwrap().1,
        WorkspaceLoad::Loaded(doc)
    );
}

#[cfg(unix)]
#[test]
fn file_permissions_are_user_only_on_unix() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.json");
    let (mut file, _) = WorkspaceFile::load(&path).unwrap();
    file.save(&Workspace::first("alice", "main")).unwrap();

    let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600, "expected 0600, got {mode:o}");
}

#[test]
fn file_newer_schema_unreadable_structure_stays_in_place_read_only() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.json");
    let raw = r#"{"schema": 2, "layout": {"panes": [{"kind": "chart"}]}, "v2_only": true}"#;
    std::fs::write(&path, raw).unwrap();

    let (mut file, loaded) = WorkspaceFile::load(&path).unwrap();
    assert_eq!(
        loaded,
        WorkspaceLoad::NewerSchema {
            schema: 2,
            workspace: None,
        }
    );
    assert!(
        path.exists(),
        "newer schema file with unreadable structure must stay in place, not be moved aside"
    );
    assert_eq!(std::fs::read_to_string(&path).unwrap(), raw);
    assert!(file.is_read_only());
    assert!(matches!(
        file.save(&Workspace::first("alice", "main")),
        Err(WorkspaceFileError::NewerSchema { schema: 2, supported })
            if supported == WORKSPACE_SCHEMA
    ));
    assert_eq!(std::fs::read_to_string(&path).unwrap(), raw);
}

#[test]
fn op_omitted_nullable_fields_and_round_trip() {
    // Omitted nullable fields must fail deserialization instead of acting as null and removing.
    for raw in [
        json!({"op": "set_link_group", "id": "A"}),
        json!({"op": "set_window", "window": "w2"}),
        json!({"op": "bind", "group": "A"}),
        json!({"op": "bind", "view": "v-03"}),
    ] {
        assert!(
            serde_json::from_value::<WorkspaceOp>(raw.clone()).is_err(),
            "missing nullable field must be invalid: {raw}"
        );
    }

    // Omitted settings on set_view leaves existing settings unchanged while updating link_group.
    let mut doc = example_workspace();
    doc.apply(&[WorkspaceOp::SetLinkGroup {
        id: "B".into(),
        color: Some("#22c55e".into()),
    }])
    .unwrap();
    let original_settings = doc.layout.views[0].settings.clone();
    assert!(original_settings.is_some());

    let omitted_settings_json = json!({"op": "set_view", "id": "v-01", "link_group": "B"});
    let op: WorkspaceOp = serde_json::from_value(omitted_settings_json.clone()).unwrap();
    assert_eq!(serde_json::to_value(&op).unwrap(), omitted_settings_json);
    doc.apply(&[op]).unwrap();
    assert_eq!(doc.layout.views[0].link_group.as_deref(), Some("B"));
    assert_eq!(
        doc.layout.views[0].settings, original_settings,
        "omitted settings in set_view must leave existing settings unchanged"
    );

    // Explicit settings: null still clears settings while keeping link_group unchanged.
    let null_settings_json = json!({"op": "set_view", "id": "v-01", "settings": null});
    let op_null: WorkspaceOp = serde_json::from_value(null_settings_json.clone()).unwrap();
    assert_eq!(serde_json::to_value(&op_null).unwrap(), null_settings_json);
    doc.apply(&[op_null]).unwrap();
    assert_eq!(doc.layout.views[0].link_group.as_deref(), Some("B"));
    assert_eq!(doc.layout.views[0].settings, None);

    // Serializing and reading back every operation gives the exact same operation.
    let ops = vec![
        WorkspaceOp::AddView {
            view: plain_view("v-09", "watchlist"),
            window: "w-main".into(),
            path: vec![0],
        },
        WorkspaceOp::RemoveView { id: "v-09".into() },
        WorkspaceOp::SetView {
            id: "v-01".into(),
            settings: None,
            link_group: Some(Some("B".into())),
        },
        WorkspaceOp::SetView {
            id: "v-01".into(),
            settings: Some(Value::Null),
            link_group: Some(None),
        },
        WorkspaceOp::SetView {
            id: "v-01".into(),
            settings: Some(json!({"bars": {"type": "time", "size": "1m"}})),
            link_group: None,
        },
        WorkspaceOp::Arrange {
            window: "w-main".into(),
            arrangement: ArrangementNode::empty_tabs(),
        },
        WorkspaceOp::SetWindow {
            window: "w-2".into(),
            arrangement: Some(ArrangementNode::empty_tabs()),
        },
        WorkspaceOp::SetWindow {
            window: "w-2".into(),
            arrangement: None,
        },
        WorkspaceOp::SetLinkGroup {
            id: "A".into(),
            color: Some("#fff".into()),
        },
        WorkspaceOp::SetLinkGroup {
            id: "A".into(),
            color: None,
        },
        WorkspaceOp::Bind {
            group: Some("A".into()),
            view: None,
            instrument: Some(EURUSD.into()),
        },
        WorkspaceOp::Bind {
            group: Some("A".into()),
            view: None,
            instrument: None,
        },
        WorkspaceOp::Bind {
            group: None,
            view: Some("v-03".into()),
            instrument: None,
        },
        WorkspaceOp::SetLive {
            id: "v-01".into(),
            live: ViewLive::default(),
        },
        WorkspaceOp::SetPrivacy {
            masked: vec!["account_number".into()],
        },
    ];
    for op in ops {
        let encoded = serde_json::to_string(&op).unwrap();
        let decoded: WorkspaceOp = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, op, "round trip mismatch for {encoded}");
    }
}

#[test]
fn file_save_refuses_document_too_deep_to_load_leaving_file_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.json");

    let (mut file, _) = WorkspaceFile::load(&path).unwrap();
    let doc = example_workspace();
    file.save(&doc).unwrap();
    let saved_bytes = std::fs::read(&path).unwrap();

    // Build a structurally valid Workspace nested past serde_json's 128-level limit.
    let mut deep_doc = doc.clone();
    let mut nested = json!(1);
    for _ in 0..140 {
        nested = json!({"a": nested});
    }
    deep_doc.layout.views[0].settings = Some(nested);
    deep_doc.revision += 1;
    deep_doc.validate().unwrap();

    assert!(
        matches!(file.save(&deep_doc), Err(WorkspaceFileError::Invalid(_))),
        "save must refuse a document that parse_document cannot load back"
    );
    assert_eq!(std::fs::read(&path).unwrap(), saved_bytes);
    assert_eq!(file.revision(), Some(42));
}

#[cfg(unix)]
#[test]
fn file_save_through_symlink_and_dangling_symlink_preserves_link() {
    use std::os::unix::fs::symlink;

    let dir = tempfile::tempdir().unwrap();
    let target_dir = dir.path().join("targets");
    let link_dir = dir.path().join("links");
    std::fs::create_dir_all(&target_dir).unwrap();
    std::fs::create_dir_all(&link_dir).unwrap();

    // Existing target via relative symlink.
    let target_path = target_dir.join("real.json");
    let mut doc = example_workspace();
    {
        let (mut init, _) = WorkspaceFile::load(&target_path).unwrap();
        init.save(&doc).unwrap();
    }
    let link_path = link_dir.join("ws.json");
    symlink("../targets/real.json", &link_path).unwrap();

    let (mut file, loaded) = WorkspaceFile::load(&link_path).unwrap();
    assert_eq!(loaded, WorkspaceLoad::Loaded(doc.clone()));
    doc.apply(&[WorkspaceOp::SetPrivacy {
        masked: vec!["buying_power".into()],
    }])
    .unwrap();
    file.save(&doc).unwrap();

    assert!(
        std::fs::symlink_metadata(&link_path)
            .unwrap()
            .file_type()
            .is_symlink(),
        "saving through a symlink must keep the symlink intact"
    );
    assert_eq!(
        WorkspaceFile::load(&target_path).unwrap().1,
        WorkspaceLoad::Loaded(doc)
    );
    assert!(
        !link_dir.join("ws.json.lock").exists(),
        "lock file must live next to target, not next to symlink"
    );

    // Dangling symlink creates target while keeping the symlink intact.
    let dangling_target = target_dir.join("created.json");
    let dangling_link = link_dir.join("dangling.json");
    symlink(&dangling_target, &dangling_link).unwrap();

    let (mut dangling_file, loaded_dangling) = WorkspaceFile::load(&dangling_link).unwrap();
    assert_eq!(loaded_dangling, WorkspaceLoad::Missing);
    let fresh = Workspace::first("alice", "main");
    dangling_file.save(&fresh).unwrap();

    assert!(
        std::fs::symlink_metadata(&dangling_link)
            .unwrap()
            .file_type()
            .is_symlink(),
        "saving through a dangling symlink must keep the symlink intact"
    );
    assert!(dangling_target.exists());
    assert_eq!(
        WorkspaceFile::load(&dangling_target).unwrap().1,
        WorkspaceLoad::Loaded(fresh)
    );
}

#[cfg(unix)]
#[test]
fn file_in_read_only_directory_loads_read_only_and_never_moves_aside() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let valid_path = dir.path().join("workspace.json");
    let corrupt_path = dir.path().join("corrupt.json");

    let doc = example_workspace();
    {
        let (mut init, _) = WorkspaceFile::load(&valid_path).unwrap();
        init.save(&doc).unwrap();
    }
    // Remove lock file so load must attempt to create it in the read-only directory.
    let _ = std::fs::remove_file(dir.path().join("workspace.json.lock"));
    let corrupt_raw = "{not valid json";
    std::fs::write(&corrupt_path, corrupt_raw).unwrap();

    let orig_mode = std::fs::metadata(dir.path()).unwrap().permissions().mode();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o500)).unwrap();
    let enforced = std::fs::File::create(dir.path().join("probe")).is_err();

    let valid_res = WorkspaceFile::load(&valid_path);
    let corrupt_res = WorkspaceFile::load(&corrupt_path);
    let save_res = valid_res.as_ref().ok().map(|_| ());
    let mut valid_file_and_load = valid_res.ok();
    let save_attempt = valid_file_and_load
        .as_mut()
        .map(|(file, _)| file.save(&doc));

    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(orig_mode)).unwrap();

    if enforced {
        assert!(
            save_res.is_some(),
            "readable file in read-only directory must load instead of failing"
        );
        let (file, loaded) = valid_file_and_load.unwrap();
        assert_eq!(loaded, WorkspaceLoad::ReadOnly(doc));
        assert!(file.is_read_only());
        assert!(save_attempt.unwrap().is_err());

        assert!(
            corrupt_res.is_err(),
            "corrupt file in read-only directory must report error"
        );
        assert!(
            corrupt_path.exists(),
            "corrupt file in read-only directory must never be moved aside"
        );
        assert_eq!(std::fs::read_to_string(&corrupt_path).unwrap(), corrupt_raw);
    }
}

#[test]
fn op_remove_view_preserves_other_windows_and_untouched_branches() {
    let mut doc = example_workspace();

    // Add a 1-child split around v-01 in w-main's untouched left branch.
    let left_extra = BTreeMap::from([("keep_sibling_split".into(), json!(true))]);
    if let ArrangementNode::Split { children, .. } = &mut doc.layout.windows[0].arrangement {
        let left = std::mem::replace(&mut children[0], ArrangementNode::empty_tabs());
        children[0] = ArrangementNode::Split {
            split: SplitAxis::Vertical,
            weight: Some("0.7".into()),
            children: vec![left],
            extra: left_extra.clone(),
        };
    }

    // Add an empty second window with unknown fields on its root Tabs.
    let empty_extra = BTreeMap::from([("keep_empty".into(), json!("yes"))]);
    let empty_arrangement = ArrangementNode::Tabs {
        weight: None,
        tabs: Vec::new(),
        extra: empty_extra,
    };
    doc.layout.windows.push(Window {
        id: "w-empty".into(),
        arrangement: empty_arrangement.clone(),
        extra: BTreeMap::new(),
    });

    // Add a third window with a 1-child split carrying unknown fields.
    doc.layout.views.push(plain_view("v-05", "watchlist"));
    let single_split_arrangement = ArrangementNode::Split {
        split: SplitAxis::Horizontal,
        weight: None,
        children: vec![ArrangementNode::Tabs {
            weight: Some("1".into()),
            tabs: vec!["v-05".into()],
            extra: BTreeMap::from([("keep_tab".into(), json!(2))]),
        }],
        extra: BTreeMap::from([("keep_split".into(), json!(1))]),
    };
    doc.layout.windows.push(Window {
        id: "w-single".into(),
        arrangement: single_split_arrangement.clone(),
        extra: BTreeMap::new(),
    });
    doc.validate().unwrap();

    // Remove v-02 from w-main's right branch.
    doc.apply(&[WorkspaceOp::RemoveView { id: "v-02".into() }])
        .unwrap();

    // Other windows must be completely untouched.
    assert_eq!(doc.layout.windows[1].arrangement, empty_arrangement);
    assert_eq!(doc.layout.windows[2].arrangement, single_split_arrangement);

    // w-main's untouched left sibling branch keeps its 1-child split and unknown fields,
    // while the right branch above v-02 collapsed to [v-03, v-04] with weight 0.3.
    let ArrangementNode::Split { children, .. } = &doc.layout.windows[0].arrangement else {
        panic!("expected root split in w-main");
    };
    assert!(
        matches!(
            &children[0],
            ArrangementNode::Split { extra, .. } if extra == &left_extra
        ),
        "untouched sibling branch must keep its node and unknown fields, got {:?}",
        children[0]
    );
    assert_eq!(
        children[1],
        ArrangementNode::Tabs {
            weight: Some("0.3".into()),
            tabs: vec!["v-03".into(), "v-04".into()],
            extra: BTreeMap::new(),
        }
    );
}
